"""Scoring (step 1b-4): a GBT trained in batch, saved and loaded again, gives the same score to a token whether
the features come from the static batch path or from the streaming path (|difference| <= 1e-6).
Only open tokens (open_t = 1) get a score; closed tokens keep a null score.
"""
import json
import os
import random
import time
import unittest

from pyspark.sql import functions as F

from batch import core, model
from tests.sparkutil import TempDir, spark
from tests.test_speed import COLS, EV_DDL, complete, trade

C = 4_000_000


def events(n_tokens=120, seed=7):
    """Tokens with 1-8 trades in the first 60 s; tokens with many wallets survive more often, so the model has
    something to learn and scores differ between tokens. Every 10th token graduates at 20 s (closed)."""
    rnd = random.Random(seed)
    ev, labels = [], []
    for i in range(n_tokens):
        m, c = f"T{i:03d}", C + i * 7
        k = rnd.randint(1, 8)
        for j in range(k):
            ev.append(trade(m, rnd.randint(0, 60), f"w{rnd.randint(0, k)}", rnd.random() < 0.7,
                            round(rnd.random(), 3), round(rnd.random() * 5, 3), created=c, row=j))
        if i % 10 == 0:
            ev.append(complete(m, 20, created=c))
        labels.append((m, int(rnd.random() < 0.15 + 0.1 * k)))
    return ev, labels


class Scoring(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        s = spark()
        ev, labels = events()
        cls.ev = ev
        feats = core.checkpoint_features(s.createDataFrame([tuple(e[c] for c in COLS) for e in ev], EV_DDL))
        lab = s.createDataFrame(labels, "mint string, label int")
        cls.tmp = TempDir()
        d = cls.tmp.__enter__()
        cls.paths = {}
        for t in (30, 60):
            train = feats.filter((F.col("checkpoint") == t) & (F.col("open_t") == 1)).join(lab, "mint")
            cls.paths[t] = os.path.join(d, f"gbt_{t}")
            model.train(train, cls.paths[t], max_iter=10)
        cls.models = {t: model.load(s, p) for t, p in cls.paths.items()}
        cls.batch = {(r.mint, r.checkpoint): r for r in model.score(cls.models, feats).collect()}
        cls.labels = dict(labels)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.__exit__()

    def test_closed_tokens_unscored(self):
        for (m, t), r in self.batch.items():
            self.assertEqual(r.score is None, r.open_t == 0, (m, t))
        self.assertIsNone(self.batch[("T000", 30)].score)

    def test_scores_vary(self):
        vals = {round(r.score, 6) for r in self.batch.values() if r.score is not None}
        self.assertGreater(len(vals), 5)

    def test_score_is_survival_probability(self):
        """score = P(label 1): on the training tokens, survivors get a higher mean score than the others."""
        for t in (30, 60):
            sc = [(r.score, self.labels[r.mint]) for (m, c), r in self.batch.items() if c == t and r.score is not None]
            mean = lambda y: sum(s for s, l in sc if l == y) / max(1, sum(1 for _, l in sc if l == y))
            self.assertGreater(mean(1), mean(0) + 0.05, t)

    def test_models_differ_by_checkpoint(self):
        r = self.batch[("T001", 60)]
        other = model.score({60: self.models[30]}, spark().createDataFrame([r]).drop("score")).first().score
        self.assertNotAlmostEqual(r.score, other, places=6)

    def test_stream_equals_batch(self):
        s = spark()
        got = []
        with TempDir() as d:
            src = os.path.join(d, "in")
            os.makedirs(src)
            st = s.readStream.schema(EV_DDL).option("maxFilesPerTrigger", 1).json(src)
            models = {t: model.load(s, p) for t, p in self.paths.items()}   # loaded again, as the speed layer does
            q = (core.checkpoint_features(st, watermark="90 seconds").writeStream.outputMode("append")
                 .foreachBatch(lambda df, _: got.extend(model.score(models, df).collect()))
                 .option("checkpointLocation", os.path.join(d, "cp")).start())
            half = len(self.ev) // 2
            batches = [self.ev[:half], self.ev[half:], [trade("ZZ", 0, created=C + 100_000)],
                       [trade("ZZ", 1, created=C + 100_001)]]
            for i, b in enumerate(batches):
                with open(os.path.join(src, f"b{i:03d}.json"), "w") as f:
                    f.write("\n".join(json.dumps(e) for e in b))
                q.processAllAvailable()
            q.stop()
        st_rows = {(r.mint, r.checkpoint): r for r in got if r.mint != "ZZ"}
        self.assertEqual(set(st_rows), set(self.batch))
        for k, b in self.batch.items():
            a = st_rows[k]
            if b.score is None:
                self.assertIsNone(a.score, k)
            else:
                self.assertLessEqual(abs(a.score - b.score), 1e-6, k)


class Reproducible(unittest.TestCase):
    """The same training rows give the same model whatever the input partitioning (number of executors, file
    split): train() repartitions by mint into model.TRAIN_PARTITIONS and sorts by mint before fitting. Over
    10,000 rows GBT samples the rows for its split candidates per partition, so without it a 1-executor and a
    2-executor run score differently."""

    def test_same_scores_for_any_partitioning(self):
        s = spark()
        rnd = random.Random(3)
        rows = []
        for i in range(16_000):
            k = rnd.randint(1, 40)
            rows.append((f"M{i:05d}", 30, 1, k, rnd.randint(1, k), rnd.random() * 9, rnd.random() * 5,
                         rnd.random() * 30, rnd.random() * 40, int(rnd.random() < 0.02 * k)))
        ddl = ("mint string, checkpoint int, open_t int, n_trades long, n_wallets long, buy_sol double, "
               "sell_sol double, real_sol_now double, real_sol_max double, label int")
        with TempDir() as d:
            s.createDataFrame(rows, ddl).coalesce(1).write.parquet(os.path.join(d, "one"))
            s.createDataFrame(rnd.sample(rows, len(rows)), ddl).repartition(5).write.parquet(os.path.join(d, "five"))
            df, shuffled = s.read.parquet(os.path.join(d, "one")), s.read.parquet(os.path.join(d, "five"))
            a, b = os.path.join(d, "a"), os.path.join(d, "b")
            model.train(df, a, max_iter=3, max_depth=3)
            model.train(shuffled, b, max_iter=3, max_depth=3)
            sa = {r.mint: r.score for r in model.score({30: model.load(s, a)}, df).collect()}
            sb = {r.mint: r.score for r in model.score({30: model.load(s, b)}, df).collect()}
        self.assertEqual(set(sa), set(sb))
        self.assertEqual(sum(sa[k] != sb[k] for k in sa), 0)   # count, not a diff of 16,000 scores

    def test_mint_required(self):
        df = spark().createDataFrame([(1, 1, 1.0, 1.0, 1.0, 1.0, 1)], "n_trades long, n_wallets long, "
                                     "buy_sol double, sell_sol double, real_sol_now double, real_sol_max double, "
                                     "label int")
        with TempDir() as d, self.assertRaises(ValueError):
            model.train(df, os.path.join(d, "m"), max_iter=1)


if __name__ == "__main__":
    unittest.main()
