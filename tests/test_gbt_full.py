"""Full-feature MLlib GBT (batch/gbt.py, batch/train_gbt.py) and the final-test lock (common/lock.py).

Feature preparation: real_sol_frac and missing values (-1, never NaN), excluded and closed tokens dropped,
drained_now and the *_ambgood history columns dropped. A token with trades but no reserve value stops the batch
job. Training with early stopping on an indicator column and class weights; a saved and loaded model gives the same
scores; the fixed row layout makes the model independent of the input partitioning. The lock stops any range
touching the final test set without --unlock-test, and before TEST_UNLOCK.
"""
import math
import os
import random
import unittest
from datetime import date

from pyspark.sql import functions as F

from batch import gbt
from tests.sparkutil import TempDir, spark

DDL = ("mint string, exclude boolean, open_t int, created_ts long, label int, n_trades long, n_wallets long, "
       "real_sol_now double, real_sol_max double, cr_gap_s double, drained_now int")


def tokens(n=600, seed=3):
    """Open tokens with a learnable label (more wallets -> survives more often) and some missing values."""
    rnd = random.Random(seed)
    rows = []
    for i in range(n):
        w = rnd.randint(1, 12)
        rows.append((f"T{i:04d}", False, 1, 1_000 + i, int(rnd.random() < 0.05 + 0.06 * w), w * 2, w,
                     rnd.random() * 5, 5.0 + rnd.random(), float("nan") if i % 7 == 0 else rnd.random() * 30, 0))
    return rows


class Prep(unittest.TestCase):
    def test_prep(self):
        rows = [("a", False, 1, 1, 0, 3, 2, 2.0, 4.0, float("nan"), 0),
                ("b", False, 1, 1, 0, 0, 0, 0.0, 0.0, 5.0, 0),       # no trade yet: real_sol_frac missing -> -1
                ("c", True, 1, 1, 0, 1, 1, 1.0, 1.0, 1.0, 0),        # excluded
                ("d", False, 0, 1, 0, 1, 1, 1.0, 1.0, 1.0, 1)]       # closed at t
        df = gbt.open_tokens(spark().createDataFrame(rows, DDL))
        self.assertEqual(sorted(r.mint for r in df.collect()), ["a", "b"])
        cols = gbt.feature_cols(df)
        self.assertNotIn("drained_now", cols)
        self.assertNotIn("label", cols)
        self.assertIn("real_sol_frac", cols)
        df.createOrReplaceTempView("__THIS__")
        out = {r.mint: r for r in spark().sql(gbt.prep_sql(cols)).collect()}
        self.assertEqual(out["a"].f_real_sol_frac, 0.5)
        self.assertEqual(out["a"].f_cr_gap_s, -1.0)
        self.assertEqual(out["b"].f_real_sol_frac, -1.0)
        self.assertEqual(out["b"].f_cr_gap_s, 5.0)
        self.assertFalse(any(math.isnan(v) for r in out.values() for k, v in r.asDict().items() if k.startswith("f_")))

    def test_ambgood_columns_dropped(self):
        df = spark().createDataFrame([("a", False, 1, 1, 0, 3, 2, 2.0, 4.0, 1.0, 0, 3, 4)],
                                     DDL + ", cr_prev_surv long, cr_prev_surv_ambgood long")
        cols = gbt.feature_cols(df)
        self.assertIn("cr_prev_surv", cols)
        self.assertNotIn("cr_prev_surv_ambgood", cols)

    def test_missing_reserve_stops(self):
        df = spark().createDataFrame([("a", 2, None, 3.0), ("b", 0, None, None)],
                                     "mint string, n_trades long, real_sol_now double, real_sol_max double")
        with self.assertRaisesRegex(ValueError, "1 tokens have trades but no reserve value"):
            gbt.check_reserve(df, "test")
        gbt.check_reserve(df.where("mint = 'b'"), "test")   # no trade, no reserve: fine


class Lock(unittest.TestCase):
    def test_lock(self):
        from common.lock import require_unlock
        require_unlock(("2026-08-15", "2026-08-21"), False, "train")
        with self.assertRaisesRegex(SystemExit, "pass --unlock-test"):
            require_unlock(("2026-09-21", "2026-10-07"), False, "final")
        with self.assertRaisesRegex(SystemExit, "pass --unlock-test"):
            require_unlock(("2026-10-06", "2026-10-08"), False, "last day")
        with self.assertRaisesRegex(SystemExit, "locked until"):
            require_unlock(("2026-09-21", "2026-10-07"), True, "final", today=date(2026, 12, 21))
        require_unlock(("2026-09-21", "2026-10-07"), True, "final", today=date(2026, 12, 22))
        require_unlock(("2026-10-07", "2026-10-10"), False, "after the final test set")


class Fit(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        s = spark()
        df = gbt.open_tokens(s.createDataFrame(tokens(), DDL))
        cls.cols = gbt.feature_cols(df)
        cls.df = (df.withColumn("is_stop", F.col("created_ts") >= 1_450)
                  .withColumn("w_none", F.lit(1.0))
                  .withColumn("w_balanced", F.when(F.col("label") == 1, 5.0).otherwise(1.0)))
        cls.params = {"maxIter": 40, "maxDepth": 3, "stepSize": 0.1, "maxBins": 16, "minInstancesPerNode": 5}

    def fit(self, rows, **kw):
        est = gbt.estimator(spark(), self.cols, self.params, seed=0, **kw)
        return gbt.fit(est, gbt.fit_rows(rows))

    def test_early_stop_and_refit(self):
        m = self.fit(self.df, weight_col="w_none", stop_col="is_stop")
        k = gbt.n_trees(m)
        self.assertGreaterEqual(k, 1)
        self.assertLessEqual(k, 40)
        full = gbt.fit(gbt.estimator(spark(), self.cols, {**self.params, "maxIter": k}, seed=0),
                       gbt.fit_rows(self.df))
        self.assertEqual(gbt.n_trees(full), k)

    def test_weights_change_model(self):
        a = gbt.score_col(self.fit(self.df, weight_col="w_none"), self.df, "s").agg(F.avg("s")).first()[0]
        b = gbt.score_col(self.fit(self.df, weight_col="w_balanced"), self.df, "s").agg(F.avg("s")).first()[0]
        self.assertGreater(b, a + 0.05)   # weighted survivors: higher scores on average

    def test_save_load_same_scores_and_layout(self):
        m = self.fit(self.df)
        with TempDir() as d:
            p = os.path.join(d, "m")
            gbt.save(m, p)
            back = gbt.load(spark(), p)
            s1 = {r.mint: r.s for r in gbt.score_col(m, self.df, "s").collect()}
            s2 = {r.mint: r.s for r in gbt.score_col(back, self.df, "s").collect()}
        close = lambda a, b: a.keys() == b.keys() and max(abs(a[k] - b[k]) for k in a) < 1e-12   # last-bit sums
        self.assertTrue(close(s1, s2))
        self.assertTrue(all(0 < v < 1 for v in s1.values()))
        # the same rows split into other input partitions give the same model
        s3 = {r.mint: r.s for r in gbt.score_col(self.fit(self.df.repartition(5)), self.df, "s").collect()}
        self.assertTrue(close(s1, s3))
        # the model has learned something: survivors score higher on average
        sc = gbt.score_col(m, self.df, "s")
        self.assertGreater(gbt.metrics(sc, "s")["roc_auc"], 0.6)

    def test_score_mean(self):
        m0, m1 = self.fit(self.df), self.fit(self.df, weight_col="w_balanced")
        r = {x.mint: x for x in gbt.score_mean([m0, m1], gbt.score_col(m1, gbt.score_col(m0, self.df, "a"), "b"))
             .collect()}
        self.assertTrue(all(abs(x.score - (x.a + x.b) / 2) < 1e-12 for x in r.values()))


if __name__ == "__main__":
    unittest.main()
