"""Token history and full feature table (batch/features.py), against a plain Python count of the definitions."""
import random
import unittest

from pyspark.sql import functions as F

from batch import features
from common import config as cfg
from tests.sparkutil import spark

H, D = 3_600, 86_400
T0 = 100 * D
HIST_DDL = ("mint string, creator string, name_key string, sym_key string, created_ts long, slot long, tx_index long, "
            "counted boolean, graduated_ts long, drain_ts long, outcome_ts long, label int")


def by_hand(rows, q):
    """History features of the token q (a dict), counted one token at a time."""
    back = cfg.LOOKBACK_S
    out = {}
    others = [r for r in rows if r["mint"] != q["mint"]]
    age = lambda r: q["created_ts"] - r["created_ts"]
    near = lambda key, window: sum(r[key] == q[key] and 0 <= age(r) <= window for r in others)
    out.update(cr_prev_5d=near("creator", back), cr_prev_24h=near("creator", D), cr_prev_1h=near("creator", H),
               name_dup_24h=near("name_key", D), sym_dup_24h=near("sym_key", D))
    order = lambda r: (r["created_ts"], r["slot"], r["tx_index"] if r["tx_index"] is not None else 1 << 40)
    before = [r["created_ts"] for r in others if r["creator"] == q["creator"] and order(r) < order(q)]
    gap = q["created_ts"] - max(before) if before else None
    out["cr_gap_s"] = gap if gap is not None and gap <= back else None
    for key, prefix in (("creator", "cr"), ("name_key", "nm")):
        n = dict(grad=0, drain=0, surv=0)
        for r in rows:
            if r[key] != q[key] or not r["counted"]:
                continue
            both = r["drain_ts"] is not None and r["label"] == 1
            if both and max(r["drain_ts"], r["outcome_ts"]) < q["created_ts"]:
                continue
            for kind, ts in (("grad", r["graduated_ts"]), ("drain", r["drain_ts"]),
                             ("surv", r["outcome_ts"] if r["label"] == 1 else None)):
                n[kind] += ts is not None and q["created_ts"] - back <= ts < q["created_ts"]
        out.update({f"{prefix}_prev_{k}": v for k, v in n.items()})
    done = [r for r in rows if r["creator"] == q["creator"] and r["counted"] and D < age(r) <= back
            and r["label"] is not None and not (r["drain_ts"] is not None and r["label"] == 1)]
    bad = sum(r["drain_ts"] is not None for r in done)
    out["cr_prev_resolved"] = len(done)
    out["cr_prev_drain_rate"] = bad / len(done) if done else None
    return out


def random_tokens(n=500, seed=0):
    rnd, rows = random.Random(seed), []
    for i in range(n):
        ts = T0 + rnd.choice([rnd.randrange(9 * D), rnd.randrange(9) * D, rnd.randrange(200) * H])
        drained, grad = rnd.random() < 0.5, rnd.choice([None, None, None, 60, 2 * H, D, 30 * H])
        graduated = ts + grad if grad else None
        grad_24h = grad is not None and grad <= D
        label = int(grad_24h or (not drained and rnd.random() < 0.5))
        rows.append(dict(
            mint=f"m{i}", creator=rnd.choice(["a", "b", "c", "d"]), name_key=rnd.choice(["x", "y", "z", None]),
            sym_key=rnd.choice(["s", "t", None]), created_ts=ts, slot=ts * 10 + i,
            tx_index=rnd.choice([None, i]), counted=rnd.random() < 0.85, graduated_ts=graduated,
            drain_ts=ts + H if drained else None,
            outcome_ts=graduated if grad_24h else ts + (H if drained else D), label=label))
    return rows


def frame(rows):
    names = [c.split()[0] for c in HIST_DDL.split(", ")]
    return spark().createDataFrame([tuple(r[c] for c in names) for r in rows], HIST_DDL)


class History(unittest.TestCase):
    def assert_same(self, got, rows, queries):
        got = {r.mint: r.asDict() for r in got.collect()}
        self.assertEqual(set(got), {q["mint"] for q in queries})
        for q in queries:
            for name, want in by_hand(rows, q).items():
                have = got[q["mint"]][name]
                ok = have == want if want is None or have is None else abs(have - want) < 1e-12
                self.assertTrue(ok, f"{name} of {q}: {have}, by hand {want}")

    def test_every_token(self):
        rows = random_tokens()
        self.assertGreater(sum(r["counted"] and r["drain_ts"] is not None and r["label"] == 1 for r in rows), 30)
        self.assert_same(features.history_features(frame(rows)), rows, rows)

    def test_lookup_of_new_tokens(self):
        """New tokens, some already in the table: same counts as if everything were in one table."""
        rows = random_tokens(seed=1)
        cut = T0 + 8 * D
        new = [r for r in rows if r["created_ts"] >= cut]
        # as the speed layer sees them: created, no outcome known, not in the table (except the first two)
        for r in new:
            r.update(counted=False, graduated_ts=None, drain_ts=None, outcome_ts=None, label=None)
        table = frame([r for r in rows if r["created_ts"] < cut] + new[:2])
        queries = frame(new).select(*features.KEY_COLS)
        self.assert_same(features.history_features(queries, table), rows, new)


class TokenHistory(unittest.TestCase):
    """What is known at the end of the trade data, END."""
    END = T0 + 10 * D

    @classmethod
    def setUpClass(cls):
        end = cls.END
        base = dict(creator="c", name=" \u00a0Pepe ", symbol="PEPE", slot=1, tx_index=0, graduated_ts=None, grad_5s=False,
                    quote_excluded=False, gap1h_min=0.0, gaplate_min=0.0, drained_1h=False, label=0)
        rows = [
            dict(mint="old", created_ts=end - D),
            dict(mint="drained_2h", created_ts=end - 2 * H, drained_1h=True),
            dict(mint="drained_30min", created_ts=end - H // 2, drained_1h=True),     # hour 1 is not over
            dict(mint="graduated", created_ts=end - 2 * H, graduated_ts=end - H, label=1),
            dict(mint="active_23h", created_ts=end - 23 * H, label=1),               # may survive, not settled
            dict(mint="late_graduate", created_ts=end - 2 * D, graduated_ts=end - H),
            dict(mint="gap", created_ts=end - 2 * D, gap1h_min=6.0),
            dict(mint="usdc", created_ts=end - 2 * D, quote_excluded=True),
        ]
        out = []
        for r in rows:
            r = {**base, **r}
            grad = r["graduated_ts"] if r["graduated_ts"] and r["graduated_ts"] - r["created_ts"] <= D else None
            r["outcome_ts"] = grad or r["created_ts"] + (H if r["drained_1h"] else D)
            r["exclude"] = r["created_ts"] + D > end
            out.append(r)
        ddl = ("mint string, creator string, name string, symbol string, created_ts long, slot long, tx_index long, "
               "graduated_ts long, grad_5s boolean, quote_excluded boolean, gap1h_min double, gaplate_min double, "
               "drained_1h boolean, label int, outcome_ts long, exclude boolean")
        cur = spark().createDataFrame([tuple(r[c.split()[0]] for c in ddl.split(", ")) for r in out], ddl)
        cls.r = {x.mint: x for x in features.token_history(cur, end).collect()}

    def test_known_facts(self):
        end = self.END
        want = {   # counted, graduated_ts, drain_ts, outcome_ts, label
            "old": (True, None, None, end, 0),
            "drained_2h": (True, None, end - H, None, None),       # known although its 24 h are not over
            "drained_30min": (True, None, None, None, None),
            "graduated": (True, end - H, None, end - H, 1),
            "active_23h": (True, None, None, None, None),
            "late_graduate": (True, end - H, None, end - D, 0),
            "gap": (False, None, None, end - D, 0),
            "usdc": (False, None, None, end - D, 0),
        }
        for mint, facts in want.items():
            r = self.r[mint]
            self.assertEqual((r.counted, r.graduated_ts, r.drain_ts, r.outcome_ts, r.label), facts, mint)
            self.assertEqual((r.name_key, r.sym_key, r.asof_ts), ("pepe", "pepe", end))

    def test_same_text(self):
        """Values of the graph repo's same_text: any Unicode space trimmed, tabs kept, characters lowered alone."""
        cases = {" Pepe\u3000": "pepe", "\tPepe": "\tpepe", "\u0130X": "ix", "\u039f\u03a3": "\u03bf\u03c3", "": "", None: None}
        df = spark().createDataFrame([(k, v) for k, v in cases.items()], "a string, want string")
        for r in df.select("a", "want", features.same_text(F.col("a")).alias("got")).collect():
            self.assertEqual(r.got, r.want, repr(r.a))


class Behaviour(unittest.TestCase):
    def test_feature_table(self):
        s = spark()
        cur = s.createDataFrame([
            ("A", "cr", "signer", "Name", "SYM", "https://x/IPFS/1", True, T0 + 5 * H + 59, 10, 0, None, 1, False, T0 + D),
            ("B", "cr", "cr", "Name", None, None, None, T0 + 5 * H + 60, 11, 0, T0 + 5 * H + 90, 1, False, T0 + 5 * H + 90),
        ], "mint string, creator string, tx_signer string, name string, symbol string, uri string, mayhem boolean, "
           "created_ts long, slot long, tx_index long, graduated_ts long, label int, exclude boolean, outcome_ts long")
        hist = features.token_keys(cur).join(cur.select("mint", F.lit(True).alias("counted"), "graduated_ts",
                                                        F.lit(None).cast("long").alias("drain_ts"), "outcome_ts", "label"),
                                             "mint")
        T = [  # wallet, offset, slot, is_buy, sol, real_sol; all of token A
            ("cr", 0, 10, True, 1.0, 1.0), ("w1", 0, 10, True, 0.1, 1.1), ("w1", 0, 10, True, 0.2, 1.3),
            ("w2", 0, 11, True, 2.0, 3.3),                       # same second, next slot: not in the bundle
            ("cr", 30, 80, False, 3.295, 0.005), ("w3", 31, 81, True, 0.7, 0.705), ("w3", 301, 900, True, 9.0, 9.7)]
        tr = s.createDataFrame([("A", w, T0 + o, slot, i, o, b, sol, real, "f", i)
                                for i, (w, o, slot, b, sol, real) in enumerate(T)],
                               "mint string, wallet string, ts long, slot long, tx_index long, offset_s long, "
                               "is_buy boolean, sol double, real_sol double, src_file string, src_row long")
        out = features.feature_table(cur, tr, hist)
        r = {(x.mint, x.checkpoint): x for x in out.collect()}
        self.assertEqual(len(r), 8)
        a0, a30, a60, a300 = (r["A", t] for t in (0, 30, 60, 300))
        self.assertEqual((a0.n_trades, a0.n_buys, a0.n_sells, a0.n_wallets, a0.n_wallets_other), (4, 4, 0, 3, 2))
        self.assertEqual((a0.n_slot_other, a0.slot_other_sol, a0.dev_buy_slot), (1, 0.3, 1))
        self.assertEqual((a0.buy_sol, a0.cr_buy_sol, a0.max_buy_sol, a0.first_other_offset), (3.3, 1.0, 2.0, 0))
        self.assertEqual((a0.cr_sold, a0.real_sol_now, a0.drained_now, a0.open_t), (0, 3.3, 0, 1))
        self.assertEqual((a30.cr_sold, a30.cr_sell_sol, a30.sell_sol, a30.drained_now), (1, 3.295, 3.295, 1))
        self.assertEqual((a30.real_sol_now, a30.real_sol_max, a30.open_t), (0.005, 3.3, 0))
        self.assertEqual((a60.n_trades, a60.open_t, a300.n_trades), (6, 1, 6))
        self.assertEqual((a0.name_len, a0.sym_len, a0.uri_ipfs, a0.mayhem, a0.creator_ne_signer, a0.hour_utc),
                         (4, 3, 1, 1, 1, 5))
        b = r["B", 0]                                             # no trade
        self.assertEqual((b.n_trades, b.buy_sol, b.real_sol_max, b.max_buy_sol, b.first_other_offset), (0, 0.0, 0.0, None, None))
        self.assertEqual((b.sym_len, b.uri_ipfs, b.mayhem, b.creator_ne_signer), (None, None, 0, 0))
        self.assertEqual([r["B", t].open_t for t in (0, 30, 60)], [1, 0, 0])      # graduated at 30 s
        self.assertEqual((b.is_new_creator, a0.is_new_creator, b.cr_gap_s, b.name_dup_24h), (0, 1, 1, 1))


class ReadHistory(unittest.TestCase):
    def test_newest_finished(self):
        import os
        from batch.build_features import read_history
        from tests.sparkutil import TempDir
        with TempDir() as d:
            for asof in (900, 1000, 2000):
                spark().createDataFrame([(asof,)], "asof_ts long").write.parquet(f"{d}/curated/token_history/asof={asof}")
            os.remove(f"{d}/curated/token_history/asof=2000/_SUCCESS")     # a write that did not finish
            self.assertEqual(read_history(spark(), d).first().asof_ts, 1000)
            self.assertEqual(read_history(spark(), d, until=999).first().asof_ts, 900)
            self.assertRaises(FileNotFoundError, read_history, spark(), d, 899)
            self.assertRaises(FileNotFoundError, read_history, spark(), f"{d}/none")


if __name__ == "__main__":
    unittest.main()
