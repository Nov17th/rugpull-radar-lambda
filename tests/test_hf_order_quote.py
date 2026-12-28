"""Two rules shared with the graph repo: trade order by HF source row, and tokens not priced in SOL.

a. Trade order key src_row = hf_row, the row of the trade in the original HF file (built files keep the source
   file's name). Labels must not depend on how intermediate files were written: two copies of the same data with
   the rows shuffled inside each file give the same labels, including tokens whose last hour-1 trades tie on
   (slot, tx_index).
b. Tokens not priced in SOL: virtual_sol_reserves at creation (c_vsol, lamports) differs from
   common.config.SOL_VIRTUAL_RESERVE_0 = 30_000_000_000 -> exclude (label still computed). A missing c_vsol
   column, or a null c_vsol for any token of the run, stops the job with ValueError (never read as 0).
"""
import os
import random
import unittest

from batch import core
from common import config as cfg
from tests.sparkutil import TempDir, spark

C = 5_000_000
SOL0 = 30_000_000_000
TR_DDL = ("mint string, wallet string, ts long, slot long, tx_index long, offset_s long, is_buy boolean, "
          "sol double, real_sol double, hf_row long")
TOK_DDL = "mint string, creator string, created_ts long, c_vsol long"


def trades():
    """Per token, rows in HF order. TIE_A / TIE_B end hour 1 with two trades on the same (slot, tx_index): by HF row
    TIE_A ends on the buy (not drained), TIE_B on the sell (drained). Any order but hf_row flips one of them."""
    rows = []
    for m, last_two in (("TIE_A", [(False, 0.5, 0.005), (True, 0.2, 0.8)]),
                        ("TIE_B", [(True, 0.2, 0.8), (False, 0.5, 0.005)])):
        rows.append((m, "cr", C + 1, C + 1, 0, 1, True, 1.0, 1.0))
        for w, (b, s, r) in zip(("wz", "wa"), last_two):
            rows.append((m, w, C + 100, C + 100, 5, 100, b, s, r))
    for m in ("USDC", "SOLT"):
        rows.append((m, "cr", C + 1, C + 1, 0, 1, True, 1.0, 1.0))
        rows += [(m, w, C + off, C + off, 0, off, True, 0.01, 0.9) for off, w in
                 ((3700, "a"), (3800, "b"), (3900, "c"), (4000, "a"), (4100, "b"))]
    return rows


def write_file(d, name, rows_with_hf, shuffle_seed=None):
    rs = list(rows_with_hf)
    if shuffle_seed is not None:
        random.Random(shuffle_seed).shuffle(rs)
    df = spark().createDataFrame(rs, TR_DDL).coalesce(1)
    tmp = os.path.join(d, "_" + name)
    df.write.parquet(tmp)
    part = [f for f in os.listdir(tmp) if f.endswith(".parquet")][0]
    os.rename(os.path.join(tmp, part), os.path.join(d, name + ".parquet"))


def labels(d, c_vsol=None, drop_col=False):
    s = spark()
    vs = c_vsol or {"TIE_A": SOL0, "TIE_B": SOL0, "USDC": 4_292_000_000, "SOLT": SOL0}
    tok = s.createDataFrame([(m, "cr", C, vs.get(m)) for m in ("TIE_A", "TIE_B", "USDC", "SOLT")], TOK_DDL)
    if drop_col:
        tok = tok.drop("c_vsol")
    tr = core.clean_trades(core.read_trades(s, os.path.join(d, "*.parquet")))
    out = core.label_tokens(tok, s.createDataFrame([], "mint string, graduated_ts long"), tr, cover_end=C + 10 * 86400)
    return {r.mint: r for r in out.collect()}


class HfRowOrder(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        rows = [(*r, i) for i, r in enumerate(trades())]
        cls.tmp_a, cls.tmp_b = TempDir(), TempDir()
        a, b = cls.tmp_a.__enter__(), cls.tmp_b.__enter__()
        half = len(rows) // 2
        for d, seed in ((a, None), (b, 3)):          # same HF rows; copy b is written in shuffled order
            write_file(d, "trade_20260815T033655", rows[:half], seed)
            write_file(d, "trade_20260815T153705", rows[half:], seed)
        cls.a, cls.b = labels(a), labels(b)

    @classmethod
    def tearDownClass(cls):
        cls.tmp_a.__exit__()
        cls.tmp_b.__exit__()

    def test_hf_row_is_src_row(self):
        s = spark()
        with TempDir() as d:
            write_file(d, "trade_20260815T033655", [(*trades()[0], 41)])
            r = core.read_trades(s, os.path.join(d, "*.parquet")).first()
        self.assertEqual((r.src_file, r.src_row), ("trade_20260815T033655", 41))

    def test_ties_follow_hf_row(self):
        self.assertFalse(self.a["TIE_A"].drained_1h)
        self.assertTrue(self.a["TIE_B"].drained_1h)

    def test_shuffled_files_same_labels(self):
        cols = ("label", "exclude", "drained_1h", "last_1h", "n_trades_24h")
        for m in self.a:
            self.assertEqual(tuple(getattr(self.a[m], c) for c in cols), tuple(getattr(self.b[m], c) for c in cols), m)


class QuoteExclusion(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = TempDir()
        cls.d = cls.tmp.__enter__()
        write_file(cls.d, "trade_20260815T033655", [(*r, i) for i, r in enumerate(trades())])
        cls.r = labels(cls.d)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.__exit__()

    def test_config_constant(self):
        self.assertEqual(cfg.SOL_VIRTUAL_RESERVE_0, SOL0)

    def test_non_sol_token_excluded(self):
        u, s = self.r["USDC"], self.r["SOLT"]
        self.assertEqual((u.label, u.exclude, u.quote_excluded), (1, True, True))
        self.assertEqual((s.label, s.exclude, s.quote_excluded), (1, False, False))

    def test_missing_column_fails(self):
        with self.assertRaises(ValueError):
            labels(self.d, drop_col=True)

    def test_null_value_fails(self):
        with self.assertRaises(ValueError):
            labels(self.d, c_vsol={"TIE_A": SOL0, "TIE_B": None, "USDC": 4_292_000_000, "SOLT": SOL0})


if __name__ == "__main__":
    unittest.main()
