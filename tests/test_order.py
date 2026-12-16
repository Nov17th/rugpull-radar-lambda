"""Trade order and de-duplication (step 1b-1).

Order within a token = (slot, tx_index with NULL last, src_file, src_row), as in the graph repo
(src/config.py trade_ord). Duplicates (same mint, wallet, slot, tx_index, is_buy, sol) keep the values of the
first copy by (src_file, src_row).
"""
import os
import unittest

from pyspark.sql import functions as F

from batch import core
from tests.sparkutil import TRADE_DDL, TempDir, spark, write_trade_file

C = 1_000_000  # created_ts of the test tokens


def read_raw(d):
    return core.with_source(spark().read.parquet(os.path.join(d, "*.parquet")))


def tokens(*mints):
    return spark().createDataFrame([(m, "creator", C, 30_000_000_000) for m in mints],
                                   "mint string, creator string, created_ts long, c_vsol long")


NO_GRAD = "mint string, graduated_ts long"


class TradeOrder(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = TempDir()
        d = cls.tmp.__enter__()
        # File A. Token TIE: the last two trades share slot 20 and tx_index 5. By file row the buy (row 2) is
        # last, so the curve holds 0.8 of a 1.0 peak: not drained. Ordering the tie by any other column
        # (wallet "wz" > "wa", ts, real_sol) picks the sell at 0.005 and calls the token drained.
        # Token NUL: tx_index NULL sorts after tx_index 2 in the same slot, so 0.001 is last: drained.
        write_trade_file(d, "trade_20260810T000000", [
            ("TIE", "w1", C + 1, 10, 1, 1, True, 1.0, 1.0),
            ("TIE", "wz", C + 100, 20, 5, 100, False, 0.5, 0.005),
            ("TIE", "wa", C + 100, 20, 5, 100, True, 0.2, 0.8),
            ("NUL", "w1", C + 1, 30, None, 1, False, 0.1, 0.001),
            ("NUL", "w2", C + 1, 30, 2, 1, True, 1.0, 0.9),
            ("DUP", "w1", C + 5, 40, 1, 5, True, 1.0, 1.0),
        ])
        # File B, read in the same directory: a duplicate of DUP's trade with a later ts and other offset and
        # real_sol (as when two overlapping fetches disagree on derived fields). File A's copy must win.
        write_trade_file(d, "trade_20260810T060000", [
            ("DUP", "w1", C + 9, 40, 1, 9, True, 1.0, 2.0),
        ])
        cls.clean = core.clean_trades(read_raw(d)).cache()
        cls.lab = {r.mint: r for r in core.label_tokens(
            tokens("TIE", "NUL", "DUP"), spark().createDataFrame([], NO_GRAD), cls.clean,
            cover_end=C + 10 * 86400).collect()}

    @classmethod
    def tearDownClass(cls):
        cls.tmp.__exit__()

    def test_source_columns(self):
        self.assertIn("src_file", self.clean.columns)
        self.assertIn("src_row", self.clean.columns)
        r = self.clean.filter("mint = 'TIE' AND wallet = 'wa'").first()
        self.assertEqual((r.src_file, r.src_row), ("trade_20260810T000000", 2))

    def test_tie_uses_file_row(self):
        self.assertAlmostEqual(self.lab["TIE"].last_1h, 0.8)
        self.assertFalse(self.lab["TIE"].drained_1h)

    def test_null_tx_index_last(self):
        self.assertAlmostEqual(self.lab["NUL"].last_1h, 0.001)
        self.assertTrue(self.lab["NUL"].drained_1h)

    def test_duplicate_keeps_first_file(self):
        rows = self.clean.filter("mint = 'DUP'").collect()
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0].ts, rows[0].offset_s, rows[0].real_sol), (C + 5, 5, 1.0))
        self.assertEqual(rows[0].src_file, "trade_20260810T000000")


class TailFile(unittest.TestCase):
    """The September tail file merges rows of several source files and carries their src_file/src_row.

    DUP2 is in source file T075805 (row 7, copied into the tail file) and in the whole file T110819. By source
    position the T075805 copy is first. Taken by the tail file's own name ("trade_tail_..." sorts after
    "trade_2026...") the T110819 copy would win instead."""

    def test_tail_keeps_source_position(self):
        s = spark()
        with TempDir() as d:
            write_trade_file(d, "trade_20260901T110819", [("DUP2", "w1", C + 9, 60, 1, 9, True, 1.0, 2.0)])
            # a source file with tx_index stored as int32 (38 of the 49 pilot files), as the real input
            s.createDataFrame([("X", "w", C, 70, 3, 0, True, 1.0, 1.0)], TRADE_DDL.replace("tx_index long",
                              "tx_index int")).coalesce(1).write.parquet(os.path.join(d, "i32_dir"))
            part = [f for f in os.listdir(os.path.join(d, "i32_dir")) if f.endswith(".parquet")][0]
            os.rename(os.path.join(d, "i32_dir", part), os.path.join(d, "trade_20260815T033655.parquet"))
            tail = s.createDataFrame([("DUP2", "w1", C + 5, 60, 1, 5, True, 1.0, 1.0, "trade_20260901T075805", 7)],
                                     TRADE_DDL + ", src_file string, src_row long").coalesce(1)
            tail.write.parquet(os.path.join(d, "tail_dir"))
            part = [f for f in os.listdir(os.path.join(d, "tail_dir")) if f.endswith(".parquet")][0]
            os.rename(os.path.join(d, "tail_dir", part), os.path.join(d, "trade_tail_20260901.parquet"))
            r = core.clean_trades(core.read_trades(s, os.path.join(d, "*.parquet"))).filter("mint = 'DUP2'").collect()
            x = core.clean_trades(core.read_trades(s, os.path.join(d, "*.parquet"))).filter("mint = 'X'").first()
        self.assertEqual((x.tx_index, x.src_file, x.src_row), (3, "trade_20260815T033655", 0))
        self.assertEqual(len(r), 1)
        self.assertEqual((r[0].src_file, r[0].src_row, r[0].real_sol), ("trade_20260901T075805", 7, 1.0))


if __name__ == "__main__":
    unittest.main()
