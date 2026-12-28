"""Constants come from common/config.py (step 1c-2): changing a value there changes the result.

batch/core.py reads common.config when a function runs (not copies made at import), so a patched value must
change the label, exclusion, history or open_t of a token built to sit on that rule's boundary.
"""
import unittest
from unittest import mock

from batch import core
from common import config as cfg
from tests import test_labels as TL
from tests.test_speed import EVENTS, rows, static
from tests.sparkutil import spark


def labels(**patch):
    s = spark()
    with mock.patch.multiple(cfg, **(patch or {"OPEN_MIN_FRAC": cfg.OPEN_MIN_FRAC})):
        tok = s.createDataFrame([(m, "creator", c, 30_000_000_000) for m, c in TL.TOK.items()],
                                "mint string, creator string, created_ts long, c_vsol long")
        out = core.label_tokens(tok, s.createDataFrame([("GRAD", TL.TOK["GRAD"] + 20 * TL.H),
                                                        ("GRAD5", TL.TOK["GRAD5"] + 5)], "mint string, graduated_ts long"),
                                s.createDataFrame(TL.Labels.trades, TL.Labels.ddl), TL.Labels.gaps_df(s),
                                cover_end=TL.COVER_END)
        return {r.mint: r for r in out.collect()}


class ConfigDriven(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        TL.Labels.setUpClass()
        cls.base = labels()

    def test_surv_floor(self):
        self.assertEqual(self.base["FLOOR"].label, 0)
        self.assertEqual(labels(SURV_MIN_SOL=0.05)["FLOOR"].label, 1)

    def test_drain_frac(self):
        self.assertTrue(self.base["DRAIN"].drained_1h)
        self.assertFalse(labels(DRAIN_FRAC=0.005)["DRAIN"].drained_1h)

    def test_late_counts(self):
        self.assertEqual(labels(LATE_MIN_TRADES=4)["LATE4"].label, 1)
        self.assertEqual(labels(LATE_MIN_TRADES=3)["CRLATE"].label, 0)          # 3 late trades but 2 wallets
        self.assertEqual(labels(LATE_MIN_TRADES=3, LATE_MIN_WALLETS=2)["CRLATE"].label, 1)

    def test_self_grad(self):
        self.assertFalse(labels(SELF_GRAD_S=4)["GRAD5"].exclude)

    def test_gap_rules(self):
        self.assertTrue(labels(GAPLATE_MAX_MIN=59)["GAP59"].exclude)
        self.assertTrue(labels(GAP_TRADE_MIN_S=299)["SHORTGAP"].exclude)

    def test_windows(self):
        self.assertFalse(labels(DRAIN_WINDOW_S=3599)["EDGE"].drained_1h)
        self.assertFalse(labels(LABEL_HORIZON_S=86_399)["COVER"].exclude)

    def test_lookback(self):
        s = spark()
        D = 86400
        c = s.createDataFrame([("P", "cr", 0, 10, 1, False), ("N", "cr", 3 * D, 4 * D, 0, False)],
                              "mint string, creator string, created_ts long, outcome_ts long, label int, exclude boolean")
        self.assertEqual({r.mint: r.cr_prev_n for r in core.creator_history(c).collect()}["N"], 1)
        with mock.patch.object(cfg, "LOOKBACK_S", 2 * D):
            self.assertEqual({r.mint: r.cr_prev_n for r in core.creator_history(c).collect()}["N"], 0)

    def test_open_min_frac(self):
        self.assertEqual(rows(static(EVENTS))[("CURVE", 30)].open_t, 0)
        with mock.patch.object(cfg, "OPEN_MIN_FRAC", 0.005):
            self.assertEqual(rows(static(EVENTS))[("CURVE", 30)].open_t, 1)


if __name__ == "__main__":
    unittest.main()
