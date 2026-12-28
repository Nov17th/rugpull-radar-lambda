"""Label and exclusion (step 1b-2), docs/CONVENTIONS.md with the graph repo's 0.1 SOL floor and gap rules.

survive = graduated within 24 h, or (not drained in hour 1 and hours 1-24 hold >= 5 trades from >= 3 wallets
other than the creator and the 24 h peak real SOL >= 0.1). Drained = last trade of [0, 3600] s holds
<= 1% of that window's peak. exclude = graduated within 5 s, or 24 h window past the end of the data, or a
trade gap (>= 5 min) overlapping hour 1, or trade gaps covering >= 60 min of hours 1-24.
"""
import unittest

from batch import core
from tests.sparkutil import spark

H = 3600
T0 = 2_000_000
TOK = {  # mint -> created_ts; tokens 1 day apart so gap windows do not overlap other tokens
    "GRAD": T0, "GRAD5": T0 + 1 * 86400, "DRAIN": T0 + 2 * 86400, "ALIVE": T0 + 3 * 86400,
    "FLOOR": T0 + 4 * 86400, "LATE4": T0 + 5 * 86400, "CRLATE": T0 + 6 * 86400, "EDGE": T0 + 7 * 86400,
    "GAP1H": T0 + 8 * 86400, "GAP59": T0 + 9 * 86400, "GAP60": T0 + 10 * 86400, "SHORTGAP": T0 + 11 * 86400,
    "CRGAP": T0 + 12 * 86400, "COVER": T0 + 13 * 86400,
}
COVER_END = T0 + 13 * 86400 + 86399      # COVER's 24 h window ends 1 s after the data


def tr(mint, wallet, off, is_buy, sol, real, slot=None, txi=0):
    c = TOK[mint]
    return (mint, wallet, c + off, slot if slot is not None else c + off, txi, off, is_buy, sol, real,
            "f", off)


def active(mint, peak=1.0, last=0.5, late=((3700, "a"), (3800, "b"), (3900, "c"), (4000, "a"), (4100, "b"))):
    rows = [tr(mint, "creator", 1, True, 1.0, peak), tr(mint, "x", 100, False, 0.1, last)]
    rows += [tr(mint, w, off, True, 0.01, last) for off, w in late]
    return rows


class Labels(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        s = spark()
        trades = []
        trades += active("GRAD", last=0.001, late=())                  # drained and inactive, but graduated
        trades += active("GRAD5")
        trades += active("DRAIN", last=0.01)                          # exactly 1% of the peak: drained
        trades += active("ALIVE", peak=0.5)
        trades += active("FLOOR", peak=0.09, last=0.08)                # 24 h peak below 0.1 SOL
        trades += active("LATE4", late=((3700, "a"), (3800, "b"), (3900, "c"), (4000, "a")))
        trades += active("CRLATE", late=((3700, "a"), (3800, "b"), (3900, "creator"), (4000, "a"),
                                         (4100, "creator")))         # 5 late trades, only 2 non-creator wallets
        # EDGE: the trade at exactly 3600 s belongs to hour 1 (drains it) and is not a late trade;
        # four more late trades from 3 wallets plus the one at 3600 would make 5 if 3600 counted as late.
        trades += [tr("EDGE", "creator", 1, True, 1.0, 1.0), tr("EDGE", "x", 3600, False, 0.9, 0.005),
                   *[tr("EDGE", w, off, True, 0.01, 0.5) for off, w in ((3601, "a"), (3700, "b"), (3800, "c"),
                                                                       (3900, "a"))]]
        for m in ("GAP1H", "GAP59", "GAP60", "SHORTGAP", "CRGAP", "COVER"):
            trades += active(m)
        ddl = ("mint string, wallet string, ts long, slot long, tx_index long, offset_s long, is_buy boolean, "
               "sol double, real_sol double, src_file string, src_row long")
        tok = s.createDataFrame([(m, "creator", c, 30_000_000_000) for m, c in TOK.items()],
                                "mint string, creator string, created_ts long, c_vsol long")
        grad = s.createDataFrame([("GRAD", TOK["GRAD"] + 20 * H), ("GRAD5", TOK["GRAD5"] + 5)],
                                 "mint string, graduated_ts long")
        cls.trades, cls.ddl = trades, ddl
        out = core.label_tokens(tok, grad, s.createDataFrame(trades, ddl), cls.gaps_df(s), cover_end=COVER_END)
        cls.r = {r.mint: r for r in out.collect()}

    @staticmethod
    def gaps_df(s):
        return s.createDataFrame([
            ("trade", TOK["GAP1H"] + 3000, TOK["GAP1H"] + 3300, 300),          # 5 min inside hour 1
            ("trade", TOK["GAP59"] + 2 * H, TOK["GAP59"] + 2 * H + 59 * 60, 59 * 60),
            ("trade", TOK["GAP60"] + 2 * H, TOK["GAP60"] + 2 * H + 30 * 60, 30 * 60),   # two gaps, 60 min total
            ("trade", TOK["GAP60"] + 5 * H, TOK["GAP60"] + 5 * H + 30 * 60, 30 * 60),
            ("trade", TOK["SHORTGAP"] + 100, TOK["SHORTGAP"] + 399, 299),       # under 5 min: ignored
            ("create", TOK["CRGAP"] + 100, TOK["CRGAP"] + 2000, 1900),          # create gap: no exclusion
        ], "kind string, gap_start long, gap_end long, dur_s long")

    def check(self, mint, label, exclude):
        r = self.r[mint]
        self.assertEqual((r.label, r.exclude), (label, exclude), f"{mint}: {r}")

    def test_grad_24h(self):
        self.check("GRAD", 1, False)

    def test_grad_5s_excluded(self):
        self.check("GRAD5", 1, True)

    def test_drain_one_percent(self):
        self.check("DRAIN", 0, False)
        self.assertTrue(self.r["DRAIN"].drained_1h)

    def test_alive(self):
        self.check("ALIVE", 1, False)

    def test_floor(self):
        self.check("FLOOR", 0, False)

    def test_late_counts(self):
        self.check("LATE4", 0, False)
        self.check("CRLATE", 0, False)
        self.assertEqual(self.r["CRLATE"].n_late_wallets, 2)

    def test_hour_boundary(self):
        r = self.r["EDGE"]
        self.assertTrue(r.drained_1h)
        self.assertEqual(r.n_late_trades, 4)

    def test_gaps(self):
        self.check("GAP1H", 1, True)
        self.check("GAP59", 1, False)
        self.check("GAP60", 1, True)
        self.check("SHORTGAP", 1, False)
        self.check("CRGAP", 1, False)
        self.assertAlmostEqual(self.r["GAP60"].gaplate_min, 60.0)

    def test_end_of_data(self):
        self.check("COVER", 1, True)
        self.check("ALIVE", 1, False)


class CreatorHistory(unittest.TestCase):
    """Creator history at a token's creation: earlier tokens of the same creator created in the last 5 days
    (cr_prev_n), those whose outcome was known before this creation and that are not excluded (cr_prev_known),
    and the survivors among them (cr_prev_surv). One creator makes several tokens so every rule matters."""

    def test_history(self):
        D = 86400
        rows = [  # mint, creator, created_ts, outcome_ts, label, exclude
            ("OLD", "cr", 0, 100, 1, False),                 # 6 days before NOW: outside the 5-day window
            ("K1", "cr", 2 * D, 2 * D + 3600, 0, False),     # drained, known
            ("K2", "cr", 3 * D, 4 * D, 1, False),            # survived, outcome at 4 D: known
            ("EX", "cr", 3 * D + 10, 3 * D + 20, 1, True),   # excluded: counted in cr_prev_n only
            ("PEND", "cr", 6 * D - 100, 7 * D, 1, False),    # outcome after NOW: not known yet
            ("NOW", "cr", 6 * D, 7 * D, 0, False),
            ("OTHER", "cr2", 5 * D, 5 * D + 1, 1, False),    # another creator
            ("SAME", "cr", 6 * D, 6 * D + 5, 1, False),      # same second as NOW: not earlier
        ]
        c = spark().createDataFrame(rows, "mint string, creator string, created_ts long, outcome_ts long, "
                                          "label int, exclude boolean")
        r = {x.mint: x for x in core.creator_history(c).collect()}
        self.assertEqual((r["NOW"].cr_prev_n, r["NOW"].cr_prev_known, r["NOW"].cr_prev_surv), (4, 2, 1))
        self.assertEqual((r["OLD"].cr_prev_n, r["OLD"].cr_prev_known), (0, 0))
        self.assertEqual((r["OTHER"].cr_prev_n, r["OTHER"].cr_prev_known), (0, 0))


if __name__ == "__main__":
    unittest.main()
