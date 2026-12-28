"""Speed-layer checkpoint features (step 1b-3).

- Features at t use only trades with offset_s <= t (a trade at exactly t counts, one at t + 1 does not).
- open_t = (not graduated by created_ts + t) and (real_sol_max = 0 or real_sol_now > 1% of real_sol_max);
  graduation comes from pump.complete events (kind = 'complete', carrying created_ts).
- The streaming run (event-time watermark) gives the same rows as the static run, and a trade that arrives
  late but within the watermark is still counted.
"""
import json
import os
import time
import unittest

from batch import core
from tests.sparkutil import TempDir, spark

C = 3_000_000
EV_DDL = ("kind string, mint string, created_ts long, ts long, offset_s long, wallet string, is_buy boolean, "
          "sol double, real_sol double, slot long, tx_index long, src_file string, src_row long, "
          "graduated_ts long, sent_ms long")
COLS = [f.split()[0] for f in EV_DDL.split(", ")]


def trade(mint, off, wallet="w", is_buy=True, sol=0.1, real=1.0, created=C, row=0):
    return dict(kind="trade", mint=mint, created_ts=created, ts=created + off, offset_s=off, wallet=wallet,
                is_buy=is_buy, sol=sol, real_sol=real, slot=created + off, tx_index=0, src_file="f", src_row=row,
                graduated_ts=None, sent_ms=0)


def complete(mint, off, created=C):
    return dict(kind="complete", mint=mint, created_ts=created, ts=created + off, offset_s=off, wallet=None,
                is_buy=None, sol=None, real_sol=None, slot=None, tx_index=None, src_file=None, src_row=None,
                graduated_ts=created + off, sent_ms=0)


EVENTS = [
    # A: trades at 0, 30 (counts at 30) and 31 (only at 60); never graduates
    trade("A", 0, "a1", real=1.0), trade("A", 30, "a2", sol=0.2, real=0.9), trade("A", 31, "a3", False, 0.3, 0.5),
    # G20: graduates at 20 s -> closed at 30 and 60
    trade("G20", 1, real=2.0), complete("G20", 20),
    # G45: graduates at 45 s -> open at 30, closed at 60
    trade("G45", 1, real=2.0), complete("G45", 45),
    # G30: graduates at exactly 30 s -> closed at 30
    trade("G30", 1, real=2.0), complete("G30", 30),
    # CURVE: curve falls to 1% of its peak by 10 s -> closed by the curve rule (0.01 <= 1% of 1.0)
    trade("CURVE", 1, real=1.0), trade("CURVE", 10, "c2", False, 0.9, 0.01),
]


def rows(df):
    return {(r.mint, r.checkpoint): r for r in df.collect()}


def static(events):
    return core.checkpoint_features(spark().createDataFrame([tuple(e[c] for c in COLS) for e in events], EV_DDL))


class StaticFeatures(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.r = rows(static(EVENTS))

    def test_offset_cut(self):
        a30, a60 = self.r[("A", 30)], self.r[("A", 60)]
        self.assertEqual((a30.n_trades, a30.n_wallets), (2, 2))
        self.assertAlmostEqual(a30.buy_sol, 0.3)
        self.assertAlmostEqual(a30.sell_sol, 0.0)
        self.assertAlmostEqual(a30.real_sol_now, 0.9)
        self.assertEqual(a60.n_trades, 3)
        self.assertAlmostEqual(a60.sell_sol, 0.3)
        self.assertAlmostEqual(a60.real_sol_now, 0.5)

    def test_later_trade_does_not_change_earlier_checkpoint(self):
        more = static(EVENTS + [trade("A", 31, "late", sol=5.0, real=9.0), trade("A", 59, "x", real=0.0)])
        self.assertEqual(rows(more)[("A", 30)], self.r[("A", 30)])

    def test_open_t_graduation(self):
        self.assertEqual((self.r[("G20", 30)].open_t, self.r[("G20", 60)].open_t), (0, 0))
        self.assertEqual((self.r[("G45", 30)].open_t, self.r[("G45", 60)].open_t), (1, 0))
        self.assertEqual(self.r[("G30", 30)].open_t, 0)
        self.assertEqual(self.r[("A", 60)].open_t, 1)

    def test_open_t_curve(self):
        self.assertEqual(self.r[("CURVE", 30)].open_t, 0)


class StreamingFeatures(unittest.TestCase):
    """File-source stream: each json file is one micro-batch, in the order written."""

    def run_stream(self, batches):
        s = spark()
        with TempDir() as d:
            src, out = os.path.join(d, "in"), os.path.join(d, "out")
            os.makedirs(src)
            ev = (s.readStream.schema(EV_DDL).option("maxFilesPerTrigger", 1).json(src))
            q = (core.checkpoint_features(ev, watermark="90 seconds").writeStream.outputMode("append")
                 .format("memory").queryName(f"t{int(time.time() * 1000)}").option("checkpointLocation", out).start())
            for i, b in enumerate(batches):
                with open(os.path.join(src, f"b{i:03d}.json"), "w") as f:
                    f.write("\n".join(json.dumps(e) for e in b))
                q.processAllAvailable()
            name = q.name
            q.stop()
            return rows(s.table(name))

    def test_stream_equals_static_and_counts_late_trade(self):
        late = trade("A", 15, "late", sol=0.05, real=0.95)          # event time 15 s, sent after A's 31 s trade
        far = trade("Z", 0, created=C + 10_000)                     # moves the watermark past every group
        got = self.run_stream([EVENTS, [late], [far], [trade("Z", 1, created=C + 10_001)]])
        want = rows(static(EVENTS + [late]))
        for k, v in want.items():
            self.assertIn(k, got)
            self.assertEqual(got[k], v, k)
        self.assertEqual(got[("A", 30)].n_trades, 3)


if __name__ == "__main__":
    unittest.main()
