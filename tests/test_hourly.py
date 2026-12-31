"""Hourly history (batch/hourly.py): history files before the handover and the stream after it give the same table as
complete data."""
import json
import os
import random
import unittest

from batch import core, features, hourly
from batch.build_features import finished_histories
from common import config as cfg
from tests.sparkutil import TempDir, spark

H, D = 3_600, 86_400
T0 = 20_000 * D
ASOF = T0 + 8 * D
HANDOVER = ASOF - 30 * H
MARKER_TS = ASOF - 60                # inside the window, so a marker that is not dropped stops the label job
CREATE_DDL = ("mint string, creator string, tx_signer string, token_name string, symbol string, uri string, "
              "is_mayhem_mode boolean, created_ts long, slot long, tx_index long, c_vsol long")
TRADE_DDL = ("mint string, wallet string, ts long, slot long, tx_index long, offset_s long, is_buy boolean, sol double, "
             "real_sol double, src_file string, src_row long")
GAP_DDL = "kind string, gap_start long, gap_end long, dur_s long"
GAPS = [("trade", HANDOVER - 200, HANDOVER + 200, 400),              # crosses the handover, 200 s on each side
        ("trade", ASOF - 5 * D, ASOF - 5 * D + 70 * 60, 70 * 60),
        ("create", HANDOVER + H, HANDOVER + 2 * H, H)]


def make(seed=0, n=260):
    """Tokens of 8 days and one more after ASOF, with trades and graduations."""
    rnd = random.Random(seed)
    creates, trades, grads = [], [], []
    for i in range(n):
        ts = T0 + rnd.randrange(9 * D)
        if i % 10 == 0:
            ts = HANDOVER - rnd.randrange(3 * H)          # trades on both sides of the handover
        vsol = cfg.SOL_VIRTUAL_RESERVE_0 if rnd.random() < 0.95 else 4_292_000_000
        mint, creator = f"m{i}", f"c{rnd.randrange(5)}"
        creates.append((mint, creator, creator, f"Name{rnd.randrange(4)}", "S", "u", False, ts, ts * 3, i, vsol))
        drained = rnd.random() < 0.5
        offs = sorted(rnd.randrange(H) for _ in range(6)) + sorted(rnd.randrange(H + 1, D) for _ in range(rnd.randrange(9)))
        for k, o in enumerate(offs):
            real = 0.001 if drained and k >= 5 else 1.0 + k
            trades.append((mint, f"w{rnd.randrange(6)}", ts + o, (ts + o) * 3, None, o, k % 2 == 0, 0.5, real, "f",
                           len(trades)))
        if rnd.random() < 0.2:
            grads.append((mint, ts + rnd.choice([3, 600, 10 * H, 30 * H])))
    for i, ts in enumerate(range(HANDOVER - 2 * H, ASOF, 240)):      # the stream is never silent for 5 minutes
        creates.append((f"b{i}", f"cb{i % 9}", f"cb{i % 9}", f"B{i}", "B", "u", False, ts, ts * 3, i,
                        cfg.SOL_VIRTUAL_RESERVE_0))
        for o, real in ((0, 2.0), (3000, 0.001 if i % 2 else 2.0)):
            trades.append((f"b{i}", f"w{i % 6}", ts + o, (ts + o) * 3, None, o, o == 0, 0.5, real, "f", len(trades)))
    return creates, trades, grads


def message(topic, off, rec, ts):
    return (topic, off % 3, off, rec["mint"] if "mint" in rec else None, json.dumps(rec), ts)


def stream_rows(creates, trades, grads):
    """The events from HANDOVER on as raw/stream rows; the first ten trades appear twice (same Kafka position)."""
    out = []
    for m, cr, signer, name, sym, uri, mayhem, ts, slot, txi, vsol in creates:
        out.append(("pump.create", dict(mint=m, creator=cr, user=signer, name=name, symbol=sym, uri=uri, mayhem=mayhem,
                                        ts=ts, slot=slot, tx_index=txi, v_sol=vsol / 1e9), ts))
    for m, w, ts, slot, txi, _, buy, sol, real, _, _ in trades:
        out.append(("pump.trade", dict(mint=m, user=w, ts=ts, slot=slot, tx_index=txi, is_buy=buy, sol=sol,
                                       real_sol=real), ts))
    out += [("pump.complete", dict(mint=m, ts=ts), ts) for m, ts in grads]
    out = [x for x in sorted(out, key=lambda x: x[2]) if x[2] >= HANDOVER]
    out += [("pump.gaps", {"from": a, "to": b, "rpc": None, "kind": k}, b) for k, a, b, _ in GAPS if b > HANDOVER]
    rows = [message(t, i, r, ts) for i, (t, r, ts) in enumerate(out)]
    end = {"mint": cfg.END_MARKER, "ts": MARKER_TS, "slot": 0, "tx_index": 0}      # as speed/flush_watermark.py sends it
    marker = [message("pump.create", 10**6, {**end, "creator": "-"}, MARKER_TS),
              message("pump.trade", 10**6, {**end, "user": "-", "is_buy": True, "sol": 0.0, "real_sol": 0.0}, MARKER_TS)]
    return rows + [r for r in rows if r[0] == "pump.trade"][:10] + marker


class Hourly(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        s, (creates, trades, grads) = spark(), make()
        cls.data = creates, trades, grads
        table = lambda rows, ddl: s.createDataFrame(rows, ddl).cache()
        # As in a replay: clean/ holds every day, also those after the handover.
        cls.clean = dict(creates=table(creates, CREATE_DDL), trades=table(trades, TRADE_DDL),
                         graduates=table(grads, "mint string, graduated_ts long"), gaps=table(GAPS, GAP_DDL))
        raw = table(stream_rows(creates, trades, grads),
                    "topic string, partition int, offset long, mint string, json string, event_ts long")
        cls.raw = hourly.without_marker(raw)
        cls.stream = hourly.stream_records(cls.raw).cache()

    @staticmethod
    def rows(df):
        return {r.mint: r.asDict() for r in df.collect()}

    def expected(self, asof, data=None, gaps=GAPS):
        """The same table from the full tables (data) cut at asof."""
        s, (creates, trades, grads) = spark(), data or self.data
        cur = core.label_tokens(
            s.createDataFrame([c for c in creates if asof - 6 * D <= c[7] <= asof], CREATE_DDL),
            s.createDataFrame([g for g in grads if g[1] <= asof], "mint string, graduated_ts long"),
            s.createDataFrame([t for t in trades if t[2] <= asof], TRADE_DDL),
            s.createDataFrame(gaps, GAP_DDL), cover_end=asof)
        return self.rows(features.token_history(cur.withColumnRenamed("token_name", "name"), asof))

    def test_equals_complete_data(self):
        for asof in (ASOF, HANDOVER + 2 * H):
            got, want = self.rows(hourly.recent_history(self.clean, self.stream, HANDOVER, asof)), self.expected(asof)
            self.assertEqual(set(got), set(want))
            for mint in want:
                self.assertEqual(got[mint], want[mint])
            drained = [r for r in want.values() if r["drain_ts"] and r["label"] is None]
            self.assertGreater(len(drained), 3)                                        # known before their 24 h end
            self.assertGreater(sum(not r["counted"] for r in want.values()), 5)

    def test_each_kafka_position_once(self):
        n = hourly.combine(self.clean, self.stream, HANDOVER, ASOF)["trades"].count()
        want = sum(t[2] <= ASOF and t[2] - t[5] >= ASOF - 6 * D for t in self.data[1])
        self.assertEqual(n, want)

    def test_end_marker_dropped(self):
        real = [t[2] for t in self.data[1] if t[2] >= HANDOVER]
        self.assertEqual(hourly.time_range(self.raw), (min(real), max(real)))
        self.assertEqual(self.raw.filter(self.raw.mint == cfg.END_MARKER).count(), 0)
        self.assertEqual(self.raw.filter("topic = 'pump.gaps'").count(), 2)             # records without a mint stay
        self.assertRaises(ValueError, hourly.time_range, self.raw.filter("topic = 'pump.gaps'"))

    def test_no_data_before_the_stream(self):
        """clean/ ends one day before the stream: the time between counts as a trade gap."""
        end = HANDOVER - D
        clean = {**self.clean, "trades": self.clean["trades"].filter(f"ts < {end}")}
        x = hourly.combine(clean, self.stream, HANDOVER, ASOF)
        holes = [(g.gap_start, g.gap_end) for g in x["gaps"].collect()
                 if g.kind == "trade" and g.gap_start < HANDOVER <= g.gap_end]
        self.assertEqual(len(holes), 1)
        last = max(t[2] for t in self.data[1] if t[2] < end)
        self.assertEqual(holes[0][0], last)
        got = self.rows(hourly.recent_history(clean, self.stream, HANDOVER, ASOF))
        hit = [r for r in got.values() if last - H < r["created_ts"] < HANDOVER]
        self.assertGreater(len(hit), 5)
        self.assertFalse(any(r["counted"] for r in hit))

    def test_remove_old(self):
        with TempDir() as d:
            for asof in (100, 200, 300, 400, 900):
                spark().createDataFrame([(asof,)], "asof_ts long").write.parquet(f"{d}/curated/token_history/asof={asof}")
            self.assertEqual(len(hourly.remove_old(spark(), d, 400, 2)), 2)
            self.assertEqual([a for a, _ in finished_histories(spark(), d)], [300, 400, 900])
            self.assertEqual(sorted(os.listdir(f"{d}/curated/token_history")), ["asof=300", "asof=400", "asof=900"])
            self.assertEqual(hourly.remove_old(spark(), d, 400, 5), [])

    def test_silence_in_the_stream(self):
        """The collector was off for 40 minutes and pump.gaps may not know: same table as with the gap recorded."""
        off, on = HANDOVER + 5 * H, HANDOVER + 5 * H + 40 * 60
        left = lambda rows, ts: [r for r in rows if not off < r[ts] < on]
        data = left(self.data[0], 7), left(self.data[1], 2), left(self.data[2], 1)
        last = max(t[2] for t in data[1] if t[2] <= off)
        first = min(t[2] for t in data[1] if t[2] >= on)
        stream = self.stream.filter(f"topic = 'pump.gaps' OR NOT (ts > {off} AND ts < {on})")
        cols = "topic", "partition", "offset", "from", "to", "kind"
        record = spark().createDataFrame([("pump.gaps", 0, 10**7, last + 2.4, first - 1.7, None)],
                                         "topic string, partition int, offset long, `from` double, `to` double, "
                                         "kind string")
        recorded = stream.unionByName(record.select(*cols), allowMissingColumns=True)
        # A day after the restart; in the middle of the silence; just after the restart, --margin seconds back.
        for asof in (ASOF, off + 20 * 60, first - 25):
            want = self.expected(asof, data, GAPS + [("trade", last, min(first, asof), min(first, asof) - last)])
            hit = [m for m, r in want.items() if last - H < r["created_ts"] <= last]
            self.assertGreater(len(hit), 10)
            self.assertFalse(any(want[m]["counted"] for m in hit))
            for name, x in (("not recorded", stream), ("recorded", recorded)):
                if x is recorded and asof < on:
                    continue                                    # the record is sent only when the data resumes
                with self.subTest(asof=asof - HANDOVER, pump_gaps=name):
                    got = self.rows(hourly.recent_history(self.clean, x, HANDOVER, asof))
                    self.assertEqual(got, want)
        late = [r for r in want.values() if last - 2 * H < r["created_ts"] < last - H - 300 and r["mint"][0] == "b"]
        self.assertTrue(late and all(r["counted"] for r in late))        # 40 min in hours 1-24 stay under the limit

    def test_overlapping_gaps_count_once(self):
        gaps = [("trade", 1000, 3000, 2000), ("trade", 1003, 2990, 1987), ("trade", 2900, 3400, 500),
                ("trade", 3400, 3500, 700), ("trade", 3450, 3700, 250), ("trade", 9000, 9300, 300),
                ("create", 1000, 3000, 2000), ("create", 1000, 3000, 2000)]
        got = {tuple(r) for r in hourly.merge_trade_gaps(spark().createDataFrame(gaps, GAP_DDL)).collect()}
        self.assertEqual(got, {("trade", 1000, 3500, 2500), ("trade", 3450, 3700, 250), ("trade", 9000, 9300, 300),
                               ("create", 1000, 3000, 2000)})


if __name__ == "__main__":
    unittest.main()
