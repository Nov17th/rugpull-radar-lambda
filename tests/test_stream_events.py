"""Speed-layer input in the live record format of ingest/replay_stream.py.

Records carry no created_ts, offset_s or source position. The speed layer joins trades and graduations to their
create by mint (stream-stream join with watermarks) and breaks (slot, tx_index) ties by arrival order in Kafka
(partition, offset): the replay sends ties in HF source order and keys every record of a mint to one partition,
so this equals the batch order (slot, tx_index NULL last, src_file, src_row). On a live stream there is no
HF row and arrival order is the order. pump.gaps records are parsed but do not change features. A token whose
create carries v_sol other than 30 SOL (not priced in SOL) gets no features; one with 30 SOL or no v_sol does.
"""
import json
import os
import time
import unittest

from batch import core
from speed import events
from tests.sparkutil import TempDir, spark

C = 6_000_000


def create(m, ts, v_sol=None):
    rec = {"mint": m, "ts": ts, "quote_mint": None, "sig": "s", "slot": ts, "tx_index": 0, "name": m, "symbol": m,
           "uri": "", "bonding_curve": "bc", "user": "cr", "creator": "cr", "mayhem": False, "seen_at": 1.0}
    if v_sol is not None:
        rec["v_sol"] = v_sol
    return rec


def trade(m, ts, user, is_buy, sol, real, slot=None, txi=0):
    return {"mint": m, "ts": ts, "quote_mint": None, "sig": "s", "slot": slot or ts, "tx_index": txi, "user": user,
            "is_buy": is_buy, "sol": sol, "token_amount": 1, "v_sol": 30.0 + real, "v_tok": 1, "real_sol": real,
            "real_tok": 1, "quote_amount": None, "real_quote": None, "seen_at": 2.0}


def complete(m, ts):
    return {"mint": m, "ts": ts, "quote_mint": None, "sig": "s", "slot": ts, "tx_index": 0, "user": None,
            "bonding_curve": "bc", "seen_at": 3.0}


# (topic, record) in send order. TIE: two trades on (slot 20, tx 5); arrival order buy-then-sell (HF order), so
# the curve ends at 0.005 of a 1.0 peak by 30 s: closed. OLD: created before the stream started (no create record):
# its trades are dropped. GR: graduates at 25 s.
SENT = [
    ("pump.create", create("TIE", C)), ("pump.create", create("GR", C)),
    ("pump.trade", trade("TIE", C + 1, "a", True, 1.0, 1.0)),
    ("pump.trade", trade("OLD", C + 2, "x", True, 1.0, 1.0)),
    ("pump.trade", trade("GR", C + 3, "b", True, 2.0, 2.0)),
    ("pump.trade", trade("TIE", C + 20, "z", True, 0.2, 0.8, slot=C + 20, txi=5)),
    ("pump.trade", trade("TIE", C + 20, "a", False, 0.5, 0.005, slot=C + 20, txi=5)),
    ("pump.complete", complete("GR", C + 25)),
    ("pump.gaps", {"from": C + 26, "to": C + 400, "rpc": None, "kind": "trade"}),
    ("pump.trade", trade("TIE", C + 40, "c", True, 0.3, 0.9)),
]
LATE = [("pump.create", create("ZZ", C + 10_000)), ("pump.trade", trade("ZZ", C + 10_001, "q", True, 0.1, 0.1)),
        ("pump.create", create("ZY", C + 10_002)), ("pump.trade", trade("ZY", C + 10_003, "q", True, 0.1, 0.1))]


def kafka_rows(sent, start=0):
    """Rows as the Kafka source gives them: one partition per mint (hash), offsets in send order."""
    rows, off = [], {}
    for i, (topic, rec) in enumerate(sent, start):
        p = sum(map(ord, rec.get("mint", "gaps"))) % 3
        off[(topic, p)] = off.get((topic, p), start) + 1
        rows.append({"topic": topic, "partition": p, "offset": off[(topic, p)], "value": json.dumps(rec),
                     "timestamp_ms": int(time.time() * 1000)})
    return rows


class StreamEvents(unittest.TestCase):
    def test_static_features_from_records(self):
        s = spark()
        df = s.createDataFrame(kafka_rows(SENT), events.KAFKA_DDL)
        r = {(x.mint, x.checkpoint): x for x in core.checkpoint_features(events.speed_events(df)).collect()}
        self.assertNotIn(("OLD", 30), r)
        t30, t60 = r[("TIE", 30)], r[("TIE", 60)]
        self.assertEqual((t30.n_trades, t30.n_wallets), (3, 2))
        self.assertAlmostEqual(t30.real_sol_now, 0.005)
        self.assertEqual(t30.open_t, 0)
        self.assertEqual((t60.n_trades, t60.open_t), (4, 1))
        self.assertEqual((r[("GR", 30)].open_t, r[("GR", 30)].n_trades), (0, 1))

    def test_non_sol_token_dropped(self):
        sent = [("pump.create", create("SOLT", C, v_sol=30.0)), ("pump.create", create("USDC", C, v_sol=4.292)),
                ("pump.trade", trade("SOLT", C + 1, "a", True, 1.0, 1.0)),
                ("pump.trade", trade("USDC", C + 1, "a", True, 0.0, 0.0))]
        df = spark().createDataFrame(kafka_rows(sent), events.KAFKA_DDL)
        mints = {x.mint for x in core.checkpoint_features(events.speed_events(df)).collect()}
        self.assertEqual(mints, {"SOLT"})

    def test_gaps_parsed(self):
        df = spark().createDataFrame(kafka_rows(SENT), events.KAFKA_DDL)
        g = events.gaps(df).collect()
        self.assertEqual([(x.kind, x.gap_start, x.gap_end) for x in g], [("trade", C + 26, C + 400)])

    def test_stream_equals_static(self):
        s = spark()
        static = {(x.mint, x.checkpoint): x for x in
                  core.checkpoint_features(events.speed_events(s.createDataFrame(kafka_rows(SENT), events.KAFKA_DDL)))
                  .drop("last_sent_ms").collect()}
        with TempDir() as d:
            src = os.path.join(d, "in")
            os.makedirs(src)
            st = s.readStream.schema(events.KAFKA_DDL).option("maxFilesPerTrigger", 1).json(src)
            q = (core.checkpoint_features(events.speed_events(st, watermark="90 seconds"), time_col="cr_time")
                 .drop("last_sent_ms").writeStream.outputMode("append").format("memory")
                 .queryName(f"ev{int(time.time() * 1000)}").option("checkpointLocation", os.path.join(d, "cp")).start())
            for i, b in enumerate([kafka_rows(SENT[:5]), kafka_rows(SENT[5:], 100), kafka_rows(LATE[:2], 200),
                                   kafka_rows(LATE[2:], 300)]):
                with open(os.path.join(src, f"b{i:03d}.json"), "w") as f:
                    f.write("\n".join(json.dumps(r) for r in b))
                q.processAllAvailable()
            name = q.name
            q.stop()
            got = {(x.mint, x.checkpoint): x for x in s.table(name).collect() if x.mint in ("TIE", "GR")}
        self.assertEqual(set(got), set(static))
        for k in static:
            self.assertEqual(got[k], static[k], k)


if __name__ == "__main__":
    unittest.main()
