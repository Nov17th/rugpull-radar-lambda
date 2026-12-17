"""Micro-batch progress lines of the streaming queries (speed/progress.py), used to measure latency and state.

summary() keeps, per micro-batch: query name, batch id, input rows, trigger and addBatch durations, the rows and
memory held by each kind of state (stream-stream join, aggregation), rows dropped by the watermark and the
watermark itself. The listener prints one "PROGRESS {json}" line per micro-batch.
"""
import json
import os
import time
import unittest

from pyspark.sql import functions as F

from speed import progress
from tests.sparkutil import TempDir, spark

P = {"id": "q", "runId": "r", "name": "speed", "timestamp": "2026-12-17T03:00:00.000Z", "batchId": 7,
     "numInputRows": 1200, "inputRowsPerSecond": 600.0, "processedRowsPerSecond": 400.0,
     "durationMs": {"addBatch": 2500, "getBatch": 1, "latestOffset": 3, "queryPlanning": 40,
                    "triggerExecution": 3000, "walCommit": 20},
     "eventTime": {"watermark": "2026-08-20T12:01:30.000Z"},
     "stateOperators": [
         {"operatorName": "symmetricHashJoin", "numRowsTotal": 900, "numRowsUpdated": 300,
          "memoryUsedBytes": 4000, "numRowsDroppedByWatermark": 2},
         {"operatorName": "stateStoreSave", "numRowsTotal": 50, "numRowsUpdated": 10,
          "memoryUsedBytes": 1000, "numRowsDroppedByWatermark": 5}],
     "sources": [], "sink": {}}


class Summary(unittest.TestCase):
    def test_fields(self):
        s = progress.summary(P)
        self.assertEqual(s["name"], "speed")
        self.assertEqual(s["batch"], 7)
        self.assertEqual(s["rows"], 1200)
        self.assertEqual(s["trigger_ms"], 3000)
        self.assertEqual(s["add_ms"], 2500)
        self.assertEqual(s["join_rows"], 900)
        self.assertEqual(s["agg_rows"], 50)
        self.assertEqual(s["state_bytes"], 5000)
        self.assertEqual(s["late_dropped"], 7)
        self.assertEqual(s["watermark"], "2026-08-20T12:01:30.000Z")

    def test_no_state_no_watermark(self):
        p = dict(P, stateOperators=[], eventTime={}, durationMs={"triggerExecution": 10})
        s = progress.summary(p)
        self.assertEqual((s["join_rows"], s["agg_rows"], s["state_bytes"], s["late_dropped"]), (0, 0, 0, 0))
        self.assertIsNone(s["watermark"])
        self.assertEqual(s["add_ms"], 0)

    def test_two_joins_add_up(self):
        j = P["stateOperators"][0]
        s = progress.summary(dict(P, stateOperators=[j, dict(j, numRowsTotal=100)]))
        self.assertEqual(s["join_rows"], 1000)
        self.assertEqual(s["agg_rows"], 0)

    def test_line_round_trip(self):
        line = progress.line(P)
        self.assertTrue(line.startswith("PROGRESS "))
        self.assertEqual(json.loads(line[len("PROGRESS "):]), progress.summary(P))

    def test_parse_log(self):
        text = "noise\n" + progress.line(P) + "\nWARN x\n" + progress.line(dict(P, batchId=8)) + "\n"
        self.assertEqual([r["batch"] for r in progress.parse(text.splitlines())], [7, 8])


class Listener(unittest.TestCase):
    def test_listener_prints_a_line_per_batch(self):
        s = spark()
        got = []
        lst = progress.Listener(emit=got.append)
        s.streams.addListener(lst)
        try:
            with TempDir() as d:
                src = os.path.join(d, "in")
                os.makedirs(src)
                s.createDataFrame([(1, "a"), (2, "b")], "k int, v string").write.json(os.path.join(src, "b0"))
                df = (s.readStream.schema("k int, v string").json(os.path.join(src, "*"))
                      .groupBy("v").agg(F.count("*").alias("n")))
                q = (df.writeStream.queryName("t_progress").outputMode("complete").format("memory")
                     .option("checkpointLocation", os.path.join(d, "cp")).start())
                q.processAllAvailable()
                q.stop()
            for _ in range(50):   # listener events are delivered asynchronously
                if any(json.loads(x[9:])["name"] == "t_progress" and json.loads(x[9:])["rows"] == 2 for x in got):
                    break
                time.sleep(0.1)
        finally:
            s.streams.removeListener(lst)
        mine = [json.loads(x[9:]) for x in got if x.startswith("PROGRESS ")]
        mine = [r for r in mine if r["name"] == "t_progress"]
        self.assertTrue(any(r["rows"] == 2 for r in mine), got)
        self.assertTrue(all(r["agg_rows"] >= 0 for r in mine))
        self.assertTrue(any(r["agg_rows"] == 2 for r in mine), mine)


if __name__ == "__main__":
    unittest.main()
