"""Raw zone compaction (ingest/compact_raw.py) on a stream output written by a real file sink, as speed/stream_pilot.py
writes it (partitions topic and hour, one commit per micro-batch).

Cases: three micro-batches give several files per topic-hour; one record delivered twice (same topic, partition,
offset) is kept once; a file left by an unfinished micro-batch (not in the commit log) is not read; by default the
two newest hours stay open, with keep_open=1 only the newest; a second run compacts nothing new and --force gives
the same rows; every row keeps its columns.
"""
import json
import os
import shutil
import unittest

from pyspark.sql import functions as F

from ingest.compact_raw import compact
from tests.sparkutil import TempDir, spark

RAW_DDL = "topic string, partition int, offset long, mint string, json string, kafka_ts timestamp, event_ts long, hour string"


def batch(d, n, rows):
    with open(os.path.join(d, f"b{n}.json"), "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


def rec(topic, part, off, hour):
    return {"topic": topic, "partition": part, "offset": off, "mint": f"M{off}", "json": "{}",
            "kafka_ts": "2026-08-16T12:00:00Z", "event_ts": 0, "hour": hour}


class Compact(unittest.TestCase):
    def test_compact(self):
        s = spark()
        with TempDir() as d:
            inp, land, ck, dst = (os.path.join(d, x) for x in ("in", "land", "ck", "dst"))
            os.makedirs(inp)
            h1, h2, h3 = "2026-08-16-12", "2026-08-16-13", "2026-08-16-14"
            batches = [
                [rec("pump.trade", 0, i, h1) for i in range(5)] + [rec("pump.create", 1, 100, h1)],
                [rec("pump.trade", 0, i, h1) for i in range(5, 9)] + [rec("pump.trade", 0, 3, h1)]   # offset 3 again
                + [rec("pump.trade", 1, 50, h2)],
                [rec("pump.trade", 2, 70, h2), rec("pump.create", 1, 101, h2), rec("pump.trade", 0, 200, h3)],
            ]
            for n, rows in enumerate(batches):   # one micro-batch per input file
                batch(inp, n, rows)
                q = (s.readStream.schema(RAW_DDL).json(inp).writeStream.format("parquet")
                     .partitionBy("topic", "hour").option("path", land).option("checkpointLocation", ck)
                     .trigger(availableNow=True).start())
                q.awaitTermination()
            # a file of an unfinished micro-batch: present on disk, absent from the commit log
            stray = os.path.join(land, "topic=pump.trade", f"hour={h1}")
            src = next(f for f in os.listdir(stray) if f.endswith(".parquet"))
            shutil.copy(os.path.join(stray, src), os.path.join(stray, "part-99999-stray.parquet"))

            default = compact(s, land, os.path.join(d, "dst_default"))                # keep_open=2
            self.assertEqual(sorted((r["topic"], r["hour"]) for r in default),
                             [("pump.create", h1), ("pump.trade", h1)])

            res = {(r["topic"], r["hour"]): r for r in compact(s, land, dst, keep_open=1)}
            self.assertEqual(sorted(res), [("pump.create", h1), ("pump.create", h2), ("pump.trade", h1),
                                           ("pump.trade", h2)])                      # h3 is still open
            t1 = res[("pump.trade", h1)]
            self.assertEqual(t1["rows_before"], 10)   # 5 + 4 + the repeated offset; the stray file is not read
            self.assertEqual(t1["rows_after"], 9)
            self.assertGreaterEqual(t1["files_before"], 2)
            self.assertTrue(all(r["files_after"] == 1 for r in res.values()))
            out = s.read.parquet(dst)
            self.assertEqual(out.count(), 9 + 1 + 2 + 1)
            self.assertEqual(sorted(out.columns), sorted(RAW_DDL.replace(",", "").split()[::2]))
            self.assertEqual(out.groupBy("topic", "partition", "offset").count().where("count > 1").count(), 0)

            self.assertEqual(compact(s, land, dst, keep_open=1), [])                  # nothing new
            again = compact(s, land, dst, keep_open=1, force=True)
            self.assertEqual(len(again), 4)
            self.assertEqual(s.read.parquet(dst).count(), 13)
            self.assertEqual(sorted(r.offset for r in s.read.parquet(dst).where(
                (F.col("topic") == "pump.trade") & (F.col("hour") == h1)).collect()), list(range(9)))


if __name__ == "__main__":
    unittest.main()
