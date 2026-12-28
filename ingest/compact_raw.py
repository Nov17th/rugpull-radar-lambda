"""Compaction of the stream raw zone: one Parquet file per topic and event hour.

The raw query of speed/stream_pilot.py writes raw/stream<RAW_RUN>/topic=<t>/hour=<yyyy-MM-dd-HH>/ with one set of
files per micro-batch (every 10 s), so an hour holds hundreds of small files, each one a namenode object and a
task when read. This job copies the closed hours to raw/stream_compact<RAW_RUN>/, same partitions, one file per
topic and hour, de-duplicated on (topic, partition, offset) and sorted by them. The stream output itself is never
changed (the raw zone is never edited); readers of past hours use the compacted copy.

The stream output is read through its root, so Spark follows the file sink's commit log (_spark_metadata) and
never reads files of an unfinished micro-batch. Only the hours being compacted are overwritten (dynamic partition
overwrite), so a second run gives the same result. An hour is closed once at least --keep-open later event hours
exist. The default 2 waits one whole hour, so rows that reach Kafka late on another partition are in. Hours are
event time: a replay at x60 closes one every minute of wall time.

  spark-submit ingest/compact_raw.py                       # every closed hour not compacted yet
  spark-submit ingest/compact_raw.py --hours 2026-08-16-12 2026-08-16-13 --force
"""
import argparse
import os

from pyspark.sql import SparkSession, functions as F

from common import bench

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
RAW_RUN = os.environ.get("RAW_RUN", "")
JOB = "compact_raw"


def compact(spark, src: str, dst: str, hours: list[str] | None = None, keep_open: int = 2, force: bool = False,
            run_id: str | None = None) -> list[dict]:
    """Compact the given hours (default: closed hours not yet in dst). Returns one summary per hour."""
    run_id = run_id or bench.new_run_id(JOB)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    try:
        land = spark.read.parquet(src)
    except Exception as e:   # nothing committed by the stream yet
        print(f"no stream data in {src} ({type(e).__name__})", flush=True)
        return []
    present = sorted(r.hour for r in land.select("hour").distinct().collect())
    if hours is None:
        hours = present[:max(len(present) - keep_open, 0)]
        if not force:
            done = set()
            try:
                done = {r.hour for r in spark.read.parquet(dst).select("hour").distinct().collect()}
            except Exception:
                pass
            hours = [h for h in hours if h not in done]
    hours = [h for h in hours if h in present]
    if not hours:
        print("no closed hour to compact", flush=True)
        return []
    part = land.where(F.col("hour").isin(hours)).withColumn("_f", F.input_file_name())
    before = {(r.topic, r.hour): (r.files, r.rows) for r in
              part.groupBy("topic", "hour").agg(F.countDistinct("_f").alias("files"), F.count("*").alias("rows"))
              .collect()}
    with bench.timed(JOB, run_id, "write", hours=len(hours), topic_hours=len(before)) as m:
        out = (part.drop("_f").dropDuplicates(["topic", "partition", "offset"])
               .repartition(len(before), "topic", "hour").sortWithinPartitions("topic", "hour", "partition", "offset"))
        out.write.mode("overwrite").partitionBy("topic", "hour").parquet(dst)
        m["files_before"] = sum(v[0] for v in before.values())
    after = {(r.topic, r.hour): (r.files, r.rows) for r in
             spark.read.parquet(dst).where(F.col("hour").isin(hours)).withColumn("_f", F.input_file_name())
             .groupBy("topic", "hour").agg(F.countDistinct("_f").alias("files"), F.count("*").alias("rows")).collect()}
    res = []
    for k in sorted(before):
        r = {"topic": k[0], "hour": k[1], "files_before": before[k][0], "rows_before": before[k][1],
             "files_after": after.get(k, (0, 0))[0], "rows_after": after.get(k, (0, 0))[1]}
        res.append(r)
        print(f"{r['topic']:<14} {r['hour']}: {r['files_before']:>5} files {r['rows_before']:>9,} rows -> "
              f"{r['files_after']} file {r['rows_after']:,} rows", flush=True)
    bench.record(JOB, run_id, "summary", hours=len(hours),
                 files_before=sum(r["files_before"] for r in res), files_after=sum(r["files_after"] for r in res),
                 rows_before=sum(r["rows_before"] for r in res), rows=sum(r["rows_after"] for r in res))
    return res


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--hours", nargs="+", help="event hours yyyy-MM-dd-HH (default: closed hours)")
    ap.add_argument("--keep-open", type=int, default=2, help="newest event hours left alone (default 2)")
    ap.add_argument("--force", action="store_true", help="compact hours already in the compacted copy again")
    ap.add_argument("--src", default=f"{ROOT}/raw/stream{RAW_RUN}")
    ap.add_argument("--dst", default=f"{ROOT}/raw/stream_compact{RAW_RUN}")
    a = ap.parse_args()
    spark = SparkSession.builder.appName(JOB).getOrCreate()
    compact(spark, a.src, a.dst, a.hours, a.keep_open, a.force or bool(a.hours))
    spark.stop()


if __name__ == "__main__":
    main()
