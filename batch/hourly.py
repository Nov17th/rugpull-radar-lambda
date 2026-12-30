"""Hourly batch job: rebuild the token history of the last 6 days from the history files and the stream raw zone.

This closes the loop of the two layers: what the speed layer wrote to raw/stream is labelled by the batch code, and
the speed layer then reads the new curated/token_history (batch/build_features.py read_history).

6 days are enough: a feature looks back 5 days for an outcome, and an outcome comes at most 24 h after the creation.

Two sources, one handover time T (default: the first trade of the stream):
- before T: clean/ (creates, trades, graduates, gaps), read by trade day;
- from T on: raw/stream<RAW_RUN>, through the commit log of the file sink, so the open hour is included and files of an
  unfinished micro-batch are not. In a replay clean/ also holds the days after T; they are not read, or the table
  would know the future.
Time without data between the two sources counts as a trade gap, so the tokens hit by it are excluded.

asof is the newest trade minus --margin seconds: a micro-batch may not have the last seconds of every partition yet.
Events after asof are ignored. The result is a new folder token_history/asof=<asof>; the oldest ones are removed so
that --keep remain among those not newer than this run.

  spark-submit batch/hourly.py            # one run
  bash batch/hourly.sh                    # one run every hour
"""
import argparse
import os
import time

from pyspark.sql import DataFrame, SparkSession, functions as F

from batch import core, features
from batch.build_features import finished_histories
from common import bench, config as cfg

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
RAW_RUN = os.environ.get("RAW_RUN", "")
JOB = "hourly_history"
WINDOW_S = cfg.LOOKBACK_S + cfg.LABEL_HORIZON_S
RECORD = ("mint string, ts long, slot long, tx_index long, user string, creator string, name string, symbol string, "
          "uri string, mayhem boolean, v_sol double, is_buy boolean, sol double, real_sol double, "
          "`from` double, `to` double, kind string")
CREATE_COLS = ["mint", "creator", "tx_signer", "token_name", "symbol", "uri", "is_mayhem_mode", "created_ts", "slot",
               "tx_index", "c_vsol"]
TRADE_COLS = ["mint", "wallet", "ts", "slot", "tx_index", "is_buy", "sol", "real_sol", "src_file", "src_row"]
GAP_COLS = ["kind", "gap_start", "gap_end", "dur_s"]


def without_marker(raw: DataFrame) -> DataFrame:
    """raw/stream without the end-of-replay token, which would also move asof 10 minutes past the last trade.
    Records without a mint (gaps) stay."""
    return raw.filter(F.col("mint").isNull() | (F.col("mint") != cfg.END_MARKER))


def time_range(raw: DataFrame) -> tuple[int, int]:
    """First and last trade time of the stream."""
    r = raw.filter(F.col("topic") == cfg.TOPIC_TRADE).agg(F.min("event_ts"), F.max("event_ts")).first()
    if r[0] is None:
        raise ValueError("the stream raw zone holds no trade")
    return r[0], r[1]


def stream_records(raw: DataFrame) -> DataFrame:
    """raw/stream rows (topic, partition, offset, json) as typed records, each Kafka position once."""
    return (raw.dropDuplicates(["topic", "partition", "offset"])
            .select("topic", "partition", "offset", F.from_json("json", RECORD).alias("r"))
            .select("topic", "partition", "offset", "r.*"))


def combine(clean: dict, stream: DataFrame, handover: int, asof: int) -> dict:
    """creates, trades, graduates and gaps of the window ending at asof: clean/ before the handover, stream from it on.

    clean: dict of the clean/ tables. stream: stream_records. Stream trades get their Kafka position as the last key
    of the trade order, as in speed/events.py."""
    start = asof - WINDOW_S
    before = lambda df, ts: df.filter((F.col(ts) < handover) & (F.col(ts) <= asof))
    after = stream.filter((F.col("ts") >= handover) & (F.col("ts") <= asof))
    of = lambda topic: after.filter(F.col("topic") == topic)

    new = of(cfg.TOPIC_CREATE).select(
        "mint", "creator", F.col("user").alias("tx_signer"), F.col("name").alias("token_name"), "symbol", "uri",
        F.col("mayhem").alias("is_mayhem_mode"), F.col("ts").alias("created_ts"), "slot", "tx_index",
        F.round(F.col("v_sol") * 1e9).cast("long").alias("c_vsol"))
    creates = (before(clean["creates"], "created_ts").select(*CREATE_COLS).unionByName(new)
               .filter(F.col("created_ts") >= start).dropDuplicates(["mint"]))

    trades = (before(clean["trades"], "ts").select(*TRADE_COLS)
              .unionByName(of(cfg.TOPIC_TRADE).select(
                  "mint", F.col("user").alias("wallet"), "ts", "slot", "tx_index",
                  F.coalesce("is_buy", F.lit(False)).alias("is_buy"), "sol", "real_sol",
                  F.format_string("kafka-%05d", "partition").alias("src_file"), F.col("offset").alias("src_row")))
              .join(creates.select("mint", "created_ts"), "mint")
              .withColumn("offset_s", F.col("ts") - F.col("created_ts")).drop("created_ts")
              .filter(F.col("offset_s").between(0, cfg.LABEL_HORIZON_S)))

    graduates = (before(clean["graduates"], "graduated_ts").select("mint", "graduated_ts")
                 .unionByName(of(cfg.TOPIC_COMPLETE).select("mint", F.col("ts").alias("graduated_ts"))))

    # A gap that crosses the handover is known to both sources: each keeps its own part, with the full length in
    # dur_s, which decides whether it counts. A record without kind is a disconnection of the whole stream.
    old = clean["gaps"].select("kind", *[F.col(c).cast("long").alias(c) for c in GAP_COLS[1:]])
    gaps = (old.filter(F.col("gap_start") < handover).withColumn("gap_end", F.least("gap_end", F.lit(handover)))
            .unionByName(stream.filter((F.col("topic") == cfg.TOPIC_GAPS) & (F.col("to") > handover)).select(
                F.coalesce("kind", F.lit("trade")).alias("kind"),
                F.greatest(F.floor("from"), F.lit(handover)).cast("long").alias("gap_start"),
                F.ceil("to").cast("long").alias("gap_end"),
                (F.ceil("to") - F.floor("from")).cast("long").alias("dur_s"))))
    last = before(clean["trades"], "ts").agg(F.max("ts")).first()[0]
    hole = (last if last is not None else start, handover)
    if handover <= asof and hole[1] - hole[0] >= cfg.GAP_TRADE_MIN_S:
        gaps = (gaps.filter(~((F.col("kind") == "trade") & (F.col("gap_end") > hole[0])
                              & (F.col("gap_start") < hole[1])))
                .unionByName(gaps.sparkSession.createDataFrame([("trade", *hole, hole[1] - hole[0])],
                                                               "kind string, gap_start long, gap_end long, dur_s long")))
    return dict(creates=creates, trades=trades, graduates=graduates, gaps=gaps.dropDuplicates())


def recent_history(clean: dict, stream: DataFrame, handover: int, asof: int) -> DataFrame:
    """features.token_history of the tokens created in the 6 days before asof."""
    x = combine(clean, stream, handover, asof)
    cur = core.label_tokens(x["creates"], x["graduates"], x["trades"], x["gaps"], cover_end=asof)
    return features.token_history(cur.withColumnRenamed("token_name", "name"), asof)


def remove_old(spark: SparkSession, root: str, asof: int, keep: int) -> list[str]:
    """Delete the oldest tables so that `keep` remain among those with asof <= this run's."""
    old = [p for ts, p in finished_histories(spark, root) if ts <= asof][:-keep]
    for p in old:
        path = spark._jvm.org.apache.hadoop.fs.Path(p)
        path.getFileSystem(spark._jsc.hadoopConfiguration()).delete(path, True)
    return old


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--handover", type=int, help="Unix seconds; default: the first trade of the stream")
    ap.add_argument("--asof", type=int, help="Unix seconds; default: the newest trade minus --margin")
    ap.add_argument("--margin", type=int, default=30)
    ap.add_argument("--keep", type=int, default=24)
    a = ap.parse_args()
    if a.keep < 1:
        ap.error("--keep must be at least 1")
    spark = SparkSession.builder.appName(JOB).getOrCreate()
    run_id = bench.new_run_id(JOB)
    with bench.timed(JOB, run_id, "history") as m:
        raw = without_marker(spark.read.parquet(f"{ROOT}/raw/stream{RAW_RUN}"))
        seen = time_range(raw)
        handover = a.handover if a.handover is not None else seen[0]
        asof = a.asof if a.asof is not None else seen[1] - a.margin
        first_day = time.strftime("%Y-%m-%d", time.gmtime(asof - WINDOW_S))
        first_hour = time.strftime("%Y-%m-%d-%H", time.gmtime(asof - WINDOW_S))
        clean = {n: spark.read.parquet(f"{ROOT}/clean/{n}") for n in ("creates", "graduates", "gaps")}
        clean["trades"] = spark.read.parquet(f"{ROOT}/clean/trades").filter(F.col("dt") >= first_day)
        stream = stream_records(raw.filter(F.col("hour") >= first_hour))
        path = f"{ROOT}/curated/token_history/asof={asof}"
        recent_history(clean, stream, handover, asof).write.mode("overwrite").parquet(path)
        out = spark.read.parquet(path).agg(F.count("*"), F.count("label"), F.count("drain_ts")).first()
        m.update(rows=out[0], settled=out[1], drained=out[2], handover=handover, asof=asof)
    removed = remove_old(spark, ROOT, asof, a.keep)
    print(f"HOURLY {out[0]:,} tokens, {out[1]:,} settled, {out[2]:,} drained, as of {asof} -> {path}; "
          f"removed {len(removed)} old", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
