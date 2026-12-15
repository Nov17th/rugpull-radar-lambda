"""Streaming pilot: two Structured Streaming queries in one Spark application.

1. Kafka -> HDFS raw (3f): pump.create, pump.trade, pump.complete as they arrive, written to
   raw/stream/<topic>/ as parquet partitioned by event hour (UTC); checkpoints on HDFS.
2. Speed layer (3g): per token and checkpoint t in (30, 60), the trades with offset_s <= t give
   n_trades, n_wallets, buy_sol, sell_sol, real_sol_now (last trade by slot, tx_index), real_sol_max and
   open_t_curve = (real_sol_max = 0 or real_sol_now > 1% of real_sol_max). A token's row for checkpoint t is
   emitted once the event-time watermark passes created_ts + t (watermark delay 90 s, larger than the
   largest checkpoint, so no trade of an open group can arrive late when the replay is in time order).
   Rows go to Elasticsearch index `scores` (id = mint:t) and to HDFS speed/scores (audit copy).
   No model yet: `score` is left empty. Graduation is not joined, so open_t here is the curve condition only.

spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 --conf spark.sql.shuffle.partitions=4 \
    speed/stream_pilot.py [--minutes N]
Few shuffle partitions keep each micro-batch short (64 partitions: ~15 s per batch; see speed/README.md).
"""
import json
import os
import sys
import time
import urllib.request

from pyspark.sql import SparkSession, functions as F, types as T

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
ES = os.environ.get("ES_URL", "http://elasticsearch:9200")
BOOT = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
RUN = os.environ.get("STREAM_RUN", "")  # speed checkpoint suffix (new shuffle partitions need a new checkpoint).
# The raw query always keeps one checkpoint: it resumes from its Kafka offsets, and a new checkpoint on the same
# output path would restart batch ids that the file sink log has already committed, so it would write nothing.
CPS = (30, 60)
SENTINEL = "__watermark__"   # end-of-replay event that moves the watermark past the last tokens
TRADE = T.StructType([T.StructField(n, t) for n, t in [
    ("mint", T.StringType()), ("wallet", T.StringType()), ("slot", T.LongType()), ("tx_index", T.LongType()),
    ("is_buy", T.BooleanType()), ("sol", T.DoubleType()), ("ts", T.LongType()), ("offset_s", T.LongType()),
    ("real_sol", T.DoubleType()), ("sent_ms", T.LongType())]])
SCORES_MAPPING = {"settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "1s"},
                  "mappings": {"properties": {
                      "mint": {"type": "keyword"}, "checkpoint": {"type": "short"},
                      "created_ts": {"type": "date", "format": "epoch_second"},
                      "due_ts": {"type": "date", "format": "epoch_second"},
                      "n_trades": {"type": "integer"}, "n_wallets": {"type": "integer"},
                      "buy_sol": {"type": "double"}, "sell_sol": {"type": "double"},
                      "real_sol_now": {"type": "double"}, "real_sol_max": {"type": "double"},
                      "open_t_curve": {"type": "byte"}, "score": {"type": "float"},
                      "last_sent_ms": {"type": "date", "format": "epoch_millis"},
                      "processed_ms": {"type": "date", "format": "epoch_millis"}}}}


def es(method, path, body=None, ctype="application/json"):
    data = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
    r = urllib.request.Request(f"{ES}{path}", data=data, method=method, headers={"Content-Type": ctype})
    with urllib.request.urlopen(r, timeout=60) as f:
        return json.loads(f.read() or b"{}")


def to_es(df, batch_id):
    df = df.filter(F.col("mint") != SENTINEL)
    rows = df.collect()
    if not rows:
        return
    now = int(time.time() * 1000)
    lines = []
    for r in rows:
        d = r.asDict()
        d["processed_ms"] = now
        lines += [json.dumps({"index": {"_id": f"{d['mint']}:{d['checkpoint']}"}}), json.dumps(d)]
    res = es("POST", "/scores/_bulk", ("\n".join(lines) + "\n").encode(), "application/x-ndjson")
    if res.get("errors"):
        raise RuntimeError(str([i for i in res["items"] if "error" in i["index"]][:3]))
    df.withColumn("processed_ms", F.lit(now)).write.mode("append").parquet(f"{ROOT}/speed/scores")


def main() -> None:
    minutes = float(sys.argv[sys.argv.index("--minutes") + 1]) if "--minutes" in sys.argv else None
    spark = SparkSession.builder.appName("pilot-stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        es("HEAD", "/scores")
    except urllib.error.HTTPError:
        es("PUT", "/scores", SCORES_MAPPING)

    src = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOT)
           .option("subscribe", "pump.create,pump.trade,pump.complete").option("startingOffsets", "latest")
           .option("maxOffsetsPerTrigger", 200000).load())

    # 1. Kafka -> HDFS raw, by event hour
    raw = (src.select("topic", "partition", "offset", F.col("key").cast("string").alias("mint"),
                      F.col("value").cast("string").alias("json"), F.col("timestamp").alias("kafka_ts"))
           .withColumn("event_ts", F.coalesce(F.get_json_object("json", "$.ts"),
                                              F.get_json_object("json", "$.created_ts"),
                                              F.get_json_object("json", "$.graduated_ts")).cast("long"))
           .withColumn("hour", F.date_format(F.timestamp_seconds("event_ts"), "yyyy-MM-dd-HH")))
    q_raw = (raw.writeStream.format("parquet").partitionBy("topic", "hour")
             .option("path", f"{ROOT}/raw/stream").option("checkpointLocation", f"{ROOT}/checkpoints/raw_stream")
             .trigger(processingTime="10 seconds").start())

    # 2. Speed layer
    tr = (src.filter(F.col("topic") == "pump.trade")
          .select(F.from_json(F.col("value").cast("string"), TRADE).alias("t")).select("t.*")
          .withColumn("created_ts", F.col("ts") - F.col("offset_s"))
          .withColumn("checkpoint", F.explode(F.array(*[F.lit(c) for c in CPS])))
          .filter(F.col("offset_s") <= F.col("checkpoint"))
          .withColumn("due", F.timestamp_seconds(F.col("created_ts") + F.col("checkpoint")))
          .withWatermark("due", "90 seconds"))
    order = F.struct("slot", F.coalesce("tx_index", F.lit(2147483647)).alias("txi"), "ts", "wallet", "real_sol")
    feats = (tr.groupBy("mint", "checkpoint", "due", "created_ts").agg(
        F.count("*").alias("n_trades"), F.collect_set("wallet").alias("wallets"),
        F.sum(F.when(F.col("is_buy"), F.col("sol")).otherwise(0.0)).alias("buy_sol"),
        F.sum(F.when(~F.col("is_buy"), F.col("sol")).otherwise(0.0)).alias("sell_sol"),
        F.max(order).alias("last"), F.max("real_sol").alias("real_sol_max"), F.max("sent_ms").alias("last_sent_ms"))
        .select("mint", "checkpoint", "created_ts", F.unix_timestamp("due").alias("due_ts"), "n_trades",
                F.size("wallets").alias("n_wallets"), "buy_sol", "sell_sol",
                F.col("last.real_sol").alias("real_sol_now"), "real_sol_max",
                ((F.col("real_sol_max") == 0) | (F.col("last.real_sol") > 0.01 * F.col("real_sol_max"))).cast("int")
                .alias("open_t_curve"), F.lit(None).cast("float").alias("score"), "last_sent_ms"))
    q_speed = (feats.writeStream.outputMode("append").foreachBatch(to_es)
               .option("checkpointLocation", f"{ROOT}/checkpoints/speed_scores{RUN}")
               .trigger(processingTime="2 seconds").start())
    print("STREAM started", flush=True)
    if minutes:
        time.sleep(minutes * 60)
        for q in (q_raw, q_speed):
            q.stop()
    else:
        spark.streams.awaitAnyTermination()
    spark.stop()


if __name__ == "__main__":
    main()
