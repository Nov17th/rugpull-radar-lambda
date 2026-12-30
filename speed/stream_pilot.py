"""Streaming pilot: two Structured Streaming queries in one Spark application.

1. Kafka -> HDFS raw: pump.create, pump.trade, pump.complete, pump.meta and pump.gaps as they arrive, written to
   raw/stream/<topic>/ as parquet partitioned by event hour (UTC; ts, or fetched_at for metadata); checkpoints on
   HDFS.
2. Speed layer: batch/core.py checkpoint_features on trades and graduations (pump.complete) for
   t in (30, 60): n_trades, n_wallets, buy_sol, sell_sol, real_sol_now (last trade by slot, tx_index, source
   file, source row), real_sol_max and open_t (not graduated by created_ts + t and the curve above 1% of its
   peak). A row is emitted once the event-time watermark passes created_ts + t (delay 90 s).
   Open rows are scored by the batch GBT of their checkpoint (batch/model.py, models/gbt_<t> on HDFS, loaded at
   start). Rows go to the serving index `tokens` (speed part, serving/es.py), to the audit index `scores`
   (id = mint:t, for latency) and to HDFS speed/scores.
Every micro-batch of both queries prints a PROGRESS line (durations, state rows; speed/progress.py).

spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 --conf spark.sql.shuffle.partitions=4 \
    speed/stream_pilot.py [--minutes N]
Few shuffle partitions keep each micro-batch short (64 partitions: ~15 s per batch; see speed/README.md).
"""
import json
import os
import sys
import time
import urllib.request

from pyspark.sql import SparkSession, functions as F

from batch import core, model
from common.config import END_MARKER
from speed import events, progress
from serving import es as es_mod

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
ES = os.environ.get("ES_URL", "http://elasticsearch:9200")
BOOT = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
RUN = os.environ.get("STREAM_RUN", "")  # speed checkpoint suffix (new shuffle partitions need a new checkpoint).
# The raw query keeps one checkpoint per output path: it resumes from its Kafka offsets, and a new checkpoint on the
# same output path would restart batch ids that the file sink log has already committed, so it would write nothing.
# RAW_RUN names a new pair (raw/stream<RAW_RUN>, checkpoints/raw_stream<RAW_RUN>), e.g. for new Kafka topics.
RAW_RUN = os.environ.get("RAW_RUN", "")
CPS = (30, 60)
SENTINEL = END_MARKER   # end-of-replay token (speed/flush_watermark.py) that moves the watermark past the last tokens
SCORES_MAPPING = {"settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "1s"},
                  "mappings": {"properties": {**es_mod.SPEED_FIELDS, "mint": {"type": "keyword"},
                                              "created_ts": {"type": "date", "format": "epoch_second"},
                                              "last_sent_ms": {"type": "date", "format": "epoch_millis"}}}}
MODELS = {}


def es(method, path, body=None, ctype="application/json"):
    data = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
    r = urllib.request.Request(f"{ES}{path}", data=data, method=method, headers={"Content-Type": ctype})
    with urllib.request.urlopen(r, timeout=60) as f:
        return json.loads(f.read() or b"{}")


def to_es(df, batch_id):
    df = model.score(MODELS, df.filter(F.col("mint") != SENTINEL)).cache()
    rows = df.collect()
    if not rows:
        df.unpersist()
        return
    now = int(time.time() * 1000)
    docs = [dict(r.asDict(), processed_ms=now) for r in rows]
    lines = []
    for d in docs:
        lines += [json.dumps({"index": {"_id": f"{d['mint']}:{d['checkpoint']}"}}), json.dumps(d)]
    res = es("POST", "/scores/_bulk", ("\n".join(lines) + "\n").encode(), "application/x-ndjson")
    if res.get("errors"):
        raise RuntimeError(str([i for i in res["items"] if "error" in i["index"]][:3]))
    es_mod.bulk(ES, "tokens", es_mod.speed_actions(docs))
    df.withColumn("processed_ms", F.lit(now)).write.mode("append").parquet(f"{ROOT}/speed/scores")
    df.unpersist()


def main() -> None:
    minutes = float(sys.argv[sys.argv.index("--minutes") + 1]) if "--minutes" in sys.argv else None
    spark = SparkSession.builder.appName("pilot-stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(progress.Listener())   # one PROGRESS line per micro-batch (speed/progress.py)
    for idx, mapping in (("scores", SCORES_MAPPING), ("tokens", es_mod.TOKENS_MAPPING)):
        try:
            es("HEAD", f"/{idx}")
        except urllib.error.HTTPError:
            es("PUT", f"/{idx}", mapping)
    MODELS.update({t: model.load(spark, f"{ROOT}/models/gbt_{t}") for t in CPS})

    src = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOT)
           .option("subscribe", "pump.create,pump.trade,pump.complete,pump.meta,pump.gaps")
           .option("startingOffsets", "latest")
           .option("maxOffsetsPerTrigger", 200000).load())

    # 1. Kafka -> HDFS raw, by event hour
    raw = (src.select("topic", "partition", "offset", F.col("key").cast("string").alias("mint"),
                      F.col("value").cast("string").alias("json"), F.col("timestamp").alias("kafka_ts"))
           .withColumn("event_ts", F.coalesce(F.get_json_object("json", "$.ts"), F.get_json_object("json", "$.to"),
                                              F.get_json_object("json", "$.created_ts"),
                                              F.get_json_object("json", "$.graduated_ts"),
                                              F.get_json_object("json", "$.fetched_at")).cast("double").cast("long"))
           .withColumn("hour", F.date_format(F.timestamp_seconds("event_ts"), "yyyy-MM-dd-HH")))
    q_raw = (raw.writeStream.queryName("raw").format("parquet").partitionBy("topic", "hour")
             .option("path", f"{ROOT}/raw/stream{RAW_RUN}")
             .option("checkpointLocation", f"{ROOT}/checkpoints/raw_stream{RAW_RUN}")
             .trigger(processingTime="10 seconds").start())

    # 2. Speed layer: live records (ingest/replay_stream.py format) joined to their create (speed/events.py)
    kafka = src.select("topic", "partition", "offset", F.col("value").cast("string").alias("value"),
                       (F.unix_millis("timestamp")).alias("timestamp_ms"))
    feats = core.checkpoint_features(events.speed_events(kafka, watermark="90 seconds"), CPS, time_col="cr_time")
    q_speed = (feats.writeStream.queryName("speed").outputMode("append").foreachBatch(to_es)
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
