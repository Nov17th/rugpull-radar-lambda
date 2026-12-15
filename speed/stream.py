"""G1 speed-layer framework: Kafka events to normalized development observations.

This does not yet emit checkpoint scores or apply a model. A file-envelope mode
uses the same normalization and checkpoint handling without Kafka dependencies.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import time

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common.config import ES_URL, KAFKA_BOOTSTRAP
from common.es_sink import write_elasticsearch
from speed.events import ENVELOPE_SCHEMA, TOPICS, normalize_events


def read_events(spark, args):
    if args.source == "files":
        return (spark.readStream.schema(ENVELOPE_SCHEMA)
                .option("maxFilesPerTrigger", args.max_files_per_trigger).json(args.input))
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap)
            .option("subscribe", ",".join(TOPICS))
            .option("startingOffsets", args.starting_offsets)
            .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
            .load().select("topic", "partition", "offset",
                           F.col("timestamp").alias("kafka_timestamp"),
                           F.col("value").cast("string").alias("value")))


def start_query(spark, args):
    events = normalize_events(read_events(spark, args))
    writer = (events.writeStream.outputMode("append")
              .option("checkpointLocation", args.checkpoint))
    if args.sink == "elasticsearch":
        writer = writer.foreachBatch(lambda df, bid: write_elasticsearch(
            df, bid, args.es_url, args.index_prefix, args.bulk_size))
    else:
        writer = writer.format("json").option("path", args.output)
    if args.available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=args.trigger)
    return writer.start()


def arguments(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--source", choices=["kafka", "files"], default="kafka")
    ap.add_argument("--sink", choices=["elasticsearch", "json"], default="elasticsearch")
    ap.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP)
    ap.add_argument("--starting-offsets", default="latest")
    ap.add_argument("--max-offsets-per-trigger", type=int, default=10000)
    ap.add_argument("--input", help="Directory of synthetic/exported Kafka-envelope JSON files")
    ap.add_argument("--max-files-per-trigger", type=int, default=1)
    ap.add_argument("--output", help="Directory for the JSON development sink")
    ap.add_argument("--checkpoint", required=True, help="Unique checkpoint path for this source/sink")
    ap.add_argument("--es-url", default=ES_URL)
    ap.add_argument("--index-prefix", default="speed-events")
    ap.add_argument("--bulk-size", type=int, default=500)
    ap.add_argument("--available-now", action="store_true")
    ap.add_argument("--trigger", default="5 seconds")
    ap.add_argument("--master", help="Omit under spark-submit; use local[2] for a local smoke run")
    ap.add_argument("--partitions", type=int, default=2)
    ap.add_argument("--progress-json", type=Path, help="Write a small run/progress summary")
    args = ap.parse_args(argv)
    if args.source == "files" and not args.input:
        ap.error("--source files requires --input")
    if args.sink == "json" and not args.output:
        ap.error("--sink json requires --output")
    if min(args.bulk_size, args.partitions, args.max_offsets_per_trigger,
           args.max_files_per_trigger) < 1:
        ap.error("Batch sizes and partitions must be positive.")
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]*", args.index_prefix):
        ap.error("Use a lowercase Elasticsearch index prefix starting with a letter or digit.")
    return args


def main(argv=None):
    args = arguments(argv)
    started = time.monotonic()
    builder = (SparkSession.builder.appName("radar-speed-foundation")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", str(args.partitions)))
    if args.master:
        builder = builder.master(args.master)
    if args.source == "kafka":
        builder = builder.config("spark.jars.packages",
                                 f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    query = None
    try:
        query = start_query(spark, args)
        query.awaitTermination()
    except KeyboardInterrupt:
        if query is not None:
            query.stop()
    finally:
        try:
            if query is not None and query.isActive:
                query.stop()
            if query is not None and args.progress_json:
                summary = {
                    "finished_at": datetime.now(timezone.utc).isoformat(),
                    "spark_version": spark.version, "source": args.source, "sink": args.sink,
                    "elapsed_seconds": time.monotonic() - started,
                    "recent_progress": [json.loads(p.json) for p in query.recentProgress],
                }
                args.progress_json.parent.mkdir(parents=True, exist_ok=True)
                args.progress_json.write_text(json.dumps(summary, indent=2) + "\n")
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
