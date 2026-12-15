"""Normalize the current collector's Kafka envelopes using Spark SQL only."""
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.config import TOPIC_COMPLETE, TOPIC_CREATE, TOPIC_TRADE

TOPICS = (TOPIC_CREATE, TOPIC_TRADE, TOPIC_COMPLETE)
ENVELOPE_SCHEMA = T.StructType([
    T.StructField("topic", T.StringType()),
    T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()),
    T.StructField("kafka_timestamp", T.TimestampType()),
    T.StructField("value", T.StringType()),
])
PAYLOAD_SCHEMA = T.StructType([
    T.StructField("mint", T.StringType()),
    T.StructField("creator", T.StringType()),
    T.StructField("user", T.StringType()),
    T.StructField("sig", T.StringType()),
    T.StructField("slot", T.LongType()),
    T.StructField("ts", T.DoubleType()),
    T.StructField("seen_at", T.DoubleType()),
    T.StructField("is_buy", T.BooleanType()),
    T.StructField("sol", T.DoubleType()),
    T.StructField("real_sol", T.DoubleType()),
    T.StructField("_corrupt_record", T.StringType()),
])


def normalize_events(envelopes):
    parsed = envelopes.withColumn("payload", F.from_json("value", PAYLOAD_SCHEMA))
    chain_time = F.col("payload.ts").try_cast("timestamp")
    seen_time = F.col("payload.seen_at").try_cast("timestamp")
    event_time = F.coalesce(chain_time, seen_time, F.col("kafka_timestamp"))
    has_position = (F.col("topic").isNotNull() & F.col("partition").isNotNull()
                    & F.col("offset").isNotNull())
    identity = F.concat_ws(":", "topic", F.col("partition").cast("string"),
                           F.col("offset").cast("string"))
    fallback = F.concat(F.lit("invalid:"), F.sha2(F.concat_ws(
        "|", F.coalesce("topic", F.lit("")), F.coalesce("value", F.lit("")),
        F.coalesce(F.col("kafka_timestamp").cast("string"), F.lit(""))), 256))
    error = (F.when(F.col("topic").isNull() | ~F.col("topic").isin(*TOPICS), "unsupported_topic")
             .when(~has_position, "missing_source_position")
             .when(F.col("payload").isNull() | F.col("payload._corrupt_record").isNotNull(), "invalid_json")
             .when(F.col("payload.mint").isNull() | (F.trim("payload.mint") == ""), "missing_mint")
             .when(event_time.isNull(), "missing_event_time"))
    kind = (F.when(F.col("topic") == TOPIC_CREATE, "create")
            .when(F.col("topic") == TOPIC_TRADE, "trade")
            .when(F.col("topic") == TOPIC_COMPLETE, "complete"))
    time_source = (F.when(chain_time.isNotNull(), "payload_ts")
                   .when(seen_time.isNotNull(), "seen_at")
                   .when(F.col("kafka_timestamp").isNotNull(), "kafka_timestamp")
                   .otherwise("missing"))
    # Kafka positions survive micro-batch retries and retain distinct logs in one transaction.
    return parsed.select(
        F.when(has_position, identity).otherwise(fallback).alias("doc_id"),
        kind.alias("event_type"), F.col("payload.mint").alias("mint"),
        F.col("payload.creator").alias("creator"), F.col("payload.user").alias("wallet"),
        event_time.alias("event_time"), time_source.alias("event_time_source"),
        seen_time.alias("received_at"), F.col("payload.sig").alias("sig"),
        F.col("payload.slot").alias("slot"), F.col("payload.is_buy").alias("is_buy"),
        F.col("payload.sol").alias("sol"), F.col("payload.real_sol").alias("real_sol"),
        F.col("topic").alias("source_topic"), F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"), F.sha2("value", 256).alias("payload_hash"),
        F.date_format(F.coalesce(event_time, F.lit("1970-01-01").cast("timestamp")),
                      "yyyy.MM.dd").alias("event_date"),
        error.alias("validation_error"),
    )
