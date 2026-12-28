"""Speed-layer events from the live Kafka records of ingest/replay_stream.py and ingest/collect_stream.py.

Trade and graduation records carry no created_ts, offset_s or source position. speed_events joins them to their
create record by mint (stream-stream inner join, event time within [created, created + MAX_OFFSET_S]) and returns
the columns batch/core.py checkpoint_features expects, plus cr_time (the create's event time, carrying the join's
watermark: pass checkpoint_features(..., time_col="cr_time") on a stream, with a watermark delay above
MAX_OFFSET_S). Tokens created before the stream started have no create
record and are dropped.

Only tokens priced in SOL are scored (docs/CONVENTIONS.md, Quote currency): a create whose v_sol (virtual SOL
reserves at creation) is not SOL_VIRTUAL_RESERVE_0 is dropped, so none of its trades are joined. A create without
v_sol (collector output older than that field) is kept.

Tie order: (slot, tx_index) ties are broken by arrival order in Kafka, src_file = partition, src_row = offset.
Every record of a mint goes to one partition (key = mint) and the replay sends ties in HF source order, so this
equals the batch order (slot, tx_index NULL last, src_file, src_row with hf_row). On a live stream there is no HF
row: arrival order is the order.
"""
from pyspark.sql import DataFrame, functions as F, types as T

from common.config import SOL_VIRTUAL_RESERVE_0

MAX_OFFSET_S = 60   # largest speed checkpoint
KAFKA_DDL = "topic string, partition int, offset long, value string, timestamp_ms long"
CREATE = T.StructType([T.StructField(n, t) for n, t in [
    ("mint", T.StringType()), ("ts", T.LongType()), ("creator", T.StringType()), ("v_sol", T.DoubleType()),
    ("seen_at", T.DoubleType())]])
EVENT = T.StructType([T.StructField(n, t) for n, t in [
    ("mint", T.StringType()), ("ts", T.LongType()), ("slot", T.LongType()), ("tx_index", T.LongType()),
    ("user", T.StringType()), ("is_buy", T.BooleanType()), ("sol", T.DoubleType()), ("real_sol", T.DoubleType()),
    ("seen_at", T.DoubleType())]])
GAP = T.StructType([T.StructField("from", T.LongType()), T.StructField("to", T.LongType()),
                    T.StructField("kind", T.StringType())])


def speed_events(kafka: DataFrame, watermark: str | None = None) -> DataFrame:
    """kafka: topic, partition, offset, value (JSON string), timestamp_ms -> events for checkpoint_features."""
    v_sol = F.col("c.v_sol")
    cr = (kafka.filter(F.col("topic") == "pump.create")
          .select(F.from_json("value", CREATE).alias("c"))
          .where(v_sol.isNull() | (F.round(v_sol * 1e9).cast("long") == SOL_VIRTUAL_RESERVE_0))
          .select(F.col("c.mint").alias("c_mint"), F.col("c.ts").alias("created_ts"),
                  F.timestamp_seconds(F.col("c.ts")).alias("cr_time")))
    ev = (kafka.filter(F.col("topic").isin("pump.trade", "pump.complete"))
          .select(F.when(F.col("topic") == "pump.trade", "trade").otherwise("complete").alias("kind"),
                  F.from_json("value", EVENT).alias("e"), "partition", "offset")
          .select("kind", "e.*", F.format_string("kafka-%05d", "partition").alias("src_file"),
                  F.col("offset").alias("src_row"))
          .withColumn("ev_time", F.timestamp_seconds("ts")))
    if watermark:
        cr, ev = cr.withWatermark("cr_time", watermark), ev.withWatermark("ev_time", watermark)
    j = ev.join(cr, (F.col("mint") == F.col("c_mint")) & (F.col("ev_time") >= F.col("cr_time"))
                & (F.col("ev_time") <= F.col("cr_time") + F.expr(f"INTERVAL {MAX_OFFSET_S} SECONDS")))
    return j.select(
        "kind", "mint", "created_ts", "ts", (F.col("ts") - F.col("created_ts")).alias("offset_s"),
        F.col("user").alias("wallet"), "is_buy", "sol", "real_sol", "slot", "tx_index", "src_file", "src_row",
        F.when(F.col("kind") == "complete", F.col("ts")).alias("graduated_ts"),
        (F.col("seen_at") * 1000).cast("long").alias("sent_ms"), "cr_time")


def gaps(kafka: DataFrame) -> DataFrame:
    """pump.gaps records (stream disconnections and known gaps sent by the replay) as kind, gap_start, gap_end."""
    return (kafka.filter(F.col("topic") == "pump.gaps").select(F.from_json("value", GAP).alias("g"))
            .select(F.col("g.kind").alias("kind"), F.col("g.from").alias("gap_start"), F.col("g.to").alias("gap_end")))
