"""Check the speed layer against the batch layer for the replayed tokens (3h).

Batch side: clean/trades with offset_s <= t, same definitions as speed/stream_pilot.py, for tokens created in
[--start, --end). Speed side: speed/scores on HDFS (same rows as the Elasticsearch index `scores`).
A row matches when counts are equal and SOL amounts agree within 1e-9.

spark-submit speed/compare_batch.py --start 2026-08-20T12:00 --end 2026-08-20T14:00
"""
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

import os
ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
arg = lambda k: sys.argv[sys.argv.index(k) + 1]
ep = lambda d: int(datetime.fromisoformat(d).replace(tzinfo=timezone.utc).timestamp())
lo, hi = ep(arg("--start")), ep(arg("--end"))
spark = SparkSession.builder.appName("pilot-compare-speed").getOrCreate()

tok = spark.read.parquet(f"{ROOT}/clean/creates").filter((F.col("created_ts") >= lo) & (F.col("created_ts") < hi))
tr = (spark.read.parquet(f"{ROOT}/clean/trades").filter(F.col("dt") == F.to_date(F.lit(arg("--start")[:10])))
      .join(tok.select("mint"), "mint"))
order = F.struct("slot", F.coalesce("tx_index", F.lit(2147483647)).alias("txi"), "ts", "wallet", "real_sol")
batch = None
for t in (30, 60):
    b = (tr.filter(F.col("offset_s") <= t).groupBy("mint").agg(
        F.count("*").alias("n_trades"), F.countDistinct("wallet").alias("n_wallets"),
        F.sum(F.when(F.col("is_buy"), F.col("sol")).otherwise(0.0)).alias("buy_sol"),
        F.sum(F.when(~F.col("is_buy"), F.col("sol")).otherwise(0.0)).alias("sell_sol"),
        F.max(order).alias("last"), F.max("real_sol").alias("real_sol_max"))
        .select("mint", F.lit(t).alias("checkpoint"), "n_trades", "n_wallets", "buy_sol", "sell_sol",
                F.col("last.real_sol").alias("real_sol_now"), "real_sol_max"))
    batch = b if batch is None else batch.unionByName(b)
batch = batch.withColumn("open_t_curve", ((F.col("real_sol_max") == 0)
                                          | (F.col("real_sol_now") > 0.01 * F.col("real_sol_max"))).cast("int"))
speed = (spark.read.parquet(f"{ROOT}/speed/scores").join(tok.select("mint"), "mint")
         .dropDuplicates(["mint", "checkpoint"]))
j = batch.alias("b").join(speed.alias("s"), ["mint", "checkpoint"], "full_outer")
close = lambda c: F.abs(F.col(f"b.{c}") - F.col(f"s.{c}")) <= 1e-9
same = (F.col("b.n_trades") == F.col("s.n_trades")) & (F.col("b.n_wallets") == F.col("s.n_wallets")) \
    & close("buy_sol") & close("sell_sol") & close("real_sol_now") & close("real_sol_max") \
    & (F.col("b.open_t_curve") == F.col("s.open_t_curve"))
res = (j.groupBy("checkpoint").agg(
    F.count(F.when(F.col("b.n_trades").isNotNull(), 1)).alias("batch_rows"),
    F.count(F.when(F.col("s.n_trades").isNotNull(), 1)).alias("speed_rows"),
    F.count(F.when(F.col("b.n_trades").isNotNull() & F.col("s.n_trades").isNotNull() & same, 1)).alias("match"),
    F.count(F.when(F.col("b.n_trades").isNotNull() & F.col("s.n_trades").isNotNull() & ~same, 1)).alias("differ"),
    F.count(F.when(F.col("s.n_trades").isNull(), 1)).alias("batch_only"),
    F.count(F.when(F.col("b.n_trades").isNull(), 1)).alias("speed_only")).orderBy("checkpoint").collect())
print(f"SPEED-vs-BATCH tokens created {arg('--start')} .. {arg('--end')}: {tok.count():,}", flush=True)
for r in res:
    print(f"SPEED-vs-BATCH {r.asDict()}", flush=True)
j.filter(F.col("b.n_trades").isNotNull() & F.col("s.n_trades").isNotNull() & ~same).select(
    "mint", "checkpoint", "b.n_trades", "s.n_trades", "b.real_sol_now", "s.real_sol_now").show(5, False)
spark.stop()
