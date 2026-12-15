"""Batch clean: raw/ -> clean/ (pilot).

trades: a null is_buy is a sell; de-duplicate on (mint, wallet, slot, tx_index, is_buy, sol), since the
source files overlap; write parquet partitioned by trade day (dt, UTC).
creates and graduates are copied unchanged (one row per mint already).

spark-submit batch/clean.py
"""
import os
import time

from pyspark.sql import SparkSession, functions as F

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
spark = SparkSession.builder.appName("pilot-clean").getOrCreate()
t0 = time.time()

raw = spark.read.parquet(f"{ROOT}/raw/trades")
n_raw = raw.count()
n_null = raw.filter(F.col("is_buy").isNull()).count()
tr = (raw.withColumn("is_buy", F.coalesce("is_buy", F.lit(False)))
         .dropDuplicates(["mint", "wallet", "slot", "tx_index", "is_buy", "sol"])
         .withColumn("dt", F.to_date(F.timestamp_seconds("ts"))))
tr.repartition("dt").write.mode("overwrite").partitionBy("dt").parquet(f"{ROOT}/clean/trades")
n_clean = spark.read.parquet(f"{ROOT}/clean/trades").count()

for name in ("creates", "graduates"):
    spark.read.parquet(f"{ROOT}/raw/{name}").write.mode("overwrite").parquet(f"{ROOT}/clean/{name}")

print(f"CLEAN raw trades {n_raw:,} (is_buy null {n_null:,}) -> clean {n_clean:,} "
      f"(removed {n_raw - n_clean:,} duplicates) in {time.time() - t0:.0f}s", flush=True)
spark.stop()
