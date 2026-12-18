"""Batch clean: raw/ -> clean/ (pilot).

trades: a null is_buy is a sell; duplicates of (mint, wallet, slot, tx_index, is_buy, sol), which the
overlapping source files contain, keep the first copy by (source file, row in file), and every trade carries
src_file/src_row for the trade order (batch/core.py, as the graph repo). Written partitioned by trade day (dt, UTC).
creates, graduates and data gaps are copied unchanged.

spark-submit batch/clean.py
"""
import os
import time

from pyspark.sql import SparkSession, functions as F

from batch import core

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
spark = SparkSession.builder.appName("pilot-clean").getOrCreate()
t0 = time.time()

raw = core.read_trades(spark, f"{ROOT}/raw/trades")
n_raw = raw.count()
n_null = raw.filter(F.col("is_buy").isNull()).count()
tr = core.clean_trades(raw).withColumn("dt", F.to_date(F.timestamp_seconds("ts")))
tr.repartition("dt").write.mode("overwrite").partitionBy("dt").parquet(f"{ROOT}/clean/trades")
n_clean = spark.read.parquet(f"{ROOT}/clean/trades").count()

for name in ("creates", "graduates"):
    spark.read.parquet(f"{ROOT}/raw/{name}").write.mode("overwrite").parquet(f"{ROOT}/clean/{name}")
(spark.read.option("header", "true").option("inferSchema", "true").csv(f"{ROOT}/raw/gaps")
 .write.mode("overwrite").parquet(f"{ROOT}/clean/gaps"))

print(f"CLEAN raw trades {n_raw:,} (is_buy null {n_null:,}) -> clean {n_clean:,} "
      f"(removed {n_raw - n_clean:,} duplicates) in {time.time() - t0:.0f}s", flush=True)
spark.stop()
