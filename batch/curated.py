"""Batch curated: clean/ -> curated/tokens (pilot, one row per token created 10-31 Aug).

Label and exclusion: batch/core.py label_tokens (docs/CONVENTIONS.md, constants in common/config.py):
exclude = graduated within 5 s, or 24 h window past the end of the trade data, or not priced in SOL
(c_vsol != SOL_VIRTUAL_RESERVE_0; a missing c_vsol stops the job), or a
trade gap (>= 5 min) overlapping hour 1, or trade gaps covering >= 60 min of hours 1-24 (clean/gaps).
Creator history (batch/core.py creator_history): earlier tokens of the creator in the last 5 days, and how many
of them had a known outcome and survived at this token's creation.

spark-submit batch/curated.py
"""
import os
import time

from pyspark.sql import SparkSession, functions as F

from batch import core

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
spark = SparkSession.builder.appName("pilot-curated").getOrCreate()
t0 = time.time()

tok = spark.read.parquet(f"{ROOT}/clean/creates")
grad = spark.read.parquet(f"{ROOT}/clean/graduates")
tr = spark.read.parquet(f"{ROOT}/clean/trades").drop("dt")
gaps = spark.read.parquet(f"{ROOT}/clean/gaps")
cover_end = tr.agg(F.max("ts")).first()[0]
c = core.label_tokens(tok, grad, tr, gaps, cover_end=cover_end).cache()
c = c.join(core.creator_history(c), "mint", "left")
out = (c.withColumn("day", F.to_date(F.timestamp_seconds("created_ts")))
       .select("mint", "creator", "tx_signer", F.col("token_name").alias("name"), "symbol", "uri",
               F.coalesce("is_mayhem_mode", F.lit(False)).alias("mayhem"), "created_ts", "slot", "tx_index", "day",
               "graduated_ts", "grad_24h", "grad_5s", "n_trades_24h", "n_wallets_24h", "n_late_trades",
               "n_late_wallets", "max_real_sol_24h", "n_trades_1h", "peak_1h", "last_1h", "drained_1h",
               "buy_sol_24h", "sell_sol_24h", "gap1h_min", "gaplate_min", "c_vsol", "quote_excluded", "label",
               "exclude_base", "exclude",
               "outcome_ts", "cr_prev_n", "cr_prev_known", "cr_prev_surv"))
out.write.mode("overwrite").parquet(f"{ROOT}/curated/tokens")
r = spark.read.parquet(f"{ROOT}/curated/tokens").agg(
    F.count("*"), F.sum(F.col("exclude_base").cast("int")), F.sum(F.col("exclude").cast("int")),
    F.avg(F.when(~F.col("exclude"), F.col("label")))).first()
print(f"CURATED tokens {r[0]:,}, exclude_base {r[1]:,}, exclude {r[2]:,}, survival (kept) {r[3]:.4%}, "
      f"trade data ends {cover_end} in {time.time() - t0:.0f}s", flush=True)
spark.stop()
