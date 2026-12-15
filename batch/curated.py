"""Batch curated: clean/ -> curated/tokens (pilot, one row per token created 10-31 Aug).

Label (docs/CONVENTIONS.md, survival floor 0.1 SOL as in the graph repo):
  survive = graduated within 24 h
            OR (not drained in hour 1 AND hours 1-24 hold >= 5 trades from >= 3 wallets other than the creator
                AND the peak real SOL of the 24 h window >= 0.1)
  drained in hour 1 = trades in [0, 3600] s exist, their peak real SOL > 0 and the last one (ordered by
                      slot, tx_index with nulls last) holds <= 1% of that peak.
  exclude_base = graduated within 5 s, or created_ts + 24 h past the end of the trade data.
Data-gap exclusions (data_gaps.csv) are not applied in the pilot.

spark-submit batch/curated.py
"""
import os
import time

from pyspark.sql import SparkSession, functions as F

from common.config import DRAIN_FRAC, DRAIN_WINDOW_S, LABEL_HORIZON_S, LATE_MIN_TRADES, LATE_MIN_WALLETS, SELF_GRAD_S

SURV_MIN_SOL = 0.1
ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
spark = SparkSession.builder.appName("pilot-curated").getOrCreate()
t0 = time.time()

tok = spark.read.parquet(f"{ROOT}/clean/creates")
grad = spark.read.parquet(f"{ROOT}/clean/graduates").groupBy("mint").agg(F.min("graduated_ts").alias("graduated_ts"))
tr = spark.read.parquet(f"{ROOT}/clean/trades").drop("dt")
cover_end = tr.agg(F.max("ts")).first()[0]

t = tr.join(tok.select("mint", "creator"), "mint")
in1h = F.col("offset_s").between(0, DRAIN_WINDOW_S)
late_other = (F.col("offset_s") > DRAIN_WINDOW_S) & (F.col("wallet") != F.col("creator"))
order = F.struct("slot", F.coalesce("tx_index", F.lit(2147483647)).alias("txi"), "ts", "wallet", "real_sol")
agg = t.groupBy("mint").agg(
    F.count("*").alias("n_trades_24h"),
    F.countDistinct("wallet").alias("n_wallets_24h"),
    F.count(F.when(late_other, 1)).alias("n_late_trades"),
    F.countDistinct(F.when(late_other, F.col("wallet"))).alias("n_late_wallets"),
    F.max("real_sol").alias("max_real_sol_24h"),
    F.count(F.when(in1h, 1)).alias("n_trades_1h"),
    F.max(F.when(in1h, F.col("real_sol"))).alias("peak_1h"),
    F.max(F.when(in1h, order)).alias("last1h"),
    F.sum(F.when(F.col("is_buy"), F.col("sol"))).alias("buy_sol_24h"),
    F.sum(F.when(~F.col("is_buy"), F.col("sol"))).alias("sell_sol_24h"),
).withColumn("last_1h", F.col("last1h.real_sol")).drop("last1h")

c = (tok.join(grad, "mint", "left").join(agg, "mint", "left")
     .na.fill(0, ["n_trades_24h", "n_wallets_24h", "n_late_trades", "n_late_wallets", "max_real_sol_24h",
                  "n_trades_1h", "buy_sol_24h", "sell_sol_24h"])
     .withColumn("grad_24h", F.coalesce(F.col("graduated_ts") - F.col("created_ts") <= LABEL_HORIZON_S, F.lit(False)))
     .withColumn("grad_5s", F.coalesce(F.col("graduated_ts") - F.col("created_ts") <= SELF_GRAD_S, F.lit(False)))
     .withColumn("drained_1h", F.coalesce((F.col("n_trades_1h") > 0) & (F.col("peak_1h") > 0)
                                          & (F.col("last_1h") <= DRAIN_FRAC * F.col("peak_1h")), F.lit(False)))
     .withColumn("late_ok", (F.col("n_late_trades") >= LATE_MIN_TRADES) & (F.col("n_late_wallets") >= LATE_MIN_WALLETS)
                 & (F.col("max_real_sol_24h") >= SURV_MIN_SOL))
     .withColumn("label", (F.col("grad_24h") | (~F.col("drained_1h") & F.col("late_ok"))).cast("int"))
     .withColumn("exclude_base", F.col("grad_5s") | (F.col("created_ts") + LABEL_HORIZON_S > F.lit(cover_end)))
     .withColumn("outcome_ts", F.when(F.col("grad_24h"), F.col("graduated_ts"))
                 .when(F.col("drained_1h"), F.col("created_ts") + DRAIN_WINDOW_S)
                 .otherwise(F.col("created_ts") + LABEL_HORIZON_S))
     .withColumn("day", F.to_date(F.timestamp_seconds("created_ts")))
     .select("mint", "creator", "tx_signer", F.col("token_name").alias("name"), "symbol", "uri",
             F.coalesce("is_mayhem_mode", F.lit(False)).alias("mayhem"), "created_ts", "slot", "tx_index", "day",
             "graduated_ts", "grad_24h", "grad_5s", "n_trades_24h", "n_wallets_24h", "n_late_trades", "n_late_wallets",
             "max_real_sol_24h", "n_trades_1h", "peak_1h", "last_1h", "drained_1h", "buy_sol_24h", "sell_sol_24h",
             "label", "exclude_base", "outcome_ts"))
c.write.mode("overwrite").parquet(f"{ROOT}/curated/tokens")
r = spark.read.parquet(f"{ROOT}/curated/tokens").agg(
    F.count("*"), F.sum(F.col("exclude_base").cast("int")),
    F.avg(F.when(~F.col("exclude_base"), F.col("label")))).first()
print(f"CURATED tokens {r[0]:,}, exclude_base {r[1]:,}, survival (kept) {r[2]:.4%}, trade data ends {cover_end} "
      f"in {time.time() - t0:.0f}s", flush=True)
spark.stop()
