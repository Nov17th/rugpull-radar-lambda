"""Check curated/tokens against the graph repo's pilot tokens.parquet (tokens created 10-27 Aug).

The reference (columns mint, label, exclude, exclude_base, n_trades_24h, n_wallets_24h, max_real_sol_24h,
drained_1h, grad_24h) is put in HDFS at ref/tokens by the pilot runbook. Reports token counts, survival rates
and per-token agreement of the label and its inputs.

spark-submit batch/compare_ref.py
"""
import os

from pyspark.sql import SparkSession, functions as F

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
spark = SparkSession.builder.appName("pilot-compare").getOrCreate()
ref = spark.read.parquet(f"{ROOT}/ref/tokens")
lo, hi = 1786320000, 1787875200    # [2026-08-10, 2026-08-28)
cur = spark.read.parquet(f"{ROOT}/curated/tokens").filter((F.col("created_ts") >= lo) & (F.col("created_ts") < hi))
ref = ref.filter((F.col("created_ts") >= lo) & (F.col("created_ts") < hi))
j = cur.alias("c").join(ref.alias("r"), "mint", "full_outer")
cols = ["label", "n_trades_24h", "n_wallets_24h", "drained_1h", "grad_24h", "exclude_base"]
aggs = [F.count(F.when(F.col("c.created_ts").isNotNull(), 1)).alias("n_cur"),
        F.count(F.when(F.col("r.created_ts").isNotNull(), 1)).alias("n_ref"),
        F.count(F.when(F.col("c.created_ts").isNotNull() & F.col("r.created_ts").isNotNull(), 1)).alias("n_both"),
        F.avg("c.label").alias("surv_cur_all"), F.avg("r.label").alias("surv_ref_all"),
        F.avg(F.when(~F.col("c.exclude_base"), F.col("c.label"))).alias("surv_cur_kept"),
        F.avg(F.when(~F.col("r.exclude_base"), F.col("r.label"))).alias("surv_ref_kept_base"),
        F.avg(F.when(~F.col("r.exclude"), F.col("r.label"))).alias("surv_ref_kept_full"),
        F.count(F.when(F.abs(F.col("c.max_real_sol_24h") - F.col("r.max_real_sol_24h")) > 1e-9, 1)).alias("diff_max_real_sol_24h")]
aggs += [F.count(F.when(~F.col(f"c.{x}").eqNullSafe(F.col(f"r.{x}")) & F.col("c.created_ts").isNotNull()
                        & F.col("r.created_ts").isNotNull(), 1)).alias(f"diff_{x}") for x in cols]
r = j.agg(*aggs).first().asDict()
for k, v in r.items():
    print(f"COMPARE {k}: {v:,.6f}" if isinstance(v, float) else f"COMPARE {k}: {v:,}", flush=True)
spark.stop()
