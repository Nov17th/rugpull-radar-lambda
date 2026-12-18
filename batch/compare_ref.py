"""Check the batch label against the graph repo's development label table (dev/tokens, tokens created 10-27 Aug).

The reference ends its trade data at REF_COVER_END (last kept token created 1787874507, first token excluded
for the end of data created 1787874508), so labels are recomputed here from clean/ with the same end: trades
with ts <= REF_COVER_END, the same gaps, and batch/core.py label_tokens. The reference table predates the quote
rule, so its exclusion is compared as exclude_a1 = exclude OR c_vsol != 30 SOL (batch/prepare_pilot_input.py).
Every label column is compared per token; differing mints are written to compare/ref_diff and the first printed.

spark-submit batch/compare_ref.py
"""
import os

from pyspark.sql import SparkSession, functions as F

from batch import core

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
REF_COVER_END = 1787960907
lo, hi = 1786320000, 1787875200    # [2026-08-10, 2026-08-28)
spark = SparkSession.builder.appName("pilot-compare").getOrCreate()
tok = spark.read.parquet(f"{ROOT}/clean/creates").filter((F.col("created_ts") >= lo) & (F.col("created_ts") < hi))
tr = spark.read.parquet(f"{ROOT}/clean/trades").filter(F.col("ts") <= REF_COVER_END).drop("dt")
cur = core.label_tokens(tok, spark.read.parquet(f"{ROOT}/clean/graduates"), tr,
                        spark.read.parquet(f"{ROOT}/clean/gaps"), cover_end=REF_COVER_END)
ref = spark.read.parquet(f"{ROOT}/ref/tokens").filter((F.col("created_ts") >= lo) & (F.col("created_ts") < hi))
j = cur.alias("c").join(ref.alias("r"), "mint", "full_outer").cache()
both = F.col("c.created_ts").isNotNull() & F.col("r.created_ts").isNotNull()
exact = ["label", "quote_excluded", "drained_1h", "grad_24h", "grad_5s", "n_trades_24h", "n_wallets_24h",
         "n_late_trades", "n_late_wallets", "n_trades_1h"]
num = ["max_real_sol_24h", "peak_1h", "last_1h", "gap1h_min", "gaplate_min"]
diff = {x: ~F.col(f"c.{x}").eqNullSafe(F.col(f"r.{x}")) for x in exact}
diff["exclude"] = ~F.col("c.exclude").eqNullSafe(F.col("r.exclude_a1"))
diff.update({x: F.coalesce(F.abs(F.col(f"c.{x}") - F.col(f"r.{x}")) > 1e-9,
                           F.col(f"c.{x}").isNull() != F.col(f"r.{x}").isNull()) for x in num})
aggs = [F.count(F.when(F.col("c.created_ts").isNotNull(), 1)).alias("n_cur"),
        F.count(F.when(F.col("r.created_ts").isNotNull(), 1)).alias("n_ref"), F.count(F.when(both, 1)).alias("n_both"),
        F.avg(F.when(~F.col("c.exclude"), F.col("c.label"))).alias("surv_cur_kept"),
        F.avg(F.when(~F.col("r.exclude_a1"), F.col("r.label"))).alias("surv_ref_kept"),
        F.sum(F.col("c.exclude").cast("int")).alias("exclude_cur"), F.sum(F.col("r.exclude_a1").cast("int")).alias("exclude_ref_a1"),
        F.sum(F.col("c.quote_excluded").cast("int")).alias("quote_excluded_cur")]
aggs += [F.count(F.when(both & d, 1)).alias(f"diff_{x}") for x, d in diff.items()]
for k, v in j.agg(*aggs).first().asDict().items():
    print(f"COMPARE {k}: {v:,.6f}" if isinstance(v, float) else f"COMPARE {k}: {v:,}", flush=True)
any_diff = None
for d in diff.values():
    any_diff = d if any_diff is None else (any_diff | d)
bad = j.filter(both & any_diff).select(
    "mint", "c.created_ts", *[F.col(f"{s}.{x}").alias(f"{s}_{x}") for x in ("label", "quote_excluded", "drained_1h",
                                                                          "last_1h", "n_trades_24h") for s in "cr"])
bad.write.mode("overwrite").parquet(f"{ROOT}/compare/ref_diff")
print(f"COMPARE differing tokens: {bad.count():,}", flush=True)
bad.show(10, False)
spark.stop()
