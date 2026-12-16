"""Check the speed layer against the batch layer for the replayed tokens (3h).

Batch side: curated/scores (batch/train_score.py: checkpoint features of the stored trades and graduations,
scored by the saved GBT). Speed side: speed/scores on HDFS (same rows as the Elasticsearch indexes).
A row matches when counts and open_t are equal, SOL amounts agree within 1e-9 and scores within 1e-6.

Rows whose checkpoint falls after the replay end (created_ts + t > --end) miss the trades sent after the window
and are counted apart as cut_at_end, not compared. --since (UTC time the stream run started) keeps only speed rows
written by that run; without it earlier runs' rows (other models) can be picked.

spark-submit speed/compare_batch.py --start 2026-08-20T12:00 --end 2026-08-20T14:00 [--since 2026-12-16T20:21]
"""
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
arg = lambda k: sys.argv[sys.argv.index(k) + 1]
ep = lambda d: int(datetime.fromisoformat(d).replace(tzinfo=timezone.utc).timestamp())
lo, hi = ep(arg("--start")), ep(arg("--end"))
spark = SparkSession.builder.appName("pilot-compare-speed").getOrCreate()
win = (F.col("created_ts") >= lo) & (F.col("created_ts") < hi)
batch = spark.read.parquet(f"{ROOT}/curated/scores").filter(win)
speed = spark.read.parquet(f"{ROOT}/speed/scores").filter(win)
if "--since" in sys.argv:
    speed = speed.filter(F.col("processed_ms") >= ep(arg("--since")) * 1000)
speed = speed.dropDuplicates(["mint", "checkpoint"])
j = batch.alias("b").join(speed.alias("s"), ["mint", "checkpoint"], "full_outer")
close = lambda c, tol=1e-9: F.abs(F.col(f"b.{c}") - F.col(f"s.{c}")) <= tol
same = ((F.col("b.n_trades") == F.col("s.n_trades")) & (F.col("b.n_wallets") == F.col("s.n_wallets"))
        & close("buy_sol") & close("sell_sol") & close("real_sol_now") & close("real_sol_max")
        & (F.col("b.open_t") == F.col("s.open_t"))
        & F.coalesce(close("score", 1e-6), F.col("b.score").isNull() & F.col("s.score").isNull()))
cut = F.coalesce("b.created_ts", "s.created_ts") + F.col("checkpoint") > hi
both = F.col("b.n_trades").isNotNull() & F.col("s.n_trades").isNotNull() & ~cut
res = (j.groupBy("checkpoint").agg(
    F.count(F.when(F.col("b.n_trades").isNotNull(), 1)).alias("batch_rows"),
    F.count(F.when(F.col("s.n_trades").isNotNull(), 1)).alias("speed_rows"),
    F.count(F.when(both & same, 1)).alias("match"), F.count(F.when(both & ~same, 1)).alias("differ"),
    F.count(F.when(cut, 1)).alias("cut_at_end"),
    F.count(F.when(F.col("s.n_trades").isNull() & ~cut, 1)).alias("batch_only"),
    F.count(F.when(F.col("b.n_trades").isNull() & ~cut, 1)).alias("speed_only"),
    F.count(F.when(both & (F.col("b.open_t") == 0), 1)).alias("closed"),
    F.count(F.when(both & F.col("s.score").isNotNull(), 1)).alias("scored"),
    F.max(F.when(both, F.abs(F.col("b.score") - F.col("s.score")))).alias("max_score_diff"))
    .orderBy("checkpoint").collect())
print(f"SPEED-vs-BATCH tokens created {arg('--start')} .. {arg('--end')}", flush=True)
for r in res:
    print(f"SPEED-vs-BATCH {r.asDict()}", flush=True)
j.filter(both & ~same).select("mint", "checkpoint", "b.n_trades", "s.n_trades", "b.open_t", "s.open_t",
                              "b.score", "s.score").show(5, False)
spark.stop()
