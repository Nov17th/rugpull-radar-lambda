"""Batch features: curated/tokens + clean/trades -> curated/token_history and curated/features.

- curated/token_history/asof=<cover_end>: one row per token (batch/features.py token_history). Each run writes a new
  folder, so a reader is never on files that are being replaced; read_history opens the newest finished one.
- curated/features/features_<t>s.parquet: the full feature table of each checkpoint, the input of batch/train_gbt.py
  (FEATURES_DIR=<HDFS_ROOT>/curated/features).

spark-submit batch/build_features.py [--history-only] [--checkpoints 0 30 60 300]
"""
import argparse
import os
import time

from pyspark.sql import DataFrame, SparkSession, functions as F

from batch import features
from common import config as cfg

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")


def finished_histories(spark: SparkSession, root: str = ROOT) -> list[tuple[int, str]]:
    """(asof, path) of every finished token history, oldest first (a finished write has a _SUCCESS file)."""
    pattern = spark._jvm.org.apache.hadoop.fs.Path(f"{root}/curated/token_history/asof=*/_SUCCESS")
    found = pattern.getFileSystem(spark._jsc.hadoopConfiguration()).globStatus(pattern)
    paths = [str(s.getPath().getParent()) for s in (found or [])]
    return sorted((int(p.rsplit("=", 1)[1]), p) for p in paths)


def read_history(spark: SparkSession, root: str = ROOT, until: int | None = None) -> DataFrame:
    """The newest finished token history, or the newest one with asof <= until.

    In a replay pass the event time as `until`: a table built from all the days would know the future."""
    paths = [p for asof, p in finished_histories(spark, root) if until is None or asof <= until]
    if not paths:
        raise FileNotFoundError(f"no finished token history under {root}/curated/token_history (until {until})")
    return spark.read.parquet(paths[-1])


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--history-only", action="store_true")
    ap.add_argument("--checkpoints", type=int, nargs="+", default=cfg.CHECKPOINTS)
    a = ap.parse_args()
    spark = SparkSession.builder.appName("build-features").getOrCreate()
    t0 = time.time()
    cur = spark.read.parquet(f"{ROOT}/curated/tokens")
    tr = spark.read.parquet(f"{ROOT}/clean/trades").drop("dt")
    cover_end = tr.agg(F.max("ts")).first()[0]
    path = f"{ROOT}/curated/token_history/asof={cover_end}"
    features.token_history(cur, cover_end).write.mode("overwrite").parquet(path)
    hist = spark.read.parquet(path)
    print(f"HISTORY {hist.count():,} tokens as of {cover_end} -> {path} in {time.time() - t0:.0f}s", flush=True)
    if not a.history_only:
        x = features.feature_table(cur, tr, hist, a.checkpoints).persist()
        for t in a.checkpoints:
            out = f"{ROOT}/curated/features/features_{t}s.parquet"
            x.filter(F.col("checkpoint") == t).drop("checkpoint").write.mode("overwrite").parquet(out)
            print(f"FEATURES t={t}s {spark.read.parquet(out).count():,} rows -> {out}", flush=True)
    print(f"DONE in {time.time() - t0:.0f}s", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
