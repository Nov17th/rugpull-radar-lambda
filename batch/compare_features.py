"""Compare the Spark features with the graph repo's feature tables, token by token.

--tokens-ref: rebuild only the history and content features, from the graph repo's own tokens.parquet. Needs no
trades, so it runs on one machine. Without it, curated/features (batch/build_features.py) is compared in full.
Tokens created before 15 Aug are left out: their 5 days of history start before the first day loaded.
The job ends with an error when a value differs.

  spark-submit batch/compare_features.py --ref <folder with features_<t>s.parquet> [--tokens-ref <tokens.parquet>]
"""
import argparse
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

from batch import features
from common import config as cfg

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
FIRST = int(datetime.fromisoformat(cfg.SPLITS["train"][0]).replace(tzinfo=timezone.utc).timestamp())
KEYS = ["mint", "checkpoint"]


def from_reference(spark, path):
    """History and content features from the graph repo's tokens, whose facts and exclusion are used as they are."""
    tok = (spark.read.parquet(path).withColumnRenamed("token_name", "name")
           .withColumnRenamed("is_mayhem_mode", "mayhem"))
    facts = tok.select("mint", (~F.col("exclude") & ~F.col("grad_5s")).alias("counted"), "graduated_ts", "drain_ts",
                       "outcome_ts", "label")
    hist = features.token_keys(tok).join(facts, "mint")
    return (tok.select("mint", "created_ts").join(features.history_features(hist), "mint")
            .join(features.content_features(tok), "mint").withColumn("checkpoint", F.lit(0)))


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--ref", required=True)
    ap.add_argument("--tokens-ref")
    ap.add_argument("--checkpoints", type=int, nargs="+", default=cfg.CHECKPOINTS)
    a = ap.parse_args()
    spark = SparkSession.builder.appName("compare-features").getOrCreate()
    checkpoints = [0] if a.tokens_ref else a.checkpoints
    read = lambda folder, t: (spark.read.parquet(f"{folder}/features_{t}s.parquet")
                              .filter(F.col("created_ts") >= FIRST).withColumn("checkpoint", F.lit(t)))
    failed = False
    for t in checkpoints:
        ref = read(a.ref, t)
        cur = (from_reference(spark, a.tokens_ref).filter(F.col("created_ts") >= FIRST) if a.tokens_ref
               else read(f"{ROOT}/curated/features", t))
        cols = [c for c in cur.columns if c not in KEYS + ["creator"]]
        missing = [c for c in cols if c not in ref.columns]
        if missing:
            sys.exit(f"columns not in the reference: {missing}")
        j = cur.alias("c").join(ref.alias("r"), KEYS, "full_outer")
        both = F.col("c.created_ts").isNotNull() & F.col("r.created_ts").isNotNull()
        def differs(c):
            x, y = (F.col(f"{s}.{c}").cast("double") for s in "cr")
            return both & ~(x.eqNullSafe(y) | F.coalesce(F.abs(x - y) <= 1e-9, F.lit(False)))
        n = j.agg(F.count(F.when(both, 1)).alias("tokens"), F.count(F.when(~both, 1)).alias("only_one_side"),
                  *[F.count(F.when(differs(c), 1)).alias(c) for c in cols]).first().asDict()
        bad = {c: k for c, k in n.items() if c != "tokens" and k}
        print(f"COMPARE t={t}s: {n['tokens']:,} tokens, {len(cols)} columns, differences: {bad or 'none'}", flush=True)
        for c in [c for c in bad if c in cols][:5]:
            (j.filter(differs(c)).select("mint", "r.created_ts", F.col(f"c.{c}").alias(f"spark_{c}"),
                                         F.col(f"r.{c}").alias(f"ref_{c}")).orderBy("mint").show(5, False))
        failed |= bool(bad) or not n["tokens"]
    spark.stop()
    sys.exit(int(failed))


if __name__ == "__main__":
    main()
