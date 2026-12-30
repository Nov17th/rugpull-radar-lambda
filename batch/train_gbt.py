"""MLlib GBT on the full feature table, one model per checkpoint (batch/gbt.py), and scoring of the final test set
with the saved models.

Train mode (default), per checkpoint t:
  1. read FEATURES_DIR/features_<t>s.parquet, keep open, non-excluded tokens; stop if a token with trades has no
     reserve value;
  2. early stopping on the last train day (20 Aug): trees are fitted on 15-19 Aug and MLlib keeps the number of trees
     with the lowest loss on 20 Aug (validationIndicatorCol), as the graph repo's GBT does;
  3. grid (maxDepth x stepSize x class weight) chosen on validation PR-AUC (22-23 Aug) with the first seed;
  4. per seed: early-stopped fit, then refit on all of 15-20 Aug with that number of trees;
  5. models to OUT/<name>/<t>s_s<seed>, scores of the validation and development test tokens to OUT/<name>/preds_<t>s
     (one parquet file, the graph repo's prediction format: mint, created_ts, label, is_new_creator, open_t, split,
     score_s<seed>...), so the shared evaluate.py scores MLlib and the single-machine GBT alike; run summary to
     OUT/<name>/summary.json.
Score mode (--load NAME): score --score (default: the final test set) with the models of the run NAME, without
retraining; validation rows are copied from that run so the MCC threshold is chosen on them, and a short
summary.json is written next to the scores (batch/fetch_mllib.sh needs it). The final test set needs --unlock-test
and only opens on TEST_UNLOCK.

  spark-submit batch/train_gbt.py --tag pilot
  spark-submit batch/train_gbt.py --tag std --checkpoints 30 60
  spark-submit batch/train_gbt.py --load mllib_gbt_std --tag final --unlock-test      # 22 Dec only
Without spark-submit (python batch/train_gbt.py ...) it runs on a local Spark (SPARK_DRIVER_MEMORY, default 6g);
paths may then be file:///... . Outputs are copied to the host with batch/fetch_mllib.sh.
"""
import argparse
import itertools
import json
import os
import time

from pyspark.sql import DataFrame, SparkSession, functions as F

from batch import gbt
from common import bench
from common.config import CHECKPOINTS, CURATED, FINAL, HDFS_ROOT, SPLITS
from common.lock import range_ts, require_unlock

FEATURES_DIR = os.environ.get("FEATURES_DIR", f"{CURATED}/wm_features")
OUT = os.environ.get("MLLIB_DIR", f"{HDFS_ROOT}/models/mllib")
# weight: class weight of survivors, "balanced" = n_neg / n_pos; chosen on validation like the other settings.
# maxIter is the early-stopping ceiling.
GRID = {"maxDepth": [4, 5], "stepSize": [0.05, 0.1], "weight": ["none", "balanced"]}
MAX_ITER = 400
BASE_COLS = ["mint", "created_ts", "label", "is_new_creator", "open_t", "split"]
DAY_S = 86_400
JOB = "mllib_gbt"


def session(app: str) -> SparkSession:
    b = SparkSession.builder.appName(app)
    if "PYSPARK_GATEWAY_PORT" not in os.environ:   # not started by spark-submit: local Spark in this process
        b = (b.master(os.environ.get("SPARK_MASTER", "local[*]"))
             .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "6g"))
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "16"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def _fs(spark, path: str):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), p


def write_text(spark, path: str, text: str) -> None:
    fs, p = _fs(spark, path)
    out = fs.create(p, True)
    out.write(bytearray(text.encode()))
    out.close()


def read_json(spark, path: str):
    fs, p = _fs(spark, path)
    if not fs.exists(p):
        return None
    return json.loads(spark.read.text(path, wholetext=True).first()[0])


def n_executors(spark) -> int:
    return max(spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1, 1)


def in_range(df: DataFrame, rng) -> DataFrame:
    lo, hi = range_ts(tuple(rng))
    return df.where((F.col("created_ts") >= lo) & (F.col("created_ts") < hi))


def load(spark, features_dir: str, t: int) -> DataFrame:
    df = spark.read.parquet(f"{features_dir}/features_{t}s.parquet")
    if "label" not in df.columns:   # final test tables carry no label: it is joined at evaluation time
        df = df.withColumn("label", F.lit(None).cast("int"))
    return gbt.open_tokens(df)


def with_weights(train: DataFrame) -> tuple[DataFrame, float]:
    """w_none = 1; w_balanced gives survivors n_neg / n_pos (they are 4-7% of open tokens)."""
    c = {r.label: r["count"] for r in train.groupBy("label").count().collect()}
    if len(c) < 2:
        raise ValueError(f"train has one class only: {c}")
    pos_w = c[0] / c[1]
    return (train.withColumn("w_none", F.lit(1.0))
            .withColumn("w_balanced", F.when(F.col("label") == 1, pos_w).otherwise(1.0))), pos_w


def estimator(spark, cols, params: dict, seed: int, early_stop: bool, max_iter: int, val_tol: float):
    p = dict(params)
    weight = p.pop("weight", "none")
    return gbt.estimator(spark, cols, {**p, "maxIter": max_iter}, seed, weight_col=f"w_{weight}",
                         stop_col="is_stop" if early_stop else None, val_tol=val_tol)


def train_checkpoint(spark, t: int, a, name: str, run_id: str) -> dict:
    t_all = time.perf_counter()
    df = load(spark, a.features_dir, t)
    gbt.check_reserve(df, f"features_{t}s")
    cols = gbt.feature_cols(df)
    stop_lo = range_ts(SPLITS["train"])[1] - DAY_S   # last train day
    train = in_range(df, SPLITS["train"]).withColumn("is_stop", F.col("created_ts") >= stop_lo)
    train, pos_w = with_weights(train)
    train = gbt.fit_rows(train).cache()
    val = in_range(df, SPLITS["val"]).withColumn("split", F.lit("val"))
    test = in_range(df, SPLITS["test"]).withColumn("split", F.lit("test"))
    evalset = val.unionByName(test).cache()
    val_only = evalset.where(F.col("split") == "val")
    sizes = {"train": train.count(), "train_stop": train.where("is_stop").count(), "val": val_only.count()}
    sizes["test"] = evalset.count() - sizes["val"]
    print(f"[{t}s] {len(cols)} features, rows {sizes}, survivor weight {pos_w:.1f}", flush=True)

    t0 = time.perf_counter()
    grid = [dict(zip(GRID, v)) for v in itertools.product(*GRID.values())]
    if a.weight != "grid":
        grid = [p for p in grid if p["weight"] == a.weight]
    best, seed0 = None, a.seeds[0]
    for p in grid:
        m = gbt.fit(estimator(spark, cols, p, seed0, True, MAX_ITER, a.val_tol), train)
        ap = gbt.metrics(gbt.score_col(m, val_only, "s"), "s")["pr_auc"]
        print(f"[{t}s]   {p} -> {gbt.n_trees(m)} trees, val PR-AUC {ap:.4f}", flush=True)
        if best is None or ap > best[0]:
            best = (ap, p, m)
    grid_s = time.perf_counter() - t0
    params = best[1]

    runs, scored = [], evalset.select(*BASE_COLS)
    for seed in a.seeds:
        t0 = time.perf_counter()
        es_model = best[2] if seed == seed0 else gbt.fit(estimator(spark, cols, params, seed, True, MAX_ITER,
                                                                   a.val_tol), train)
        k = gbt.n_trees(es_model)
        model = gbt.fit(estimator(spark, cols, params, seed, False, k, a.val_tol), train) if a.refit else es_model
        fit_s = time.perf_counter() - t0
        path = f"{a.out}/{name}/{t}s_s{seed}"
        gbt.save(model, path)
        sc = f"score_s{seed}"
        s = gbt.score_col(model, evalset, sc).cache()
        m_val, m_test = (gbt.metrics(s.where(F.col("split") == k_), sc) for k_ in ("val", "test"))
        scored = scored.join(s.select("mint", sc), "mint").cache()
        scored.count()
        s.unpersist()
        runs.append({"seed": seed, "n_trees": k, "fit_s": round(fit_s, 1), "val": m_val, "test": m_test,
                     "path": path})
        print(f"[{t}s] seed {seed}: {k} trees, val PR-AUC {m_val['pr_auc']:.4f}, test PR-AUC "
              f"{m_test['pr_auc']:.4f} ({fit_s:.0f} s)", flush=True)

    preds = f"{a.out}/{name}/preds_{t}s"
    scored.coalesce(1).write.mode("overwrite").parquet(preds)
    seconds = time.perf_counter() - t_all
    bench.record(JOB, run_id, f"{t}s", seconds=round(seconds, 1), grid_seconds=round(grid_s, 1),
                 rows=sizes["train"], executors=n_executors(spark), cores=spark.sparkContext.defaultParallelism,
                 checkpoint_s=t, tag=a.tag)
    train.unpersist()
    evalset.unpersist()
    return {"checkpoint_s": t, "features": cols, "sizes": sizes, "survivor_weight": pos_w, "params": params,
            "grid_val_pr_auc": best[0], "runs": runs, "seconds": round(seconds, 1), "preds": preds}


def score_saved(spark, t: int, a, name: str) -> int:
    require_unlock(tuple(a.score), a.unlock_test, f"scoring {a.score[0]} - {a.score[1]}")
    meta = read_json(spark, f"{a.out}/{a.load}/summary.json")
    if meta is None:
        raise SystemExit(f"no run {a.load} in {a.out}")
    res = next(r for r in meta["results"] if r["checkpoint_s"] == t)
    df = in_range(load(spark, a.features_dir, t), a.score)
    gbt.check_reserve(df, f"features_{t}s (scored range)")
    base = df.withColumn("split", F.lit(a.split_name)).cache()
    scored = base.select(*BASE_COLS)
    for r in res["runs"]:
        sc = f"score_s{r['seed']}"
        scored = scored.join(gbt.score_col(gbt.load(spark, r["path"]), base, sc).select("mint", sc), "mint")
    val = spark.read.parquet(res["preds"]).where(F.col("split") == "val")
    out = val.unionByName(scored.select(*val.columns)).coalesce(1)
    out.write.mode("overwrite").parquet(f"{a.out}/{name}/preds_{t}s")
    n = base.count()
    base.unpersist()
    return n


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--tag", default="dev")
    ap.add_argument("--name", default="mllib_gbt")
    ap.add_argument("--checkpoints", type=int, nargs="+", default=CHECKPOINTS)
    ap.add_argument("--seeds", type=int, nargs="+", default=[0, 1, 2])
    ap.add_argument("--weight", choices=["grid", "balanced", "none"], default="grid",
                    help="class weight of survivors: chosen on validation (grid) or fixed")
    ap.add_argument("--val-tol", type=float, default=0.0,
                    help="MLlib validationTol: stop when the validation loss improves by less than tol x loss")
    ap.add_argument("--no-refit", dest="refit", action="store_false",
                    help="keep the early-stopped model (trained without the last train day)")
    ap.add_argument("--features-dir", default=FEATURES_DIR)
    ap.add_argument("--out", default=OUT)
    ap.add_argument("--load", metavar="NAME_TAG", help="score mode: models of the run NAME_TAG")
    ap.add_argument("--score", nargs=2, metavar=("START", "END"), default=list(FINAL["test"]))
    ap.add_argument("--split-name", default="final")
    ap.add_argument("--unlock-test", action="store_true", help="allow the final test set (from TEST_UNLOCK only)")
    a = ap.parse_args()
    name = f"{a.name}_{a.tag}"
    spark = session(f"{JOB}_{name}")
    # MLlib cuts the lineage of the boosting RDDs every 10 trees, but only when a checkpoint folder is set. Without it a
    # run of a few hundred trees can stop with a StackOverflowError (seen on Linux before tree 280).
    spark.sparkContext.setCheckpointDir(f"{a.out}/_checkpoints")
    run_id = bench.new_run_id(JOB)

    if a.load:
        results = []
        for t in a.checkpoints:
            n = score_saved(spark, t, a, name)
            preds = f"{a.out}/{name}/preds_{t}s"
            results.append({"checkpoint_s": t, "scored": n, "preds": preds})
            print(f"[{t}s] scored {n:,} tokens with {a.load} -> {preds}", flush=True)
        write_text(spark, f"{a.out}/{name}/summary.json",
                   json.dumps({"run_id": run_id, "loaded_from": a.load, "features_dir": a.features_dir,
                               "score": a.score, "split_name": a.split_name, "results": results}, indent=2))
        spark.stop()
        return

    for k, rng in SPLITS.items():
        require_unlock(rng, a.unlock_test, f"the {k} split")
    summary = f"{a.out}/{name}/summary.json"
    # Rewritten after each checkpoint, so a crash keeps the finished ones; checkpoints of an earlier run with the
    # same name that are not re-run now are kept (resume with --checkpoints 60 300).
    old = read_json(spark, summary)
    results = [r for r in (old or {}).get("results", []) if r["checkpoint_s"] not in a.checkpoints]
    for t in a.checkpoints:
        results.append(train_checkpoint(spark, t, a, name, run_id))
        results.sort(key=lambda r: r["checkpoint_s"])
        write_text(spark, summary, json.dumps({"run_id": run_id, "features_dir": a.features_dir, "splits": SPLITS,
                                               "grid": GRID, "fixed": gbt.FIXED, "max_iter": MAX_ITER,
                                               "weight": a.weight, "val_tol": a.val_tol, "refit": a.refit,
                                               "results": results}, indent=2))
    print(f"\n{name}: mean over seeds {a.seeds} (Spark areaUnderPR; report tables come from evaluate.py)")
    print(f"{'t':>5} | {'params':<52} | trees | val PR-AUC | test PR-AUC | seconds")
    for r in results:
        mean = lambda s: sum(x[s]["pr_auc"] for x in r["runs"]) / len(r["runs"])
        print(f"{r['checkpoint_s']:>4}s | {str(r['params']):<52} | {r['runs'][0]['n_trees']:>5} | "
              f"{mean('val'):>10.4f} | {mean('test'):>11.4f} | {r['seconds']:>7}")
    print(f"-> {summary}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
