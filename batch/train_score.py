"""Batch model: train one GBT per checkpoint (30 s, 60 s) and write batch scores for every pilot token.

Features: batch/core.py checkpoint_features on the stored trades and graduations (the speed layer computes the
same features from Kafka). Label and exclusion: curated/tokens. Split by creation day as the graph repo:
train 15-20 Aug, validation 22-23 Aug; only tokens open at t (open_t = 1) and not excluded. Nothing after
1 Sep is read (the pilot input ends there).

Outputs: models/gbt_<t> (Spark ML PipelineModel), curated/scores (mint, checkpoint, features, open_t, score)
and the validation PR-AUC.

spark-submit batch/train_score.py
"""
import json
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

from batch import core, model
from common.config import SPLITS

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
CPS = (30, 60)
ep = lambda d: int(datetime.fromisoformat(d).replace(tzinfo=timezone.utc).timestamp())
TRAIN, VAL = (tuple(ep(d) for d in SPLITS[k]) for k in ("train", "val"))   # common/config.py
spark = SparkSession.builder.appName("pilot-train-score").getOrCreate()
t0 = time.time()

tok = spark.read.parquet(f"{ROOT}/clean/creates")
grad = spark.read.parquet(f"{ROOT}/clean/graduates")
tr = spark.read.parquet(f"{ROOT}/clean/trades").filter(F.col("offset_s") <= max(CPS)).drop("dt")
feats = core.checkpoint_features(core.batch_events(tok, grad, tr), CPS).drop("last_sent_ms")
feats.write.mode("overwrite").parquet(f"{ROOT}/curated/features")
feats = spark.read.parquet(f"{ROOT}/curated/features")
lab = spark.read.parquet(f"{ROOT}/curated/tokens").select("mint", "label", "exclude")
d = feats.join(lab, "mint").filter((F.col("open_t") == 1) & ~F.col("exclude"))
in_ = lambda r: (F.col("created_ts") >= r[0]) & (F.col("created_ts") < r[1])

models, report = {}, {}
for t in CPS:
    train = d.filter((F.col("checkpoint") == t) & in_(TRAIN))
    path = f"{ROOT}/models/gbt_{t}"
    model.train(train, path)
    models[t] = model.load(spark, path)
    val = model.score({t: models[t]}, d.filter((F.col("checkpoint") == t) & in_(VAL))).select("score", "label")
    pairs = [(r.score, r.label) for r in val.collect()]
    report[t] = {"train_rows": train.count(), "val_rows": len(pairs),
                 "val_base_rate": sum(y for _, y in pairs) / len(pairs),
                 "val_pr_auc": model.average_precision(pairs)}
    print(f"MODEL t={t}s {report[t]}", flush=True)

model.score(models, feats).write.mode("overwrite").parquet(f"{ROOT}/curated/scores")
n = spark.read.parquet(f"{ROOT}/curated/scores").groupBy("checkpoint").agg(
    F.count("*").alias("rows"), F.count("score").alias("scored")).orderBy("checkpoint").collect()
spark.createDataFrame([(json.dumps(report),)], "report string").write.mode("overwrite").text(f"{ROOT}/models/report")
print(f"SCORES {[r.asDict() for r in n]} in {time.time() - t0:.0f}s", flush=True)
spark.stop()
