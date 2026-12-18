"""GBT scoring model, shared by the batch layer (training, batch scores) and the speed layer (live scores).

Spark ML is driven through the JVM (py4j) instead of pyspark.ml: pyspark.ml needs numpy, which the
apache/spark:4.3.0-python3 image does not ship. The model is a Spark ML PipelineModel (VectorAssembler + GBT)
saved on HDFS, one per checkpoint; score = probability of class 1, for open tokens only (open_t = 1).
Features are the speed-layer features of batch/core.py checkpoint_features.
"""
from pyspark.sql import DataFrame, SparkSession, functions as F

FEATURES = ["n_trades", "n_wallets", "buy_sol", "sell_sol", "real_sol_now", "real_sol_max"]
GBT_PARAMS = dict(max_iter=60, max_depth=4, step_size=0.1, seed=1)
# Training rows are hash-partitioned by mint into a fixed number of partitions and sorted by mint before fitting:
# GBT samples split candidates per partition (above 10,000 rows), so the model then does not depend on the number
# of executors or on how the input files were split.
TRAIN_PARTITIONS = 8


def _wrap(jdf, spark: SparkSession) -> DataFrame:
    try:
        from pyspark.sql.classic.dataframe import DataFrame as Classic
        return Classic(jdf, spark)
    except ImportError:
        return DataFrame(jdf, spark)


def _arr(spark, cls, items):
    a = spark.sparkContext._gateway.new_array(cls, len(items))
    for i, x in enumerate(items):
        a[i] = x
    return a


def train(df: DataFrame, path: str, max_iter=GBT_PARAMS["max_iter"], max_depth=GBT_PARAMS["max_depth"],
          step_size=GBT_PARAMS["step_size"], seed=GBT_PARAMS["seed"]):
    """Fit VectorAssembler(FEATURES) + GBTClassifier on df (mint, FEATURES and label) and save it to path."""
    if "mint" not in df.columns:
        raise ValueError("training rows need mint (fixed partitioning)")
    spark = df.sparkSession
    jvm = spark._jvm
    ml = jvm.org.apache.spark.ml
    va = ml.feature.VectorAssembler().setInputCols(_arr(spark, jvm.java.lang.String, FEATURES)) \
        .setOutputCol("features")
    gbt = ml.classification.GBTClassifier().setLabelCol("label_d").setFeaturesCol("features") \
        .setMaxIter(max_iter).setMaxDepth(max_depth).setStepSize(step_size).setSeed(seed)
    data = (df.repartition(TRAIN_PARTITIONS, "mint").sortWithinPartitions("mint")
            .select(*[F.col(c).cast("double") for c in FEATURES], F.col("label").cast("double").alias("label_d")))
    pm = ml.Pipeline().setStages(_arr(spark, ml.PipelineStage, [va, gbt])).fit(data._jdf)
    pm.write().overwrite().save(path)
    return pm


def load(spark: SparkSession, path: str):
    return spark._jvm.org.apache.spark.ml.PipelineModel.load(path)


def score(models: dict, df: DataFrame) -> DataFrame:
    """Add `score` to checkpoint features: models[checkpoint] applied to open rows, null for closed rows or a
    checkpoint without a model."""
    spark = df.sparkSession
    cols = df.columns
    out = df.filter((F.col("open_t") != 1) | ~F.col("checkpoint").isin(list(models))) \
        .withColumn("score", F.lit(None).cast("double"))
    for t, m in models.items():
        part = df.filter((F.col("checkpoint") == t) & (F.col("open_t") == 1)) \
            .withColumns({c: F.col(c).cast("double") for c in FEATURES})
        jdf = m.transform(part._jdf)
        jdf = jdf.withColumn("p", spark._jvm.org.apache.spark.ml.functions.vector_to_array(
            jdf.col("probability"), "float64"))
        scored = _wrap(jdf, spark).select(*cols, F.col("p")[1].alias("score"))
        scored = scored.select(*[F.col(c).cast(df.schema[c].dataType) for c in cols], "score")
        out = out.unionByName(scored)
    return out


def average_precision(pairs: list[tuple[float, int]]) -> float:
    """PR-AUC as average precision over (score, label) pairs (pure Python, no numpy)."""
    pairs = sorted(pairs, key=lambda x: -x[0])
    pos = sum(y for _, y in pairs)
    tp, ap = 0, 0.0
    for i, (_, y) in enumerate(pairs, 1):
        if y:
            tp += 1
            ap += tp / i
    return ap / pos if pos else float("nan")
