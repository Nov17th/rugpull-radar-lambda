"""GBT on the full checkpoint feature table (features_<t>s, the same table as the graph repo's GBT), one model per
checkpoint. batch/model.py is the smaller model on the six speed-layer features; this one is the main MLlib model.

The saved object is a Spark ML PipelineModel: SQLTransformer (real_sol_frac, missing values) -> VectorAssembler ->
GBTClassifier, so training and any later scoring prepare features the same way. Spark ML is driven through the JVM
(py4j), as in batch/model.py, because the apache/spark image has no numpy.

Rules shared with the graph repo's GBT (rugpull-radar-graph src/models/gbt.py):
- only tokens open at t and not excluded are used (open_t = 1, exclude = false); tokens not priced in SOL and tokens
  hit by a data gap carry exclude = true in the feature table;
- drained_now is dropped; real_sol_frac = real_sol_now / real_sol_max is added (missing when real_sol_max = 0);
- the history columns come in two versions; the *_ambgood ones are dropped, as in the graph repo's default
  (--amb drop), so a model never sees both;
- a token with trades but no reserve value stops the batch job (the speed layer leaves it unscored instead).
MLlib trees do not accept NaN, unlike sklearn's HistGradientBoosting, so a missing value becomes -1. No feature is
negative, so -1 stays apart from every real value.
"""
from pyspark.sql import DataFrame, SparkSession, functions as F

from batch.model import _arr, _wrap

ID_COLS = ["mint", "creator", "created_ts", "label", "exclude", "is_new_creator", "outcome_ts", "open_t"]
DROP_FEATURES = ["drained_now"]
AMB_SUFFIX = "_ambgood"   # second version of the history columns (graph repo --amb good), not used
NON_FEATURES = set(ID_COLS) | set(DROP_FEATURES) | {"split", "label_d", "is_stop"}
MISSING = -1.0
DERIVED = {"real_sol_frac": "real_sol_now / CASE WHEN real_sol_max > 0 THEN real_sol_max END"}
FIXED = {"maxBins": 128, "minInstancesPerNode": 20, "subsamplingRate": 1.0, "featureSubsetStrategy": "all",
         "lossType": "logistic"}
# Rows are hash-partitioned by mint into a fixed number of partitions and sorted before fitting (as in
# batch/model.py): MLlib samples split candidates per partition, so the model does not depend on the number of
# workers or on how the input files were split. The seed only changes that sample.
TRAIN_PARTITIONS = 8


def open_tokens(df: DataFrame) -> DataFrame:
    if "open_t" not in df.columns:
        raise ValueError("the feature table has no open_t column")
    return df.where(~F.col("exclude").cast("boolean") & (F.col("open_t") == 1))


def check_reserve(df: DataFrame, what: str) -> None:
    """Batch rule: a token with trades but no reserve value stops the job with an error."""
    if not {"n_trades", "real_sol_now", "real_sol_max"} <= set(df.columns):
        return
    bad = df.where((F.col("n_trades") > 0) & (F.col("real_sol_now").isNull() | F.col("real_sol_max").isNull()))
    n = bad.count()
    if n:
        ex = [r.mint for r in bad.select("mint").limit(5).collect()]
        raise ValueError(f"{what}: {n} tokens have trades but no reserve value (e.g. {ex})")


def feature_cols(df: DataFrame) -> list[str]:
    cols = [c for c in df.columns
            if c not in NON_FEATURES and not c.startswith("score") and not c.endswith(AMB_SUFFIX)]
    for name in DERIVED:
        if name not in cols and {"real_sol_now", "real_sol_max"} <= set(df.columns):
            cols.append(name)
    return cols


def prep_sql(cols: list[str]) -> str:
    exprs = [f"coalesce(nanvl(CAST({DERIVED.get(c, f'`{c}`')} AS DOUBLE), {MISSING}D), {MISSING}D) AS `f_{c}`"
             for c in cols]
    return f"SELECT *, {', '.join(exprs)} FROM __THIS__"


def estimator(spark: SparkSession, cols: list[str], params: dict, seed: int, weight_col: str | None = None,
              stop_col: str | None = None, val_tol: float = 0.0):
    """Unfitted Pipeline. params: maxIter, maxDepth, stepSize and optionally any FIXED key."""
    jvm = spark._jvm
    ml = jvm.org.apache.spark.ml
    p = {**FIXED, **params}
    prep = ml.feature.SQLTransformer().setStatement(prep_sql(cols))
    va = ml.feature.VectorAssembler().setInputCols(_arr(spark, jvm.java.lang.String, [f"f_{c}" for c in cols])) \
        .setOutputCol("features").setHandleInvalid("error")
    g = (ml.classification.GBTClassifier().setLabelCol("label_d").setFeaturesCol("features")
         .setMaxIter(int(p["maxIter"])).setMaxDepth(int(p["maxDepth"])).setStepSize(float(p["stepSize"]))
         .setMaxBins(int(p["maxBins"])).setMinInstancesPerNode(int(p["minInstancesPerNode"]))
         .setSubsamplingRate(float(p["subsamplingRate"])).setFeatureSubsetStrategy(p["featureSubsetStrategy"])
         .setLossType(p["lossType"]).setSeed(int(seed)))
    # validationTol has no setter in the Scala API (its default is 0.01); set it through a ParamMap copy
    g = g.copy(ml.param.ParamMap().put(g.validationTol(), float(val_tol)))
    if weight_col:
        g = g.setWeightCol(weight_col)
    if stop_col:
        g = g.setValidationIndicatorCol(stop_col)
    return ml.Pipeline().setStages(_arr(spark, ml.PipelineStage, [prep, va, g]))


def fit_rows(df: DataFrame) -> DataFrame:
    """Training rows in a fixed layout (see TRAIN_PARTITIONS), with the label as double."""
    return (df.withColumn("label_d", F.col("label").cast("double"))
            .repartition(TRAIN_PARTITIONS, "mint").sortWithinPartitions("mint"))


def fit(est, rows: DataFrame):
    return est.fit(rows._jdf)


def n_trees(pm) -> int:
    return int(pm.stages()[2].getNumTrees())


def save(pm, path: str) -> None:
    pm.write().overwrite().save(path)


def load(spark: SparkSession, path: str):
    return spark._jvm.org.apache.spark.ml.PipelineModel.load(path)


def score_col(pm, df: DataFrame, name: str = "score") -> DataFrame:
    """df plus one column: the survival probability (higher = more likely to survive)."""
    spark = df.sparkSession
    jdf = pm.transform(df._jdf)
    jdf = jdf.withColumn("_p", spark._jvm.org.apache.spark.ml.functions.vector_to_array(
        jdf.col("probability"), "float64"))
    return _wrap(jdf, spark).select(*df.columns, F.col("_p")[1].alias(name))


def score_mean(models: list, df: DataFrame, name: str = "score") -> DataFrame:
    """Mean score of the seed models (the evaluation averages score_s* the same way)."""
    out, names = df, []
    for i, m in enumerate(models):
        out = score_col(m, out, f"_s{i}")
        names.append(f"_s{i}")
    return out.withColumn(name, sum(F.col(n) for n in names) / len(names)).drop(*names)


def metrics(df: DataFrame, col: str, label: str = "label") -> dict:
    """Spark's areaUnderPR (trapezoids) and areaUnderROC; the reported tables come from the shared evaluate.py."""
    spark = df.sparkSession
    d = df.select(F.col(col).cast("double").alias("s"), F.col(label).cast("double").alias("y"))._jdf
    ev = spark._jvm.org.apache.spark.ml.evaluation.BinaryClassificationEvaluator() \
        .setRawPredictionCol("s").setLabelCol("y")
    return {"pr_auc": ev.setMetricName("areaUnderPR").evaluate(d),
            "roc_auc": ev.setMetricName("areaUnderROC").evaluate(d)}
