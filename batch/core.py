"""Shared DataFrame logic of the batch and speed layers (pure functions, testable with a local Spark).

Batch jobs (batch/clean.py, batch/curated.py) and the speed layer (speed/stream_pilot.py) call these
functions, so both layers use one definition of trade order, cleaning, labels and checkpoint features.
"""
from pyspark.sql import Column, DataFrame, functions as F

from common import config as cfg

# Label, gap and history constants are read from common/config.py when a function runs (cfg.NAME), so a
# changed value there changes every job and test without copies here.

TRADE_KEYS = ["mint", "wallet", "slot", "tx_index", "is_buy", "sol"]
BIG_TXI = 2147483647


def sol_sum(cond: Column) -> Column:
    """Sum of sol over the rows where cond holds, added in lamports (docs/CONVENTIONS.md, Sums), so the total does not
    depend on the order of additions or on the number of workers. 0 when no row matches."""
    return F.sum(F.when(cond, F.round(F.col("sol") * 1e9).cast("long")).otherwise(F.lit(0).cast("long"))) / 1e9


def trade_order() -> Column:
    """Order of trades within a token, as the graph repo's trade_ord: (slot, tx_index with NULL last, source file,
    row in the source file). Several trades can share (slot, tx_index); the source position breaks the tie."""
    return F.struct("slot", F.coalesce("tx_index", F.lit(BIG_TXI)).alias("txi"), "src_file", "src_row")


def with_source(df: DataFrame) -> DataFrame:
    """Add src_file and src_row, the trade's position in the original HF file (graph repo trade_ord).

    src_file = the file name without .parquet (built trade files keep their HF source file's name).
    src_row = hf_row, the row in the HF source file, when the files carry it; otherwise the row in the file read
    (0-based, as DuckDB file_row_number). Files that already carry src_file/src_row (the September tail written
    by batch/prepare_pilot_input.py) keep them."""
    name = F.regexp_replace(F.col("_metadata.file_name"), r"\.parquet$", "")
    row = F.col("_metadata.row_index")
    if "hf_row" in df.columns:
        row = F.coalesce("hf_row", row)
    if "src_file" in df.columns:
        name, row = F.coalesce("src_file", name), F.coalesce("src_row", row)
    return df.withColumns({"src_file": name, "src_row": row.cast("long")})


RAW_TRADE_DDL = ("mint string, wallet string, ts long, slot long, tx_index long, offset_s long, is_buy boolean, "
                 "sol double, real_sol double, hf_row long, src_file string, src_row long")


def read_trades(spark, path: str) -> DataFrame:
    """Read raw trade files with one explicit schema and add src_file/src_row (with_source).

    The source files store tx_index as int32 or int64 (38 / 11 of the pilot files), which mergeSchema refuses to
    merge; an explicit long schema reads both. src_file/src_row are null except in the tail file."""
    return with_source(spark.read.schema(RAW_TRADE_DDL).parquet(path))


def clean_trades(raw: DataFrame) -> DataFrame:
    """A null is_buy is a sell. Duplicates of (mint, wallet, slot, tx_index, is_buy, sol) keep ts, offset_s and
    real_sol of the first copy by (src_file, src_row), as the graph repo's trades_src."""
    first = F.min(F.struct("src_file", "src_row", "ts", "offset_s", "real_sol")).alias("k")
    return (raw.withColumn("is_buy", F.coalesce("is_buy", F.lit(False)))
               .groupBy(*TRADE_KEYS).agg(first)
               .select(*TRADE_KEYS, "k.ts", "k.offset_s", "k.real_sol", "k.src_file", "k.src_row"))


def gap_minutes(tok: DataFrame, gaps: DataFrame) -> DataFrame:
    """Minutes of trade gaps (>= 5 min) overlapping hour 1 (gap1h_min) and hours 1-24 (gaplate_min) per token."""
    g = F.broadcast(gaps.filter((F.col("kind") == "trade") & (F.col("dur_s") >= cfg.GAP_TRADE_MIN_S))
                    .select(F.col("gap_start").cast("long").alias("gs"), F.col("gap_end").cast("long").alias("ge")))
    out = tok.select("mint", "created_ts")
    for name, lo, hi in (("gap1h_min", 0, cfg.DRAIN_WINDOW_S), ("gaplate_min", cfg.DRAIN_WINDOW_S, cfg.LABEL_HORIZON_S)):
        a, b = F.col("created_ts") + lo, F.col("created_ts") + hi
        o = (tok.select("mint", "created_ts").join(g, (F.col("gs") < b) & (F.col("ge") > a))
             .groupBy("mint").agg((F.sum(F.greatest(F.lit(0), F.least("ge", b) - F.greatest("gs", a))) / 60.0)
                                  .alias(name)))
        out = out.join(o, "mint", "left")
    return out.drop("created_ts").na.fill(0.0, ["gap1h_min", "gaplate_min"])


def label_tokens(tok: DataFrame, grad: DataFrame, tr: DataFrame, gaps: DataFrame | None = None,
                 cover_end: int | None = None) -> DataFrame:
    """One row per token of `tok` (mint, creator, created_ts, c_vsol) with the label inputs, label and exclusion.

    exclude = exclude_base OR quote_excluded (c_vsol != SOL_VIRTUAL_RESERVE_0) OR trade gap rules. Raises
    ValueError when c_vsol is missing or null for any token."""
    if cover_end is None:
        cover_end = tr.agg(F.max("ts")).first()[0]
    grad = grad.groupBy("mint").agg(F.min("graduated_ts").alias("graduated_ts"))
    t = tr.join(tok.select("mint", "creator"), "mint")
    in1h = F.col("offset_s").between(0, cfg.DRAIN_WINDOW_S)
    late_other = (F.col("offset_s") > cfg.DRAIN_WINDOW_S) & (F.col("wallet") != F.col("creator"))
    agg = t.groupBy("mint").agg(
        F.count("*").alias("n_trades_24h"),
        F.countDistinct("wallet").alias("n_wallets_24h"),
        F.count(F.when(late_other, 1)).alias("n_late_trades"),
        F.countDistinct(F.when(late_other, F.col("wallet"))).alias("n_late_wallets"),
        F.max("real_sol").alias("max_real_sol_24h"),
        F.count(F.when(in1h, 1)).alias("n_trades_1h"),
        F.max(F.when(in1h, F.col("real_sol"))).alias("peak_1h"),
        F.max(F.when(in1h, F.struct(trade_order().alias("o"), F.col("real_sol").alias("v")))).alias("last1h"),
        sol_sum(F.col("is_buy")).alias("buy_sol_24h"),
        sol_sum(~F.col("is_buy")).alias("sell_sol_24h"),
    ).withColumn("last_1h", F.col("last1h.v")).drop("last1h")
    if "c_vsol" not in tok.columns:
        raise ValueError("tokens need c_vsol (virtual_sol_reserves at creation) for the quote exclusion")
    n_null = tok.filter(F.col("c_vsol").isNull()).count()
    if n_null:
        raise ValueError(f"{n_null} tokens have no c_vsol (virtual_sol_reserves at creation); not read as 0")
    if gaps is None:
        gaps = tok.sparkSession.createDataFrame([], "kind string, gap_start long, gap_end long, dur_s long")
    c = (tok.join(grad, "mint", "left").join(agg, "mint", "left").join(gap_minutes(tok, gaps), "mint", "left")
         .na.fill(0, ["n_trades_24h", "n_wallets_24h", "n_late_trades", "n_late_wallets", "max_real_sol_24h",
                      "n_trades_1h", "buy_sol_24h", "sell_sol_24h"])
         .withColumn("grad_24h", F.coalesce(F.col("graduated_ts") - F.col("created_ts") <= cfg.LABEL_HORIZON_S,
                                            F.lit(False)))
         .withColumn("grad_5s", F.coalesce(F.col("graduated_ts") - F.col("created_ts") <= cfg.SELF_GRAD_S, F.lit(False)))
         .withColumn("drained_1h", F.coalesce((F.col("n_trades_1h") > 0) & (F.col("peak_1h") > 0)
                                              & (F.col("last_1h") <= cfg.DRAIN_FRAC * F.col("peak_1h")), F.lit(False)))
         .withColumn("late_ok", (F.col("n_late_trades") >= cfg.LATE_MIN_TRADES)
                     & (F.col("n_late_wallets") >= cfg.LATE_MIN_WALLETS) & (F.col("max_real_sol_24h") >= cfg.SURV_MIN_SOL))
         .withColumn("label", (F.col("grad_24h") | (~F.col("drained_1h") & F.col("late_ok"))).cast("int"))
         .withColumn("exclude_base", F.col("grad_5s") | (F.col("created_ts") + cfg.LABEL_HORIZON_S > F.lit(cover_end)))
         .withColumn("quote_excluded", F.col("c_vsol") != F.lit(cfg.SOL_VIRTUAL_RESERVE_0))
         .withColumn("exclude", F.col("exclude_base") | F.col("quote_excluded") | (F.col("gap1h_min") > 0)
                     | (F.col("gaplate_min") >= cfg.GAPLATE_MAX_MIN))
         .withColumn("outcome_ts", F.when(F.col("grad_24h"), F.col("graduated_ts"))
                     .when(F.col("drained_1h"), F.col("created_ts") + cfg.DRAIN_WINDOW_S)
                     .otherwise(F.col("created_ts") + cfg.LABEL_HORIZON_S)))
    return c


def checkpoint_features(ev: DataFrame, checkpoints=(30, 60), watermark: str | None = None,
                        time_col: str | None = None) -> DataFrame:
    """Features at each checkpoint t from trade events with offset_s <= t.

    ev: kind ('trade' or 'complete'), mint, created_ts, ts, offset_s, wallet, is_buy, sol, real_sol, slot, tx_index,
    src_file, src_row, sent_ms. A 'complete' event (graduation, offset_s = graduated_ts - created_ts) with
    offset_s <= t closes the token at t: open_t = not graduated by created_ts + t and the curve holds more than
    cfg.OPEN_MIN_FRAC of its peak. Rows need at least one trade by t.
    Works on a static or a streaming DataFrame: watermark on the due time created_ts + t, or, after a stream-stream
    join that already set watermarks (speed/events.py), time_col = the join's creation-time column (rows are then
    emitted once the watermark passes the creation time; the watermark delay must exceed the largest checkpoint)."""
    trade = F.col("kind") == "trade"
    x = (ev.filter(F.col("kind").isin("trade", "complete"))
         .withColumn("checkpoint", F.explode(F.array(*[F.lit(c) for c in checkpoints])))
         .filter(F.col("offset_s") <= F.col("checkpoint"))
         .withColumn("due", F.timestamp_seconds(F.col("created_ts") + F.col("checkpoint"))))
    if watermark:
        x = x.withWatermark("due", watermark)
    keys = ["mint", "checkpoint", "due", "created_ts"] + ([time_col] if time_col else [])
    g = x.groupBy(*keys).agg(
        F.count(F.when(trade, 1)).alias("n_trades"), F.collect_set(F.when(trade, F.col("wallet"))).alias("wallets"),
        sol_sum(trade & F.col("is_buy")).alias("buy_sol"),
        sol_sum(trade & ~F.col("is_buy")).alias("sell_sol"),
        F.max(F.when(trade, F.struct(trade_order().alias("o"), F.col("real_sol").alias("v")))).alias("last"),
        F.max(F.when(trade, F.col("real_sol"))).alias("real_sol_max"),
        F.count(F.when(F.col("kind") == "complete", 1)).alias("n_complete"), F.max("sent_ms").alias("last_sent_ms"))
    return g.filter(F.col("n_trades") > 0).select(
        "mint", "checkpoint", "created_ts", F.unix_timestamp("due").alias("due_ts"), "n_trades",
        F.size("wallets").alias("n_wallets"), "buy_sol", "sell_sol", F.col("last.v").alias("real_sol_now"),
        "real_sol_max",
        ((F.col("n_complete") == 0) & ((F.col("real_sol_max") == 0)
                                       | (F.col("last.v") > cfg.OPEN_MIN_FRAC * F.col("real_sol_max")))).cast("int")
        .alias("open_t"), "last_sent_ms")


def batch_events(tok: DataFrame, grad: DataFrame, tr: DataFrame) -> DataFrame:
    """Batch tables as speed-layer events (same columns as the stream), for checkpoint_features on stored data."""
    t = (tr.join(tok.select("mint", "created_ts"), "mint")
         .select(F.lit("trade").alias("kind"), "mint", "created_ts", "ts", "offset_s", "wallet", "is_buy", "sol",
                 "real_sol", "slot", "tx_index", "src_file", "src_row", F.lit(None).cast("long").alias("graduated_ts"),
                 F.lit(0).cast("long").alias("sent_ms")))
    g = (grad.groupBy("mint").agg(F.min("graduated_ts").alias("graduated_ts")).join(tok.select("mint", "created_ts"), "mint")
         .select(F.lit("complete").alias("kind"), "mint", "created_ts", F.col("graduated_ts").alias("ts"),
                 (F.col("graduated_ts") - F.col("created_ts")).alias("offset_s"),
                 *[F.lit(None).cast(c).alias(n) for n, c in (("wallet", "string"), ("is_buy", "boolean"),
                   ("sol", "double"), ("real_sol", "double"), ("slot", "long"), ("tx_index", "long"),
                   ("src_file", "string"), ("src_row", "long"))], "graduated_ts", F.lit(0).cast("long").alias("sent_ms")))
    return t.unionByName(g)


def creator_history(c: DataFrame) -> DataFrame:
    """Creator history at each token's creation, from earlier tokens of the same creator created in
    [created_ts - cfg.LOOKBACK_S, created_ts): cr_prev_n (all of them), cr_prev_known (outcome_ts < created_ts and not
    excluded: what a scorer could know at that moment) and cr_prev_surv (label = 1 among the known ones).

    c: mint, creator, created_ts, outcome_ts, label, exclude. Returns mint, cr_prev_n, cr_prev_known, cr_prev_surv."""
    p = c.select(F.col("creator").alias("p_creator"), F.col("created_ts").alias("p_created"),
                 F.col("outcome_ts").alias("p_outcome"), F.col("label").alias("p_label"),
                 F.col("exclude").alias("p_exclude"))
    k = c.select("mint", "creator", "created_ts")
    j = k.join(p, (F.col("creator") == F.col("p_creator")) & (F.col("p_created") < F.col("created_ts"))
               & (F.col("p_created") >= F.col("created_ts") - cfg.LOOKBACK_S))
    known = (F.col("p_outcome") < F.col("created_ts")) & ~F.col("p_exclude")
    h = j.groupBy("mint").agg(F.count("*").alias("cr_prev_n"), F.count(F.when(known, 1)).alias("cr_prev_known"),
                              F.count(F.when(known & (F.col("p_label") == 1), 1)).alias("cr_prev_surv"))
    return k.select("mint").join(h, "mint", "left").na.fill(0, ["cr_prev_n", "cr_prev_known", "cr_prev_surv"])
