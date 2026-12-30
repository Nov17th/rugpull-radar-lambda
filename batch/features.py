"""Token history table and the full feature table of the checkpoints, in Spark.

The features and their definitions are those of the graph repo (src/features/baseline_features.py, default history
columns), on which the main MLlib model (batch/gbt.py) is trained:
- history (HISTORY_FEATURES): earlier tokens of the creator, and earlier tokens with the same name or symbol. A
  creation counts from its own second on. An outcome counts only when its time is strictly before the scored token's
  creation;
- content: name and symbol length, uri, mayhem, creator other than the signer, hour of day;
- behaviour: trades with offset_s <= t.

token_history gives one row per token, keyed by creator, name and symbol. history_features reads it for any set of
new tokens, so the speed layer can call it with the tokens of a micro-batch.
"""
import unicodedata

from pyspark.sql import Column, DataFrame, Window, functions as F

from batch.core import sol_sum, trade_order
from common import config as cfg

DAY_S, HOUR_S = 86_400, 3_600
KEY_COLS = ["mint", "creator", "name_key", "sym_key", "created_ts", "slot", "tx_index"]
OUTCOME_COLS = ["counted", "graduated_ts", "drain_ts", "outcome_ts", "label"]
HISTORY_FEATURES = ["cr_prev_5d", "cr_prev_24h", "cr_prev_1h", "cr_gap_s", "cr_prev_grad", "cr_prev_drain",
                    "cr_prev_surv", "cr_prev_resolved", "cr_prev_drain_rate", "name_dup_24h", "sym_dup_24h",
                    "nm_prev_grad", "nm_prev_drain", "nm_prev_surv"]
CONTENT_FEATURES = ["name_len", "sym_len", "uri_ipfs", "mayhem", "creator_ne_signer", "hour_utc"]
BEHAVIOUR_FEATURES = ["n_trades", "n_buys", "n_sells", "n_wallets", "n_wallets_other", "buy_sol", "sell_sol",
                      "cr_buy_sol", "cr_sell_sol", "cr_sold", "real_sol_now", "real_sol_max", "drained_now",
                      "first_other_offset", "max_buy_sol", "n_slot_other", "slot_other_sol", "dev_buy_slot"]
MISSING_WITHOUT_TRADES = {"first_other_offset", "max_buy_sol"}   # NULL, not 0, when there is no such trade
SPACES = "".join(c for c in map(chr, range(0x3001)) if unicodedata.category(c) == "Zs")


def same_text(c: Column) -> Column:
    """Key of a name or symbol: trimmed and in lower case, as the graph repo groups them (its src/stream.py same_text).

    Every Unicode space is trimmed. Each character is lowered alone; the two capitals below are the ones for which
    Java gives another result (a two-character i, and a different sigma at the end of a word)."""
    return F.lower(F.translate(F.trim(c, F.lit(SPACES)), "\u0130\u03a3", "i\u03c3"))


def token_keys(tok: DataFrame) -> DataFrame:
    """KEY_COLS of tokens given with mint, creator, name, symbol, created_ts, slot, tx_index."""
    return tok.select("mint", "creator", same_text(F.col("name")).alias("name_key"),
                      same_text(F.col("symbol")).alias("sym_key"), "created_ts", "slot", "tx_index")


def token_history(cur: DataFrame, cover_end: int) -> DataFrame:
    """One row per token of curated/tokens: KEY_COLS, OUTCOME_COLS and asof_ts = cover_end, the end of the trade data.

    A fact is filled in only once it is certain at cover_end: a drain 1 h after creation, a graduation when it
    happens, any other outcome 24 h after creation; before that it is NULL. `exclude` of curated/tokens also holds the
    tokens whose 24 h are not over, so it cannot be used here: it would hide every outcome of the last day.
    counted = the token is not excluded for another reason, as far as known at cover_end."""
    end = F.lit(int(cover_end))
    graduated = F.when(F.col("graduated_ts") <= end, F.col("graduated_ts"))
    grad_24h = F.coalesce(graduated - F.col("created_ts") <= cfg.LABEL_HORIZON_S, F.lit(False))
    known = grad_24h | (F.col("created_ts") + cfg.LABEL_HORIZON_S <= end)
    excluded = (F.col("grad_5s") | F.col("quote_excluded") | (F.col("gap1h_min") > 0)
                | (F.col("gaplate_min") >= cfg.GAPLATE_MAX_MIN))
    drained = F.col("drained_1h") & (F.col("created_ts") + cfg.DRAIN_WINDOW_S <= end)
    facts = cur.filter(F.col("created_ts") <= end).select(
        "mint", (~excluded).alias("counted"), graduated.alias("graduated_ts"),
        F.when(drained, F.col("created_ts") + cfg.DRAIN_WINDOW_S).alias("drain_ts"),
        F.when(known, F.col("outcome_ts")).alias("outcome_ts"), F.when(known, F.col("label")).alias("label"),
        end.cast("long").alias("asof_ts"))
    return token_keys(cur).join(facts, "mint")


def _outcomes(rows: DataFrame, key: str, prefix: str) -> DataFrame:
    """mint, <prefix>_prev_{grad,drain,surv} of the rows with is_query: outcomes of the tokens with the same key dated
    in the 5 days before creation, from counted tokens only.

    A token drained in hour 1 that still graduates within 24 h is ambiguous. Its events count until both facts are
    known (void_ts) and are then taken back.

    Sort key 2 * ts + after: a query (after = 0) comes before the events of its own second (after = 1). An event
    leaves the window 5 days after its date, so the correction of an ambiguous one ends at that moment too."""
    back = cfg.LOOKBACK_S
    ambiguous = F.col("drain_ts").isNotNull() & F.coalesce(F.col("label") == 1, F.lit(False))
    void_ts = F.greatest("drain_ts", "outcome_ts")
    kinds = {"grad": (F.col("graduated_ts"), F.col("graduated_ts").isNotNull()),
             "drain": (F.col("drain_ts"), F.col("drain_ts").isNotNull()),
             "surv": (F.col("outcome_ts"), F.coalesce(F.col("label") == 1, F.lit(False)))}

    def row(ts, after, kind=None, value=0, fix=0):
        return F.struct(ts.cast("long").alias("ts"), F.lit(after).alias("after"),
                        *[F.lit(value if k == kind else 0).alias(k) for k in kinds],
                        *[F.lit(fix if k == kind else 0).alias(f"{k}_fix") for k in kinds])

    events = []
    for kind, (ts, happened) in kinds.items():
        events += [F.when(happened, row(ts, 1, kind, value=1)),
                   F.when(happened & ambiguous, row(void_ts, 1, kind, fix=-1)),
                   F.when(happened & ambiguous, row(ts + back + 1, 0, kind, fix=1))]
    ev = (rows.filter("counted").select(key, F.explode(F.array(*events)).alias("e")).filter(F.col("e").isNotNull())
          .select(key, "e.*", F.lit(None).cast("string").alias("mint")))
    queries = rows.filter("is_query").select(key, row(F.col("created_ts"), 0).alias("e"), "mint").select(key, "e.*", "mint")
    w = Window.partitionBy(key).orderBy(F.col("ts") * 2 + F.col("after"))
    in_window, so_far = w.rangeBetween(-2 * back, 0), w.rangeBetween(Window.unboundedPreceding, 0)
    return (queries.unionByName(ev)
            .select("mint", *[(F.sum(k).over(in_window) + F.sum(f"{k}_fix").over(so_far)).alias(f"{prefix}_prev_{k}")
                              for k in kinds])
            .filter(F.col("mint").isNotNull()))


def history_features(queries: DataFrame, history: DataFrame | None = None) -> DataFrame:
    """mint and HISTORY_FEATURES of the tokens in `queries`.

    queries: KEY_COLS (token_keys). history: token_history rows; tokens also in queries are not counted twice. Without
    it, queries must be token_history rows themselves and every token is scored against the others.
    For a live token, pass the tokens created since asof_ts in `queries` as well: the table does not have them yet."""
    if history is None:
        rows = queries.select(*KEY_COLS, *OUTCOME_COLS, F.lit(True).alias("is_query"))
    else:
        types = dict(history.dtypes)
        new = (queries.select(*KEY_COLS).join(history.select("mint", *OUTCOME_COLS), "mint", "left")
               .withColumn("counted", F.coalesce("counted", F.lit(False))).withColumn("is_query", F.lit(True)))
        old = (history.select(*KEY_COLS, *OUTCOME_COLS).join(queries.select("mint"), "mint", "left_anti")
               .withColumn("is_query", F.lit(False)))
        rows = new.select(*[F.col(c).cast(types[c]).alias(c) for c in KEY_COLS + OUTCOME_COLS], "is_query") \
                  .unionByName(old)

    back = cfg.LOOKBACK_S
    by_time = {k: Window.partitionBy(k).orderBy("created_ts") for k in ("creator", "name_key", "sym_key")}

    def earlier(key, window):          # tokens of the same second count, the token itself does not
        return F.count("*").over(by_time[key].rangeBetween(-window, 0)) - 1

    in_order = Window.partitionBy("creator").orderBy("created_ts", F.asc_nulls_last("slot"),
                                                     F.asc_nulls_last("tx_index"))
    gap = F.col("created_ts") - F.lag("created_ts").over(in_order)
    # Resolved: created more than 24 h (and at most 5 days) before, so a drain and a survival are equally known.
    settled = by_time["creator"].rangeBetween(-back, -(cfg.LABEL_HORIZON_S + 1))
    clear = F.col("counted") & F.col("label").isNotNull() & ~(F.col("drain_ts").isNotNull() & (F.col("label") == 1))
    bad = clear & F.col("drain_ts").isNotNull()
    n = lambda cond: F.coalesce(F.sum(F.when(cond, 1).otherwise(0)).over(settled), F.lit(0))
    created = (rows.select(
        "mint", "is_query", earlier("creator", back).alias("cr_prev_5d"), earlier("creator", DAY_S).alias("cr_prev_24h"),
        earlier("creator", HOUR_S).alias("cr_prev_1h"), F.when(gap <= back, gap).alias("cr_gap_s"),
        n(clear).alias("cr_prev_resolved"), n(bad).alias("n_bad"),
        earlier("name_key", DAY_S).alias("name_dup_24h"), earlier("sym_key", DAY_S).alias("sym_dup_24h"))
        .filter("is_query")
        .withColumn("cr_prev_drain_rate", F.when(F.col("cr_prev_resolved") > 0,
                                                 F.col("n_bad") / F.col("cr_prev_resolved"))))
    return (created.join(_outcomes(rows, "creator", "cr"), "mint").join(_outcomes(rows, "name_key", "nm"), "mint")
            .select("mint", *HISTORY_FEATURES))


def content_features(tok: DataFrame) -> DataFrame:
    """mint and CONTENT_FEATURES from mint, creator, tx_signer, name, symbol, uri, mayhem, created_ts."""
    return tok.select("mint", F.length("name").alias("name_len"), F.length("symbol").alias("sym_len"),
                      F.lower("uri").contains("ipfs").cast("int").alias("uri_ipfs"),
                      F.coalesce(F.col("mayhem"), F.lit(False)).cast("int").alias("mayhem"),
                      (F.col("creator") != F.col("tx_signer")).cast("int").alias("creator_ne_signer"),
                      F.floor(F.col("created_ts") % DAY_S / HOUR_S).cast("int").alias("hour_utc"))


def behaviour_features(tok: DataFrame, tr: DataFrame, checkpoints=None) -> DataFrame:
    """mint, checkpoint and BEHAVIOUR_FEATURES of the tokens with at least one trade by the checkpoint.

    tok: mint, creator, slot (of the creation). tr: clean/trades (batch/core.py clean_trades)."""
    checkpoints = list(checkpoints or cfg.CHECKPOINTS)
    x = (tr.filter(F.col("offset_s") <= max(checkpoints))
         .join(tok.select("mint", "creator", F.col("slot").alias("create_slot")), "mint")
         .withColumn("checkpoint", F.explode(F.array(*[F.lit(t) for t in checkpoints])))
         .filter(F.col("offset_s") <= F.col("checkpoint")))
    buy, own, other = F.col("is_buy"), F.col("wallet") == F.col("creator"), F.col("wallet") != F.col("creator")
    first_slot = F.col("slot") == F.col("create_slot")
    count = lambda cond: F.count(F.when(cond, 1))
    wallets = lambda cond: F.size(F.collect_set(F.when(cond, F.col("wallet"))))
    return x.groupBy("mint", "checkpoint").agg(
        F.count("*").alias("n_trades"), count(buy).alias("n_buys"), count(~buy).alias("n_sells"),
        wallets(F.lit(True)).alias("n_wallets"), wallets(other).alias("n_wallets_other"),
        sol_sum(buy).alias("buy_sol"), sol_sum(~buy).alias("sell_sol"),
        sol_sum(buy & own).alias("cr_buy_sol"), sol_sum(~buy & own).alias("cr_sell_sol"),
        (count(~buy & own) > 0).cast("int").alias("cr_sold"),
        F.max(F.struct(trade_order().alias("o"), F.col("real_sol").alias("v")))["v"].alias("real_sol_now"),
        F.max("real_sol").alias("real_sol_max"),
        (count(~buy & (F.col("real_sol") < cfg.DRAIN_SOL)) > 0).cast("int").alias("drained_now"),
        F.min(F.when(other, F.col("offset_s"))).alias("first_other_offset"),
        F.max(F.when(buy, F.col("sol"))).alias("max_buy_sol"),
        wallets(buy & other & first_slot).alias("n_slot_other"),
        sol_sum(buy & other & first_slot).alias("slot_other_sol"),
        (count(buy & own & first_slot) > 0).cast("int").alias("dev_buy_slot"))


def feature_table(cur: DataFrame, tr: DataFrame, history: DataFrame, checkpoints=None) -> DataFrame:
    """One row per token of curated/tokens and checkpoint: ids, all features and open_t, in the graph repo's order."""
    checkpoints = list(checkpoints or cfg.CHECKPOINTS)
    ids = cur.select("mint", "creator", "created_ts", "label", "exclude", "outcome_ts", "graduated_ts")
    x = (ids.join(history_features(history), "mint").join(content_features(cur), "mint")
         .withColumn("checkpoint", F.explode(F.array(*[F.lit(t) for t in checkpoints])))
         .join(behaviour_features(cur, tr, checkpoints), ["mint", "checkpoint"], "left")
         .na.fill(0, [c for c in BEHAVIOUR_FEATURES if c not in MISSING_WITHOUT_TRADES]))
    still_listed = F.col("graduated_ts").isNull() | (F.col("graduated_ts") > F.col("created_ts") + F.col("checkpoint"))
    curve = (F.col("real_sol_max") == 0) | (F.col("real_sol_now") > cfg.OPEN_MIN_FRAC * F.col("real_sol_max"))
    return x.select("checkpoint", "mint", "creator", "created_ts", "label", "exclude", "outcome_ts",
                    (F.col("cr_prev_5d") == 0).cast("int").alias("is_new_creator"), *HISTORY_FEATURES,
                    *CONTENT_FEATURES, *BEHAVIOUR_FEATURES, (still_listed & curve).cast("int").alias("open_t"))
