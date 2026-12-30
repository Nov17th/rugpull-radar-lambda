"""Shared configuration: checkpoints, label definition, data gaps, splits, topics and storage paths.

Batch and speed jobs read their constants from here. Change a value only after the team agrees,
and update docs/CONVENTIONS.md in the same commit.
Hosts and paths can be overridden with environment variables (see .env.example).
"""
import os

# Scoring checkpoints, in seconds after token creation.
# Checkpoint 0 means "<= 1 second": every trade in the creation second.
CHECKPOINTS = [0, 30, 60, 300]

# Label: a token survives (label = 1) if it graduates within 24 h, OR
#   it is not drained in hour 1 AND hours 1-24 contain >= 5 trades from >= 3 wallets other than the creator
#   AND the curve reached at least SURV_MIN_SOL within 24 h.
# Drained in hour 1: among trades with 0 <= offset_s <= 3600, in trade order, the last trade leaves the curve
#   at <= DRAIN_FRAC of the hour-1 peak (peak > 0; creator trades count). A token with no trade in hour 1
#   is not drained.
LABEL_HORIZON_S = 86_400
DRAIN_WINDOW_S = 3_600
DRAIN_FRAC = 0.01
LATE_MIN_TRADES = 5
LATE_MIN_WALLETS = 3
# Survival floor: below it the late trades move almost no real money; such tokens get label 0 and are
# not excluded. Set SURV_MIN_SOL=0 or 0.5 to report sensitivity.
SURV_MIN_SOL = float(os.environ.get("SURV_MIN_SOL", 0.1))
SELF_GRAD_S = 5           # tokens that graduate within 5 s are excluded
# Tokens priced in SOL start their curve at 30 SOL of virtual reserves. A token whose virtual_sol_reserves at
# creation differ (another quote currency) is excluded; a missing or null value stops the label job.
SOL_VIRTUAL_RESERVE_0 = 30_000_000_000   # lamports
# Feature drained_now only: a sell that leaves the curve below this many SOL.
DRAIN_SOL = 0.01

# Data gaps (see docs/DATA_GAPS.md): per event kind, a gap is the time between two consecutive distinct
# timestamps that lasts at least this long. Trade gaps use the trades kept for labels (tokens in the create
# table, 0 <= offset_s <= 86400).
GAP_CREATE_MIN_S = 600     # used for histgap_h (reporting only)
GAP_TRADE_MIN_S = 300      # used for gap1h_min, gaplate_min and exclude
GAP_GRADUATE_MIN_S = 3_600 # reporting only: graduate gaps do not change labels or exclude
# Exclude tokens with any trade gap in hour 1, or with >= GAPLATE_MAX_MIN minutes of trade gaps
# in hours 1-24. Set GAPLATE_MAX_MIN=30 or 120 to report sensitivity.
GAPLATE_MAX_MIN = int(os.environ.get("GAPLATE_MAX_MIN", 60))

# Open tokens at checkpoint t:
#   (graduated_ts is null OR graduated_ts > created_ts + t) AND
#   (real_sol_max = 0 OR real_sol_now > OPEN_MIN_FRAC * real_sol_max)
# Training, MCC threshold selection and evaluation use open, non-excluded tokens only.
OPEN_MIN_FRAC = 0.01

# Creator and token-name history window.
# New creator = the creating wallet made no token in the previous 5 days.
LOOKBACK_S = 5 * 86_400

# Development split, by token creation time, [start, end) in UTC.
# 10-14 Aug: history only. 21 Aug is dropped (purging): its 24 h labels settle during validation.
# The development test set is used many times while building; main conclusions come from the final test.
DATA_START = "2026-08-10"
SPLITS = {
    "train": ("2026-08-15", "2026-08-21"),
    "val": ("2026-08-22", "2026-08-24"),
    "test": ("2026-08-24", "2026-08-28"),
}
# Final test set: scored exactly once, on TEST_UNLOCK, by models trained on the development train set.
# 14-20 Sep is history only. Before TEST_UNLOCK nothing that uses outcomes (labels, survival rates,
# scores) is computed or shown for the final test days.
FINAL = {
    "data_start": "2026-09-14",
    "score_start": "2026-09-21",
    "test": ("2026-09-21", "2026-10-07"),
}
TEST_UNLOCK = "2026-12-22"
# Label runs cover [DATA_START, SPLITS["test"][1]) and [FINAL["data_start"], FINAL["test"][1]).
# The end of the trade data used by exclude depends on the run window (see docs/CONVENTIONS.md).
# Replays before TEST_UNLOCK stay inside the development days; avoid 25-26 Aug (trade gaps).
REPLAY_DAYS = ("2026-08-15", "2026-08-28")

# Kafka topics; messages are keyed by token address (mint).
TOPIC_CREATE = "pump.create"
TOPIC_TRADE = "pump.trade"
TOPIC_COMPLETE = "pump.complete"   # graduation events
TOPIC_META = "pump.meta"
TOPIC_GAPS = "pump.gaps"           # stream disconnections, and known gaps sent by the replay producer
END_MARKER = "__watermark__"       # mint of the token sent after a replay (speed/flush_watermark.py); not a real token

# Services and storage.
# Programs on the host use localhost:9094; containers use kafka:9092.
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")
ES_URL = os.environ.get("ES_URL", "http://localhost:9200")
HDFS_ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
RAW = f"{HDFS_ROOT}/raw"              # never edited: gaps are recorded, not filled
CLEAN = f"{HDFS_ROOT}/clean"
CURATED = f"{HDFS_ROOT}/curated"
GAPS = f"{CURATED}/data_gaps"         # gap table computed from RAW by the batch layer
LABELS_FINAL = f"{CURATED}/labels_final"   # final test labels; nothing reads them before TEST_UNLOCK
