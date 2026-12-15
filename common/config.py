"""Shared configuration: checkpoints, label definition, data splits, topics and storage paths.

Every job reads its constants from here. Change a value only after the team agrees,
and update docs/CONVENTIONS.md in the same pull request.
Hosts and paths come from environment variables (see .env.example), never from code.
"""
import os

# Scoring checkpoints, in seconds after token creation.
# Checkpoint 0 means "<= 1 second": every trade in the creation second.
CHECKPOINTS = [0, 30, 60, 300]

# Label: a token survives if it graduates within 24 h, OR it is not drained in hour 1
# AND hours 1-24 contain >= 5 trades from >= 3 wallets other than the creator.
LABEL_HORIZON_S = 86_400
DRAIN_WINDOW_S = 3_600
DRAIN_FRAC = 0.01         # drained: at the last trade of hour 1, the curve holds <= 1% of that hour's peak
LATE_MIN_TRADES = 5
LATE_MIN_WALLETS = 3
SELF_GRAD_S = 5           # tokens that graduate within 5 s are excluded

# Open tokens at checkpoint t:
#   (graduated_ts is null OR graduated_ts > created_ts + t) AND
#   (real_sol_max = 0 OR real_sol_now > OPEN_MIN_FRAC * real_sol_max)
OPEN_MIN_FRAC = 0.01

# Creator and token-name history window.
LOOKBACK_S = 5 * 86_400

# Split by token creation time, [start, end) in UTC.
DATA_START = "2026-08-08"  # 8-14 Aug: history only, never scored
SPLITS = {
    "train": ("2026-08-15", "2026-09-01"),
    "val": ("2026-09-01", "2026-09-11"),
    "test": ("2026-09-14", "2026-10-08"),
}
VAL_EXCLUDE = [("2026-09-04", "2026-09-06")]   # trade table gap on 5 Sep
LOCKED = ("2026-09-11", "2026-10-08")          # no runs on these days before TEST_UNLOCK
TEST_UNLOCK = "2026-12-22"

# Kafka topics; messages are keyed by token address (mint).
TOPIC_CREATE = "pump.create"
TOPIC_TRADE = "pump.trade"
TOPIC_COMPLETE = "pump.complete"   # graduation events
TOPIC_META = "pump.meta"
TOPIC_GAPS = "pump.gaps"           # stream disconnections

# Services and storage.
# Programs on the host use localhost:9094; containers use kafka:9092.
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")
ES_URL = os.environ.get("ES_URL", "http://localhost:9200")
HDFS_ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
RAW = f"{HDFS_ROOT}/raw"
CLEAN = f"{HDFS_ROOT}/clean"
CURATED = f"{HDFS_ROOT}/curated"
