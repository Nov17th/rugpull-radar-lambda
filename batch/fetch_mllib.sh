#!/usr/bin/env bash
# Copy the outputs of one batch/train_gbt.py run from HDFS to the host, named as the graph repo's evaluation expects:
#   bash batch/fetch_mllib.sh mllib_gbt_pilot [out dir, default experiments/mllib]
# Works for a training run and for a scoring run (train_gbt.py --load); both write summary.json.
# -> <out>/mllib_gbt_pilot_<t>s.parquet (one per checkpoint) and <out>/mllib_gbt_pilot.json (run summary).
# Then, in the graph repo: copy the parquet files to experiments/preds/ and run src/evaluate.py.
set -euo pipefail
cd "$(dirname "$0")/.."
NAME=${1:?run name, e.g. mllib_gbt_pilot}
OUT=${2:-experiments/mllib}
SRC=${MLLIB_HDFS:-/rugpull/models/mllib}/$NAME
mkdir -p "$OUT"
docker exec namenode hdfs dfs -test -e "$SRC/summary.json" || { echo "no run $SRC"; exit 1; }
docker exec namenode bash -c "rm -rf /tmp/fetch && mkdir -p /tmp/fetch && hdfs dfs -get $SRC/summary.json /tmp/fetch/ &&
  for d in \$(hdfs dfs -ls -C -d $SRC/preds_*s); do t=\${d##*/preds_}; hdfs dfs -get \"\$d/part-*.parquet\" /tmp/fetch/${NAME}_\$t.parquet; done"
docker cp namenode:/tmp/fetch/. "$OUT/"
mv "$OUT/summary.json" "$OUT/$NAME.json"
docker exec namenode rm -rf /tmp/fetch
ls -l "$OUT" | grep "$NAME"
