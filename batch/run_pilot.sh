#!/usr/bin/env bash
# Batch pilot runbook (single machine). Run from the repository root after
#   python batch/prepare_pilot_input.py --src <graph repo>/data/processed --out data/pilot
# Prints the wall time of every step. Inputs hold tokens created 10-31 Aug only.
set -euo pipefail
# C and UP override the stack, e.g. the scale overlay (compose/docker-compose.scale.yml):
#   C="docker compose -f compose/docker-compose.pilot.yml -f compose/docker-compose.scale.yml" \
#   UP="namenode datanode datanode2 spark-master spark-worker spark-worker2 elasticsearch" bash batch/run_pilot.sh
C=${C:-"docker compose -f compose/docker-compose.pilot.yml"}
UP=${UP:-"namenode datanode spark-master spark-worker elasticsearch"}
# ES_LATE=1: leave elasticsearch out of UP; it is started (and awaited) just before the index step, saving its RAM
# during load, clean, curated and train.
step() { local s=$(date +%s); echo "== $1"; shift; "$@"; echo "== took $(( $(date +%s) - s )) s"; }
hdfs() { docker exec namenode hdfs dfs "$@"; }
hsh() { docker exec namenode bash -c "$1"; }   # globs expand inside the container

step "up hdfs, spark, elasticsearch" $C up -d $UP
until docker exec namenode hdfs dfsadmin -safemode get 2>/dev/null | grep -q OFF; do sleep 3; done
es_up() { $C up -d elasticsearch; until curl -sf localhost:9200 >/dev/null; do sleep 3; done; }
[ "${ES_LATE:-0}" = 1 ] || es_up

load() {
  hdfs -mkdir -p /rugpull/raw/trades /rugpull/raw/creates /rugpull/raw/graduates /rugpull/raw/gaps /rugpull/ref/tokens
  hsh "hdfs dfs -put -f /staging/trades/*.parquet /rugpull/raw/trades/"
  hdfs -put -f /staging/creates_aug.parquet /rugpull/raw/creates/
  hdfs -put -f /staging/graduates_aug.parquet /rugpull/raw/graduates/
  hdfs -put -f /staging/data_gaps.csv /rugpull/raw/gaps/
  hdfs -put -f /staging/ref_tokens.parquet /rugpull/ref/tokens/
}
[ "${SKIP_LOAD:-0}" = 1 ] || step "load raw into HDFS" load
step "spark clean" $C run --rm spark-submit batch/clean.py
step "spark curated" $C run --rm spark-submit batch/curated.py
step "spark train + batch scores" $C run --rm spark-submit batch/train_score.py
[ "${ES_LATE:-0}" = 1 ] && step "up elasticsearch" es_up
step "index curated into elasticsearch" $C run --rm spark-submit batch/index_es.py --recreate
step "compare with the graph repo" $C run --rm spark-submit batch/compare_ref.py
hdfs -du -s -h /rugpull/raw /rugpull/clean /rugpull/curated
curl -s "localhost:9200/_cat/indices/tokens?v&h=index,docs.count,store.size"
