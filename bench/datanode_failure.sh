#!/usr/bin/env bash
# Datanode failure test: HDFS keeps serving the data while one datanode is down, and how long recovery takes.
# Run on the host from the repository root, with the scale stack up (replication 2), ideally with the spare
# datanode of compose/docker-compose.failtest.yml:
#
#   F="docker compose -f compose/docker-compose.pilot.yml -f compose/docker-compose.scale.yml -f compose/docker-compose.failtest.yml"
#   $F up -d namenode datanode datanode2 datanode3
#   bash bench/datanode_failure.sh /rugpull/clean/trades/dt=2026-08-16     # a path of real data
#   bash bench/datanode_failure.sh                                         # no path: a generated 1 GB file
#
# Steps (one BENCH line each, appended to BENCH_FILE and sent to Elasticsearch index bench-datanode-failure):
#   baseline     read every byte of the path (md5), time
#   read_fail    the same read with the victim stopped 3 s after it starts: it must finish with the same md5
#                (every block has a second replica on another datanode)
#   dead         time until the namenode declares the victim dead (heartbeat recheck 30 s in the scale file)
#   rereplicate  time until fsck reports no under-replicated block: the lost replicas are copied to the spare
#                datanode. Without a spare there is nowhere to copy; the count is recorded instead
#   rejoin       victim started again: time until it is live and fsck reports no under- or over-replicated block
# The last two record the blocks still wrong when MAX_WAIT is over; other files waiting for a copy can hold them up.
set -euo pipefail
cd "$(dirname "$0")/.."
VICTIM=${VICTIM:-datanode2}      # a container of this machine; with datanodes on other machines use VICTIM=datanode
MAX_WAIT=${MAX_WAIT:-1800}        # seconds before a recovery step is recorded as not finished
BENCH_FILE=${BENCH_FILE:-bench/results.jsonl}
ES_URL=${ES_URL:-http://localhost:9200}
RUN_ID="datanode_failure-$(date -u +%Y%m%dT%H%M%S)"
P=${1:-}
NN="docker exec namenode"

now() { python3 -c 'import time; print(f"{time.time():.2f}")' 2>/dev/null || date +%s; }
late() { awk -v a="$1" -v b="$(now)" -v m="$MAX_WAIT" 'BEGIN {exit !(b - a > m)}'; }   # late <start>: MAX_WAIT is over
diff_s() { awk -v a="$1" -v b="$2" 'BEGIN {printf "%.1f", b - a}'; }
record() {   # record <step> <json fields without braces>
  local doc="{\"job\":\"datanode_failure\",\"run_id\":\"$RUN_ID\",\"step\":\"$1\",\"ts\":\"$(date -u +%FT%TZ)\",$2}"
  echo "BENCH $doc"
  echo "$doc" >> "$BENCH_FILE"
  curl -fs -XPUT "$ES_URL/bench-datanode-failure/_doc/$RUN_ID:$1" -H 'Content-Type: application/json' -d "$doc" \
    >/dev/null 2>&1 || true
}
fsck_count() {   # fsck_count 'Under-replicated blocks'
  $NN hdfs fsck "$P" 2>/dev/null | awk -F: -v k="$1" '$0 ~ k {v = $2; gsub(/^[ \t]+/, "", v); sub(/[^0-9].*/, "", v); print v + 0; exit}'
}
# The image logs to stdout. While a datanode is down the client logs a warning, which would end up between the bytes
# of -cat and change the md5, so the client gets a log configuration that writes to stderr.
LOG4J=/tmp/log4j-stderr.properties
log_to_stderr() {
  $NN bash -c "printf '%s\n' log4j.rootLogger=WARN,err log4j.appender.err=org.apache.log4j.ConsoleAppender \
    log4j.appender.err.target=System.err log4j.appender.err.layout=org.apache.log4j.SimpleLayout > $LOG4J"
}
read_md5() {
  $NN bash -c "export HADOOP_CLIENT_OPTS=-Dlog4j.configuration=file:$LOG4J
    hdfs dfs -cat '$P' 2>/dev/null || hdfs dfs -cat '$P/*' '$P/*/*' 2>/dev/null" | md5sum | cut -d' ' -f1
}
live_nodes() { $NN hdfs dfsadmin -report -live 2>/dev/null | awk -F'[()]' '/Live datanodes/ {print $2}'; }
dead_nodes() { $NN hdfs dfsadmin -report -dead 2>/dev/null | awk -F'[()]' '/Dead datanodes/ {print $2}'; }

if [[ -z "$P" ]]; then
  P=/rugpull/bench/failtest_1g.bin
  if ! $NN hdfs dfs -test -e "$P"; then
    echo "writing a 1 GB test file to $P"
    $NN hdfs dfs -mkdir -p /rugpull/bench
    $NN bash -c "head -c 1073741824 /dev/urandom | hdfs dfs -D dfs.replication=2 -put - $P"
  fi
fi
# A spare is a live datanode beyond the two that hold the replicas, on this machine or on another one.
spare=$(( $(live_nodes) - 2 ))
echo "path $P, live datanodes $(live_nodes), spare datanodes: $(( spare > 0 ? spare : 0 ))"
$NN hdfs fsck "$P" | tail -n 22

log_to_stderr
t0=$(now); md5=$(read_md5); t1=$(now)
size=$($NN hdfs dfs -du -s "$P" | awk '{print $1}')
record baseline "\"path\":\"$P\",\"bytes\":$size,\"seconds\":$(diff_s "$t0" "$t1"),\"md5\":\"$md5\",\"live_datanodes\":$(live_nodes)"

tmp=$(mktemp)
t_rs=$(now)
( read_md5 > "$tmp" ) & reader=$!
sleep 3
t_kill=$(now); docker stop "$VICTIM" >/dev/null; echo "stopped $VICTIM"
wait $reader; t_read=$(now)
md5_fail=$(cat "$tmp"); rm -f "$tmp"
ok=$([[ "$md5_fail" == "$md5" ]] && echo true || echo false)
record read_fail "\"seconds\":$(diff_s "$t_rs" "$t_read"),\"md5\":\"$md5_fail\",\"same_bytes\":$ok"
[[ $ok == true ]] || echo "WARNING: the read during the failure returned different bytes"

until [[ "$(dead_nodes)" == "1" ]] || late "$t_kill"; do sleep 3; done
t_dead=$(now)
record dead "\"seconds_after_stop\":$(diff_s "$t_kill" "$t_dead")"

if [[ "$spare" -ge 1 ]]; then
  until [[ "$(fsck_count 'Under-replicated blocks')" == "0" ]] || late "$t_dead"; do
    echo "  under-replicated blocks: $(fsck_count 'Under-replicated blocks')"; sleep 5; done
  t_rep=$(now)
  record rereplicate "\"under_replicated\":$(fsck_count 'Under-replicated blocks'),\"seconds_after_dead\":$(diff_s "$t_dead" "$t_rep"),\"seconds_after_stop\":$(diff_s "$t_kill" "$t_rep"),\"bytes\":$size"
else
  record rereplicate "\"skipped\":\"no spare datanode\",\"under_replicated\":$(fsck_count 'Under-replicated blocks')"
fi

t_start=$(now); docker start "$VICTIM" >/dev/null; echo "started $VICTIM"
until [[ "$(dead_nodes)" == "0" ]]; do sleep 3; done
until [[ "$(fsck_count 'Under-replicated blocks')" == "0" && "$(fsck_count 'Over-replicated blocks')" == "0" ]] \
  || late "$t_start"; do sleep 5; done
t_back=$(now)
record rejoin "\"under_replicated\":$(fsck_count 'Under-replicated blocks'),\"over_replicated\":$(fsck_count 'Over-replicated blocks'),\"seconds\":$(diff_s "$t_start" "$t_back"),\"live_datanodes\":$(live_nodes)"
$NN hdfs fsck "$P" | tail -n 22
