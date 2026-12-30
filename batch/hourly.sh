#!/usr/bin/env bash
# Run batch/hourly.py every EVERY seconds (default 3600), from the repository root. Ctrl+C stops it.
# A run that takes longer than EVERY is followed at once by the next one; two runs never overlap.
# A failed run is reported and tried again at the next turn; the speed layer keeps the last finished table.
set -uo pipefail
C=${C:-"docker compose -f compose/docker-compose.pilot.yml"}
EVERY=${EVERY:-3600}
while true; do
  start=$(date +%s)
  $C run --rm -e RAW_RUN="${RAW_RUN:-}" spark-submit batch/hourly.py "$@" || echo "hourly run failed, next try in the next turn" >&2
  left=$(( EVERY - ($(date +%s) - start) ))
  [ "$left" -gt 0 ] && sleep "$left"
done
