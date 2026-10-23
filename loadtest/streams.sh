#!/usr/bin/env bash
# Streaming under concurrency (DESIGN.md §18.7 scenario 2): slow long streams (100 tokens at 200 ms, about 20 s) through
# the gateway at rates holding about 250, 500 and 1,000 streams open, RUNS times each, with 90 s of recovery sampled
# after the last stream so the report can judge the return to the pre-run baseline. The heap is judged after a forced
# garbage collection (POST /admin/debug/gc) before the run and once run.sh has returned (after the recovery window):
# gc.json in the run directory. A run voided by a wall-clock step (exit 3) is run again once; a second void stops the
# script (exit 3).
#
# Usage: loadtest/streams.sh   (ADMIN_TOKEN required; RATES default "12.5 25 50", RUNS default 3, FIRST_RUN 1)
set -euo pipefail
cd "$(dirname "$0")/.."

: "${ADMIN_TOKEN:?}"
RATES=${RATES:-12.5 25 50}
RUNS=${RUNS:-3}
FIRST_RUN=${FIRST_RUN:-1}
MOCK='{"completion_tokens":100,"chunk_interval":"200ms"}'
gc() { curl -fsS -X POST http://localhost:8081/admin/debug/gc -H "Authorization: Bearer $ADMIN_TOKEN" -H "X-Admin-Actor: loadtest"; }

# §18.6 streaming budget: the gateway gets 768 MiB (the compose default is 512 MiB); changed in place, recorded by the
# manifest, restored at the end.
docker update --memory 768m --memory-swap 768m llm-gateway-gateway-1 >/dev/null
trap 'docker update --memory 512m --memory-swap 512m llm-gateway-gateway-1 >/dev/null' EXIT

for run in $(seq "$FIRST_RUN" "$RUNS"); do
  for rate in $RATES; do
    vus=$(python3 -c "import math; print(math.ceil($rate * 20 * 1.5))")
    for attempt in 1 2; do
      rc=0
      before=$(gc)
      MEM_K6=2048m SCENARIO=streams LABEL="gateway-r$rate" RUN=$run TARGET=gateway MODE=stream RATE=$rate VUS=$vus \
        MAX_VUS=$((vus * 2)) MOCK_CONFIG=$MOCK RECOVERY=90 EXTRA_K6_ENV="K6_CSV_TIME_FORMAT=unix_micro" \
        loadtest/run.sh >/dev/null || rc=$?
      after=$(gc)
      dir=$(ls -td loadtest/results/streams/"gateway-r$rate"/run-* | head -1)
      printf '{"before":%s,"after":%s,"after_at":%s}\n' "$before" "$after" "$(date +%s.%N)" > "$dir/gc.json"
      [ $rc -eq 0 ] && break
      [ $rc -eq 3 ] || { echo "streams: $rate/s run $run failed (exit $rc)" >&2; exit $rc; }
      echo "streams: $rate/s run $run void (attempt $attempt)" >&2
      [ $attempt -eq 2 ] && { echo "streams: $rate/s run $run void twice, stopping" >&2; exit 3; }
    done
  done
done
