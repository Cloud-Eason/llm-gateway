#!/usr/bin/env bash
# Baseline measured runs (DESIGN.md §18.7 scenario 1): at each rate, through the gateway and direct to the mock, RUNS
# times, alternating so that slow drift of the machine hits both alike. A run voided by a wall-clock step (exit 3) is run
# again once; a second void stops the script (exit 3).
#
# Usage: MODE=unary RATES="150 300 450" loadtest/baseline.sh   (ADMIN_TOKEN required; RUNS default 3, FIRST_RUN 1)
set -euo pipefail
cd "$(dirname "$0")/.."

: "${MODE:?}" "${RATES:?}" "${ADMIN_TOKEN:?}"
RUNS=${RUNS:-3}
FIRST_RUN=${FIRST_RUN:-1}
SECS=${SECS:-0.2}   # VUs for this long a response, x1.5 (unary 50 ms with a tail; streams 1.2 s: SECS=1.5)

one() { # one TARGET RATE RUN
  local vus rc
  vus=$(python3 -c "import math; print(max(20, math.ceil($2 * $SECS * 1.5)))")
  for attempt in 1 2; do
    rc=0
    SCENARIO=baseline LABEL="$MODE-$1-r$2" RUN=$3 TARGET=$1 MODE=$MODE RATE=$2 VUS=$vus MAX_VUS=$((vus * 2)) \
      EXTRA_K6_ENV="K6_CSV_TIME_FORMAT=unix_micro" loadtest/run.sh >/dev/null || rc=$?
    [ $rc -eq 0 ] && return 0
    [ $rc -eq 3 ] || { echo "baseline: $MODE $1 at $2/s run $3 failed (exit $rc)" >&2; exit $rc; }
    echo "baseline: $MODE $1 at $2/s run $3 void (attempt $attempt)" >&2
  done
  echo "baseline: $MODE $1 at $2/s run $3 void twice, stopping" >&2
  exit 3
}

for run in $(seq "$FIRST_RUN" "$RUNS"); do
  for rate in $RATES; do
    one gateway "$rate" "$run"
    one mock "$rate" "$run"
  done
done
