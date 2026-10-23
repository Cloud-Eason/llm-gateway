#!/usr/bin/env bash
# Mock calibration (DESIGN.md §18.4): k6 drives the mock directly at increasing rates, with the same pinning and the same
# dependencies running, and each rate passes if the mock's latency stays within a margin of its configuration:
#   unary:  P99 <= latency + 5 ms
#   stream: P99 of the whole stream <= (TTFT + (tokens - 1) x interval) x 1.05. k6 reads a stream only when it completes
#           and the mock flushes the headers at once, so the TTFT itself is not visible; an overrun of the TTFT sleep is
#           part of the total.
# Every run must also have no dropped iterations, no failed requests and every stream ending in [DONE].
#
# Usage: loadtest/calibrate.sh [unary|stream|long ...]   (default: all three groups)
#   unary   50 ms, rates UNARY_RATES (default 100 200 400 800)
#   stream  50 tokens (baseline streaming), rates STREAM_RATES (default 100 200 400)
#   long    100 tokens at 200 ms, ~20 s streams (scenario 2), rates LONG_RATES (default 12.5 25 50: ~250, 500, 1000 open)
set -euo pipefail
cd "$(dirname "$0")/.."

GROUPS_=(${@:-unary stream long})
RUN=${RUN:-1}
SUMMARY=loadtest/results/calibration/summary.jsonl
mkdir -p "$(dirname "$SUMMARY")"

# judge DIR GROUP RATE BOUND_MS: appends one line to the summary and prints it.
judge() {
  python3 -I - "$@" <<'EOF' | tee -a "$SUMMARY"
import json, sys
d, group, rate, bound = sys.argv[1], sys.argv[2], float(sys.argv[3]), float(sys.argv[4])
m = json.load(open(f"{d}/k6-summary.json"))["metrics"]
dur = m["http_req_duration{phase:measure}"]
n = m["http_reqs{phase:measure}"]["count"]
dropped = m.get("dropped_iterations{scenario:measure}", {}).get("count", 0)
failed = m["http_req_failed{phase:measure}"]["value"]
checks = m["checks{phase:measure}"]["value"]
clock = json.load(open(f"{d}/manifest.json"))["clock"]
ok = dur["p(99)"] <= bound and dropped == 0 and failed == 0 and checks == 1
print(json.dumps({"group": group, "rate": rate, "n": n, "p50_ms": round(dur["med"], 2), "p99_ms": round(dur["p(99)"], 2),
                  "p999_ms": round(dur["p(99.9)"], 2), "max_ms": round(dur["max"], 2), "bound_ms": bound,
                  "dropped": dropped, "failed_rate": failed, "checks_rate": checks,
                  "vm_to_host_ratio": clock["vm_to_host_ratio"], "pass": ok, "dir": d}))
EOF
}

# one GROUP RATE BOUND_MS IN_FLIGHT_S [MOCK_CONFIG]: one run.sh run against the mock; VUs sized from Little's law.
one() {
  local group=$1 rate=$2 bound=$3 secs=$4 cfg=${5:-} dir rc=0
  local vus
  vus=$(python3 -c "import math; print(max(20, math.ceil($rate * $secs * 1.5)))")
  dir=$(SCENARIO=calibration LABEL="$group-r$rate" RUN=$RUN TARGET=mock MODE=$([ "$group" = unary ] && echo unary || echo stream) \
    RATE=$rate VUS=$vus MAX_VUS=$((vus * 2)) MOCK_CONFIG=$cfg loadtest/run.sh | tail -1) || rc=$?
  if [ $rc -eq 3 ]; then echo "calibration: $group at $rate/s void (wall-clock step), rerun it" >&2; return; fi
  [ $rc -eq 0 ] || { echo "calibration: $group at $rate/s failed (exit $rc)" >&2; return; }
  judge "$dir" "$group" "$rate" "$bound"
}

# Unary VUs are sized for a 200 ms tail: sized for 50 ms, iterations were dropped at 400/s.
for g in "${GROUPS_[@]}"; do
  case "$g" in
    unary)  for r in ${UNARY_RATES:-100 200 400 800}; do one unary "$r" 55 0.2; done ;;
    stream) for r in ${STREAM_RATES:-100 200 400}; do MEM_K6=1536m one stream "$r" 1239 1.18; done ;;
    long)   for r in ${LONG_RATES:-12.5 25 50}; do MEM_K6=2048m one long "$r" 21000 20.0 '{"completion_tokens":100,"chunk_interval":"200ms"}'; done ;;
    *) echo "unknown group $g" >&2; exit 2 ;;
  esac
done
