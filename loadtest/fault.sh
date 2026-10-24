#!/usr/bin/env bash
# Fault injection (DESIGN.md §18.7 scenario 4): unary requests through the gateway at a constant rate; mid-run the
# primary mock is switched to a fault (KIND=error: error_rate 0.5; KIND=hang: hang_rate 0.5) and later back to healthy,
# while the backup mock stays healthy. Timeline after k6 starts: warm-up 30 s, healthy until FAULT_AT, fault until
# FAULT_END, then healthy to the end (DURATION 300 s of measurement: 60 s healthy, 120 s fault, 120 s recovery).
# Writes next to run.sh's files: fault.json (when the fault was applied and removed, wall clock), alerts.json (alerts
# firing over the run), upstream_usage.json (the upstream ledger for mock and mock-b before and after the run),
# phases.json (loadtest/phases.py: latency and statuses per phase, from the per-request CSV that stays out of git).
#
# Usage: KIND=error|hang loadtest/fault.sh   (ADMIN_TOKEN required, also for recreating the gateway; RATE default 150, RUNS default 3, FIRST_RUN 1)
set -euo pipefail
cd "$(dirname "$0")/.."

: "${KIND:?}" "${ADMIN_TOKEN:?}"
RATE=${RATE:-150}
RUNS=${RUNS:-3}
FIRST_RUN=${FIRST_RUN:-1}
WARMUP=${WARMUP:-30} DURATION=${DURATION:-300} FAULT_AT=${FAULT_AT:-90} FAULT_END=${FAULT_END:-210}   # s after k6 starts
MOCK=http://localhost:9000
ADMIN=http://localhost:8081
PROM=http://localhost:9090
case "$KIND" in
  error) FAULT='{"error_rate":0.5}' ;;
  hang)  FAULT='{"hang_rate":0.5}' ;;
  *) echo "unknown KIND $KIND" >&2; exit 2 ;;
esac

# Hangs: a hung unary request is detected only by the target's total timeout, so these runs use the mock targets'
# timeouts of loadtest/configs/hang.env (5 s instead of the repository's 60 s): the gateway is recreated with them and
# recreated with the defaults at the end. run.sh records them in each manifest (containers.*.env_overrides).
if [ "$KIND" = hang ]; then
  COMPOSE=(docker compose --progress quiet -f deploy/docker-compose.yml -f deploy/docker-compose.loadtest.yml --profile metering --profile obs)
  export METERING_BROKERS=kafka:9092
  (set -a; . loadtest/configs/hang.env; "${COMPOSE[@]}" up -d --wait gateway)
  trap '"${COMPOSE[@]}" up -d --wait gateway' EXIT
fi
BASE='{"latency":"50ms","jitter":"0s","ttft":"200ms","chunk_interval":"20ms","completion_tokens":50,"error_rate":0,"rate_limit_rate":0,"hang_rate":0}'

ledger() {
  for p in mock mock-b; do
    curl -fsS "$ADMIN/admin/usage/upstream?provider=$p" -H "Authorization: Bearer $ADMIN_TOKEN"
    echo
  done
}

# schedule LABEL_DIR: waits for this run's k6.log (created as k6 starts), then applies and removes the fault on time.
schedule() {
  local parent=$1 dir="" t0 t1 t2
  for _ in $(seq 600); do
    dir=$(ls -td "$parent"/run-* 2>/dev/null | head -1 || true)
    [ -n "$dir" ] && [ -f "$dir/k6.log" ] && [ "$dir" != "${PREV:-}" ] && break
    sleep 0.2
  done
  t0=$(date +%s.%N)
  sleep $((FAULT_AT))
  python3 -I -c "import json,sys; b=json.loads(sys.argv[1]); b.update(json.loads(sys.argv[2])); print(json.dumps(b))" "$BASE" "$FAULT" |
    curl -fsS -X PUT "$MOCK/mock/config" -d @- >/dev/null
  t1=$(date +%s.%N)
  sleep $((FAULT_END - FAULT_AT))
  curl -fsS -X PUT "$MOCK/mock/config" -d "$BASE" >/dev/null
  t2=$(date +%s.%N)
  printf '{"kind":"%s","fault":%s,"k6_start_approx":%s,"applied":%s,"removed":%s}\n' "$KIND" "$FAULT" "$t0" "$t1" "$t2" > "$dir/fault.json"
}

VUS=${VUS:-800}   # hangs wait for the 5 s TTFT timeout until the breaker opens: rate x 0.5 x 5 s, with room

# one RUN: one measured run with the fault schedule; returns run.sh's exit code.
one() {
  local run=$1 parent=loadtest/results/fault/$KIND-r$RATE before sched rc=0 dir
  mkdir -p "$parent"
  PREV=$(ls -td "$parent"/run-* 2>/dev/null | head -1 || true)
  before=$(ledger)
  PREV=$PREV schedule "$parent" &
  sched=$!
  SCENARIO=fault LABEL="$KIND-r$RATE" RUN=$run TARGET=gateway MODE=unary RATE=$RATE WARMUP=$WARMUP DURATION=$DURATION \
    VUS=$VUS MAX_VUS=$((VUS * 2)) OK_STATUS=200 RECOVERY=30 EXTRA_K6_ENV="K6_CSV_TIME_FORMAT=unix_micro" \
    loadtest/run.sh >/dev/null || rc=$?
  wait $sched || true
  curl -fsS -X PUT "$MOCK/mock/config" -d "$BASE" >/dev/null   # healthy again whatever happened
  dir=$(ls -td "$parent"/run-* | head -1)
  sleep 20   # the metering consumer catches up before the ledger is read
  python3 -I - "$dir" "$before" "$(ledger)" "$PROM" <<'EOF2'
import json, sys, urllib.parse, urllib.request
d, before, after, prom = sys.argv[1:5]
json.dump({"before": [json.loads(l) for l in before.splitlines() if l.strip()],
           "after": [json.loads(l) for l in after.splitlines() if l.strip()]}, open(f"{d}/upstream_usage.json", "w"), indent=1)
m = json.load(open(f"{d}/manifest.json"))["time_range"]["grafana"]
q = urllib.parse.urlencode({"query": 'ALERTS{alertstate="firing"}', "start": m["from_ms"] / 1000, "end": m["to_ms"] / 1000 + 300, "step": 5})
json.dump(json.load(urllib.request.urlopen(f"{prom}/api/v1/query_range?{q}"))["data"]["result"], open(f"{d}/alerts.json", "w"))
EOF2
  [ $rc -eq 0 ] && python3 -I loadtest/phases.py "$dir" >/dev/null
  return $rc
}

for run in $(seq "$FIRST_RUN" "$RUNS"); do
  for attempt in 1 2; do
    rc=0
    one "$run" || rc=$?
    [ $rc -eq 0 ] && break
    [ $rc -eq 3 ] || { echo "fault: $KIND run $run failed (exit $rc)" >&2; exit $rc; }
    echo "fault: $KIND run $run void (attempt $attempt)" >&2
    [ $attempt -eq 2 ] && { echo "fault: $KIND run $run void twice, stopping" >&2; exit 3; }
  done
done
