#!/usr/bin/env bash
# Multi-instance rate-limiting accuracy (DESIGN.md §18.7 scenario 3): three gateway instances behind Nginx with
# ratelimit.instances 3. Part rpm: one key with RPM 600 driven at 100 requests/s for 3 minutes. Part tpm: one key with a
# TPM limit and token-heavy requests (PROMPT_WORDS words, max_tokens MAX_TOKENS) at the same rate. No warm-up: the
# bound counts from the first request. Writes per_instance.json (requests by instance and status) next to run.sh's
# files. Brings the multi-instance stack up first and the single-instance stack back at the end, restarting Prometheus.
#
# Usage: PART=rpm|tpm loadtest/multi.sh   (ADMIN_TOKEN required; RUNS default 3, FIRST_RUN 1; KEEP_STACK=1 skips the
#   restore, for running both parts back to back)
set -euo pipefail
cd "$(dirname "$0")/.."

: "${PART:?}" "${ADMIN_TOKEN:?}"
RUNS=${RUNS:-3}
FIRST_RUN=${FIRST_RUN:-1}
RATE=${RATE:-100} DURATION=${DURATION:-180}
PROM=http://localhost:9090
COMPOSE=(docker compose --progress quiet -f deploy/docker-compose.yml -f deploy/docker-compose.loadtest.yml --profile metering --profile obs)
export METERING_BROKERS=kafka:9092

RATELIMIT_INSTANCES=3 MEM_GATEWAY=384m "${COMPOSE[@]}" --profile multi up -d --wait gateway gateway-2 gateway-3 nginx >/dev/null
restore() {
  [ "${KEEP_STACK:-}" = 1 ] && return
  "${COMPOSE[@]}" --profile multi stop gateway-2 gateway-3 nginx >/dev/null
  "${COMPOSE[@]}" --profile multi rm -f gateway-2 gateway-3 nginx >/dev/null
  RATELIMIT_INSTANCES=1 "${COMPOSE[@]}" up -d --wait gateway >/dev/null
  # Prometheus keeps a DNS-discovered target after its name stops resolving: without a restart the removed instances
  # stay as down targets and raise GatewayDown (DESIGN.md §12 item 17).
  "${COMPOSE[@]}" restart prometheus >/dev/null
}
trap restore EXIT

case "$PART" in
  rpm) LIMITS=(KEY_RPM=600) K6_EXTRA="" ;;
  tpm) LIMITS=(KEY_TPM="${TPM:-60000}") K6_EXTRA="PROMPT_WORDS=${PROMPT_WORDS:-400} MAX_TOKENS=${MAX_TOKENS:-100}" ;;
  *) echo "unknown PART $PART" >&2; exit 2 ;;
esac

for run in $(seq "$FIRST_RUN" "$RUNS"); do
  for attempt in 1 2; do
    rc=0
    env "${LIMITS[@]}" SCENARIO=multi LABEL="$PART" RUN=$run TARGET=nginx MODE=unary RATE=$RATE WARMUP=0 DURATION=$DURATION \
      VUS=60 MAX_VUS=200 OK_STATUS=200,429 EXTRA_K6_ENV="K6_CSV_TIME_FORMAT=unix_micro $K6_EXTRA" \
      loadtest/run.sh >/dev/null || rc=$?
    dir=$(ls -td loadtest/results/multi/"$PART"/run-* | head -1)
    python3 -I - "$dir" "$PROM" <<'EOF'
import json, sys, urllib.parse, urllib.request
d, prom = sys.argv[1:3]
w = json.load(open(f"{d}/manifest.json"))["time_range"]["k6"]
secs = int((w["to_ms"] - w["from_ms"]) / 1000) + 10
q = urllib.parse.urlencode({"query": 'sum by (instance, status) (increase(llm_requests_total[%ds]))' % secs, "time": w["to_ms"] / 1000 + 10})
json.dump(json.load(urllib.request.urlopen(f"{prom}/api/v1/query?{q}"))["data"]["result"], open(f"{d}/per_instance.json", "w"), indent=1)
EOF
    [ $rc -eq 0 ] && break
    [ $rc -eq 3 ] || { echo "multi: $PART run $run failed (exit $rc)" >&2; exit $rc; }
    echo "multi: $PART run $run void (attempt $attempt)" >&2
    [ $attempt -eq 2 ] && { echo "multi: $PART run $run void twice, stopping" >&2; exit 3; }
  done
done
