#!/usr/bin/env bash
# End-to-end metering check (DESIGN.md §17.8). Disruptive — it pauses Kafka and restarts the gateway — so it is not part
# of `make smoke`. Requires the stack with the metering profile and ADMIN_TOKEN:
#   export ADMIN_TOKEN=$(openssl rand -hex 32); make up PROFILES=metering; make metering-e2e
#
# 1. Requests are counted in usage_daily exactly once.
# 2. Kafka hangs (docker pause) while requests keep arriving; the gateway gets SIGTERM with those events still in memory.
#    They must be spooled on shutdown and counted exactly once after Kafka and the gateway are back.
set -euo pipefail
GW=${GW:-http://localhost:8080}
ADMIN=${ADMIN:-http://localhost:8081}
COMPOSE=(docker compose -f deploy/docker-compose.yml)
: "${ADMIN_TOKEN:?ADMIN_TOKEN must be set}"

json() { python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"; }
admin() { # admin METHOD PATH [BODY]
  curl -fsS -X "$1" "$ADMIN$2" -H "Authorization: Bearer $ADMIN_TOKEN" -H "X-Admin-Actor: metering-e2e" \
    -H 'Content-Type: application/json' ${3:+-d "$3"}
}
check() { # check NAME GOT WANT
  if [ "$2" = "$3" ]; then echo "OK   $1"; else echo "FAIL $1: got $2, want $3"; exit 1; fi
}
counted() { admin GET "/admin/usage?key_id=$KEY_ID" | json 'sum(r["request_count"] for r in d["data"])'; }
wait_counted() { # wait_counted WANT TIMEOUT_SECONDS
  local deadline=$(( $(date +%s) + $2 ))
  until [ "$(counted)" -ge "$1" ]; do
    [ "$(date +%s)" -gt "$deadline" ] && { echo "FAIL only $(counted) of $1 requests counted after $2s"; exit 1; }
    sleep 1
  done
}
send() { # send N LABEL: N distinct requests (no temperature, so no cache), each must succeed
  for i in $(seq "$1"); do
    got=$(curl -sS -o /dev/null -w '%{http_code}' "${AUTH[@]}" "$GW/v1/chat/completions" \
      -d "{\"model\":\"mock-chat\",\"messages\":[{\"role\":\"user\",\"content\":\"$2 $i $(date +%s%N)\"}]}")
    [ "$got" = 200 ] || { echo "FAIL request $2 $i: $got"; exit 1; }
  done
}
gateway_running() { docker inspect -f '{{.State.Running}}' "$("${COMPOSE[@]}" ps -aq gateway)"; }

curl -fsS "${METERING:-http://localhost:9101}/healthz" >/dev/null || { echo "metering is not running: make up PROFILES=metering"; exit 1; }
TENANT=$(admin POST /admin/tenants "{\"name\":\"metering-e2e-$(date +%s%N)\"}" | json 'd["tenant"]["id"]')
KEY=$(admin POST /admin/keys "{\"tenant_id\":\"$TENANT\",\"name\":\"e2e\",\"allowed_models\":[\"*\"],\"rpm_limit\":6000,\"tpm_limit\":10000000}")
KEY_ID=$(echo "$KEY" | json 'd["key"]["id"]')
AUTH=(-H "Authorization: Bearer $(echo "$KEY" | json 'd["api_key"]')" -H 'Content-Type: application/json')

echo "== 1. Requests are counted once"
send 20 normal
wait_counted 20 60
sleep 3
check "requests in usage_daily" "$(counted)" 20
check "last_used_at is set" "$(admin GET "/admin/keys/$KEY_ID" | json 'd["key"]["last_used_at"] is not None')" True

echo "== 2. Kafka hangs, then the gateway gets SIGTERM with events still in memory"
"${COMPOSE[@]}" pause kafka
trap '"${COMPOSE[@]}" unpause kafka >/dev/null 2>&1 || true' EXIT
start=$(date +%s%N)
send 30 outage
echo "OK   30 requests served during the Kafka outage in $(( ($(date +%s%N) - start) / 1000000 ))ms (publishing never blocks)"
"${COMPOSE[@]}" kill -s SIGTERM gateway >/dev/null
deadline=$(( $(date +%s) + 60 ))
while [ "$(gateway_running)" = true ]; do
  [ "$(date +%s)" -gt "$deadline" ] && { echo "FAIL gateway still running 60s after SIGTERM"; exit 1; }
  sleep 1
done
check "shutdown spooled the events Kafka did not take" \
  "$("${COMPOSE[@]}" logs --no-color --since 5m gateway | grep -c 'spooling the rest' | awk '{print ($1 > 0) ? "yes" : "no"}')" yes
check "nothing was dropped" "$("${COMPOSE[@]}" logs --no-color --since 5m gateway | grep -c 'usage event dropped' || true)" 0

echo "== 3. Kafka and the gateway come back; the spooled events are counted once"
"${COMPOSE[@]}" unpause kafka
trap - EXIT
"${COMPOSE[@]}" start gateway >/dev/null
until curl -fsS "$GW/readyz" >/dev/null 2>&1; do sleep 1; done
wait_counted 50 120
sleep 5   # anything counted twice would show up now
check "requests in usage_daily after the outage" "$(counted)" 50
check "upstream ledger has the attempts" "$(admin GET "/admin/usage/upstream" | json 'sum(r["attempts"] for r in d["data"]) > 0')" True
echo "metering end-to-end checks passed"
