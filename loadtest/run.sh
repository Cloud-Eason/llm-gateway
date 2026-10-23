#!/usr/bin/env bash
# One measured run (DESIGN.md §18): configure the mock, run k6 at a constant arrival rate, collect everything the report
# is generated from into loadtest/results/<SCENARIO>/<LABEL>/run-<RUN>-<time>/.
#
# Required: ADMIN_TOKEN (for gateway targets), SCENARIO, LABEL, RUN, TARGET (gateway|nginx|mock), MODE, RATE.
# Optional: WARMUP (30), DURATION (default max(120, 100000/RATE): n >= 100,000 so >= 1,000 samples lie above P99, §18.7),
#   VUS, MAX_VUS, TEMPERATURE, OK_STATUS, SCRIPT (k6/chat.js), MOCK_CONFIG / MOCK_B_CONFIG (JSON merged into the mocks'
#   runtime config), KEY_RPM / KEY_TPM (limits of the run's key), RECOVERY (seconds to keep sampling after k6 ends),
#   EXTRA_K6_ENV (space-separated NAME=value passed to k6).
set -euo pipefail
cd "$(dirname "$0")/.."

: "${SCENARIO:?}" "${LABEL:?}" "${RUN:?}" "${TARGET:?}" "${MODE:?}" "${RATE:?}"
WARMUP=${WARMUP:-30}
DURATION=${DURATION:-$(python3 -c "import math; print(max(120, math.ceil(100000 / $RATE)))")}
RECOVERY=${RECOVERY:-0}
SCRIPT=${SCRIPT:-k6/chat.js}
ADMIN=${ADMIN:-http://localhost:8081}
MOCK=${MOCK:-http://localhost:9000}
MOCK_B=${MOCK_B:-http://localhost:9001}
PROM=${PROM:-http://localhost:9090}
METERING=${METERING:-http://localhost:9101}
COMPOSE=(docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.loadtest.yml)

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
DIR=loadtest/results/$SCENARIO/$LABEL/run-$RUN-$STAMP
mkdir -p "$DIR"
log() { echo "[$(date -u +%T)] $*" | tee -a "$DIR/run.log" >&2; }

json() { python3 -I -c "import json,sys; d=json.load(sys.stdin); print($1)"; }
admin() { curl -fsS -X "$1" "$ADMIN$2" -H "Authorization: Bearer ${ADMIN_TOKEN:?}" -H "X-Admin-Actor: loadtest" \
  -H 'Content-Type: application/json' ${3:+-d "$3"}; }

case "$TARGET" in
  gateway) BASE_URL=http://gateway:8080 MODEL=${MODEL:-mock-chat} ;;
  nginx)   BASE_URL=http://nginx:8088 MODEL=${MODEL:-mock-chat} ;;
  mock)    BASE_URL=http://mockllm:9000 MODEL=${MODEL:-mock-1} ;;
  *) echo "unknown TARGET $TARGET" >&2; exit 2 ;;
esac

# The run's own tenant and key: its usage_daily rows are this run's requests only (metering check below).
TENANT_ID="" API_KEY=mock
if [ "$TARGET" != mock ]; then
  TENANT_ID=$(admin POST /admin/tenants "{\"name\":\"lt-$SCENARIO-$LABEL-$RUN-$STAMP\"}" | json 'd["tenant"]["id"]')
  API_KEY=$(admin POST /admin/keys "{\"tenant_id\":\"$TENANT_ID\",\"name\":\"loadtest\",\"allowed_models\":[\"*\"],\"rpm_limit\":${KEY_RPM:-10000000},\"tpm_limit\":${KEY_TPM:-2000000000}}" | json 'd["api_key"]')
fi

# Mock configuration: reset to the scenario's, so a previous run's faults never leak into this one.
BASE_MOCK='{"latency":"50ms","jitter":"0s","ttft":"200ms","chunk_interval":"20ms","completion_tokens":50,"error_rate":0,"rate_limit_rate":0,"hang_rate":0}'
apply_mock() { # apply_mock URL OVERRIDES
  python3 -I -c "import json,sys; b=json.loads(sys.argv[1]); b.update(json.loads(sys.argv[2] or '{}')); print(json.dumps(b))" "$BASE_MOCK" "$2" |
    curl -fsS -X PUT "$1/mock/config" -d @- >/dev/null
}
apply_mock "$MOCK" "${MOCK_CONFIG:-}"
apply_mock "$MOCK_B" "${MOCK_B_CONFIG:-}"

# Manifest (§18.5).
python3 -I - "$DIR/manifest.json" <<EOF
import json, subprocess, sys
def sh(*cmd):
    try: return subprocess.run(cmd, capture_output=True, text=True, check=True).stdout.strip()
    except Exception as e: return f"error: {e}"
containers = {}
for name in sh("docker", "ps", "--format", "{{.Names}}").splitlines():
    if not name.startswith("llm-gateway-"): continue
    info = json.loads(sh("docker", "inspect", name))[0]
    hc = info["HostConfig"]
    containers[name] = {"image": info["Config"]["Image"], "cpuset": hc.get("CpusetCpus"), "memory_limit_bytes": hc.get("Memory"),
        "env_overrides": sorted(e for e in info["Config"]["Env"] if e.startswith("GATEWAY_"))}
cpu = next((l.split(":", 1)[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name")), "")
manifest = {
    "scenario": "$SCENARIO", "label": "$LABEL", "run": int("$RUN"), "stamp": "$STAMP",
    "target": "$TARGET", "mode": "$MODE", "rate": float("$RATE"), "warmup_s": int("$WARMUP"), "duration_s": int("$DURATION"),
    "temperature": "${TEMPERATURE:-}", "ok_status": "${OK_STATUS:-200}", "script": "$SCRIPT", "extra_k6_env": "${EXTRA_K6_ENV:-}",
    "key_limits": {"rpm": "${KEY_RPM:-}", "tpm": "${KEY_TPM:-}"}, "tenant_id": "$TENANT_ID",
    "git": {"commit": sh("git", "rev-parse", "HEAD"), "dirty": bool(sh("git", "status", "--porcelain", "--untracked-files=no"))},
    "versions": {"docker": sh("docker", "version", "--format", "{{.Server.Version}}"), "kernel": sh("uname", "-r")},
    "host": {"cpu": cpu, "nproc": int(sh("nproc")), "docker_cpus": sh("docker", "info", "--format", "{{.NCPU}}"),
             "docker_memory_bytes": sh("docker", "info", "--format", "{{.MemTotal}}")},
    "mock": json.loads(sh("curl", "-fsS", "$MOCK/mock/config")), "mock_b": json.loads(sh("curl", "-fsS", "$MOCK_B/mock/config")),
    "containers": containers,
}
json.dump(manifest, open(sys.argv[1], "w"), indent=2)
EOF

# Per-container CPU and memory, sampled while k6 runs (docker stats takes about a second per sample; it runs outside
# the pinned cores' containers but does use the VM's CPU, which the report notes).
( while :; do
    ts=$(date +%s.%N)
    docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' | sed "s/^/$ts,/"
    sleep 2
  done ) > "$DIR/stats.csv" 2>/dev/null &
SAMPLER=$!
trap 'kill $SAMPLER 2>/dev/null || true' EXIT

log "k6: $SCENARIO/$LABEL run $RUN, $TARGET $MODE at $RATE/s, warm-up ${WARMUP}s, measure ${DURATION}s"
K6_ENV=(-e BASE_URL="$BASE_URL" -e API_KEY="$API_KEY" -e MODEL="$MODEL" -e MODE="$MODE" -e RATE="$RATE"
  -e WARMUP="$WARMUP" -e DURATION="$DURATION" -e TEMPERATURE="${TEMPERATURE:-}" -e OK_STATUS="${OK_STATUS:-200}")
[ -n "${VUS:-}" ] && K6_ENV+=(-e VUS="$VUS")
[ -n "${MAX_VUS:-}" ] && K6_ENV+=(-e MAX_VUS="$MAX_VUS")
for kv in ${EXTRA_K6_ENV:-}; do K6_ENV+=(-e "$kv"); done
T0=$(date +%s.%N)
"${COMPOSE[@]}" run --rm --no-deps --user "$(id -u):$(id -g)" "${K6_ENV[@]}" k6 run --quiet \
  --summary-export "/$DIR/k6-summary.json" --out "csv=/$DIR/requests.csv" "/loadtest/$SCRIPT" \
  > "$DIR/k6.log" 2>&1 || { log "k6 failed, see $DIR/k6.log"; exit 1; }
T1=$(date +%s.%N)
[ "$RECOVERY" -gt 0 ] && { log "sampling ${RECOVERY}s of recovery"; sleep "$RECOVERY"; }
kill $SAMPLER 2>/dev/null || true
gzip -f "$DIR/requests.csv"

# Prometheus over the measured window, padded 5s at the start for k6's container start-up (wall clock, §18.5).
python3 -I - "$DIR/prometheus.json" "$PROM" "$T0" "$T1" "$WARMUP" "$DURATION" "$RECOVERY" <<'EOF'
import json, sys, urllib.parse, urllib.request
out, prom, t0, t1, warmup, duration, recovery = sys.argv[1], sys.argv[2], float(sys.argv[3]), float(sys.argv[4]), int(sys.argv[5]), int(sys.argv[6]), int(sys.argv[7])
start, end = t0 + warmup + 5, t0 + warmup + duration
w = f"{int(end - start)}s"
def q(expr, at=end):
    url = f"{prom}/api/v1/query?" + urllib.parse.urlencode({"query": expr, "time": at})
    return json.load(urllib.request.urlopen(url))["data"]["result"]
def qr(expr, step=5):
    url = f"{prom}/api/v1/query_range?" + urllib.parse.urlencode({"query": expr, "start": t0 - 30, "end": t1 + recovery + 5, "step": step})
    return json.load(urllib.request.urlopen(url))["data"]["result"]
inst = {
    "processing_buckets": 'sum by (le, stream) (increase(gateway_processing_seconds_bucket[%s]))' % w,
    "processing_count": 'sum by (stream) (increase(gateway_processing_seconds_count[%s]))' % w,
    "processing_quantiles": {str(p): q('histogram_quantile(%s, sum by (le, stream) (increase(gateway_processing_seconds_bucket[%s])))' % (p, w)) for p in (0.5, 0.9, 0.95, 0.99, 0.999)},
    "requests_by_status": 'sum by (status, cache_hit, provider) (increase(llm_requests_total[%s]))' % w,
    "metering_events": 'sum by (result) (increase(gateway_metering_events_total[%s]))' % w,
    "metering_stalls": 'sum(increase(gateway_metering_stalls_total[%s]))' % w,
    "upstream_attempts": 'sum by (provider, outcome) (increase(llm_upstream_attempts_total[%s]))' % w,
    "fallbacks": 'sum by (from, to) (increase(llm_fallback_total[%s]))' % w,
    "cache_lookups": 'sum by (layer, result) (increase(llm_cache_lookups_total[%s]))' % w,
    "ratelimit_rejections": 'sum by (dimension) (increase(llm_ratelimit_rejections_total[%s]))' % w,
}
res = {"window": {"start": start, "end": end, "seconds": end - start}}
for k, v in inst.items():
    res[k] = v if isinstance(v, dict) else q(v)
series = {
    "goroutines": 'go_goroutines{job="gateway"}', "heap_inuse_bytes": 'go_memstats_heap_inuse_bytes{job="gateway"}',
    "rss_bytes": 'process_resident_memory_bytes{job="gateway"}', "open_fds": 'process_open_fds{job="gateway"}',
    "inflight": 'gateway_inflight_requests', "breaker_state": 'llm_circuit_breaker_state',
    "consumer_lag": 'metering_consumer_lag', "request_rate": 'sum by (status) (rate(llm_requests_total[15s]))',
}
res["series"] = {k: qr(v) for k, v in series.items()}
json.dump(res, open(out, "w"))
EOF

# Metering exactness (§18.5): once the consumer has caught up, the run's tenant holds exactly the requests k6 completed
# (minus 429s, which are rejected before routing and not metered).
if [ "$TARGET" != mock ]; then
  for _ in $(seq 120); do
    lag=$(curl -fsS "$METERING/metrics" | awk '$1=="metering_consumer_lag"{print $2}')
    [ "${lag:-1}" = 0 ] && break
    sleep 1
  done
  sleep 20   # the lag gauge refreshes every 15s
  python3 -I - "$DIR" "$TENANT_ID" "$ADMIN" "$ADMIN_TOKEN" <<'EOF'
import json, sys, urllib.request
d, tenant, admin, token = sys.argv[1:5]
s = json.load(open(f"{d}/k6-summary.json"))["metrics"]
sent = s["http_reqs"]["count"]
rejected = s.get("http_reqs{status:429}", {}).get("count", 0)
req = urllib.request.Request(f"{admin}/admin/usage?tenant_id={tenant}", headers={"Authorization": f"Bearer {token}"})
rows = json.load(urllib.request.urlopen(req))["data"]
counted = sum(r["request_count"] for r in rows)
check = {"k6_requests": sent, "k6_429": rejected, "expected": sent - rejected, "usage_daily": counted, "exact": counted == sent - rejected}
json.dump(check, open(f"{d}/metering.json", "w"))
print(json.dumps(check))
EOF
fi
log "done: $DIR"
echo "$DIR"
