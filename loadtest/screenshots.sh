#!/usr/bin/env bash
# Grafana screenshots of the load tests (DESIGN.md §18.8), rendered after the runs from the stored Prometheus data.
# For each scenario the run with the median P99 is shown, over the absolute time range in its manifest
# (time_range.grafana, epoch ms on the VM's wall clock): never a relative range, since the VM's clock may differ from
# the browser's. Writes docs/loadtest/<scenario>-<label>-<panel>.png.
#
# Usage: loadtest/screenshots.sh   (starts the renderer and recreates Grafana with rendering on; stops it at the end)
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE=(docker compose --progress quiet -f deploy/docker-compose.yml -f deploy/docker-compose.loadtest.yml --profile obs --profile render)
GRAFANA=http://localhost:3000
OUT=docs/loadtest
mkdir -p "$OUT"

GF_RENDERING_SERVER_URL=http://renderer:8081/render GF_RENDERING_CALLBACK_URL=http://grafana:3000/ \
  "${COMPOSE[@]}" up -d --wait renderer grafana
trap '"${COMPOSE[@]}" stop renderer >/dev/null; "${COMPOSE[@]}" up -d grafana >/dev/null' EXIT
for _ in $(seq 60); do curl -fsS "$GRAFANA/api/health" >/dev/null 2>&1 && break; sleep 1; done

# median_run SCENARIO LABEL: the run directory whose measured P99 is the median of the label's runs.
median_run() {
  python3 -I - "$1" "$2" <<'EOF'
import glob, json, sys
runs = []
for d in glob.glob(f"loadtest/results/{sys.argv[1]}/{sys.argv[2]}/run-*"):
    if d.endswith("-invalid"):
        continue
    p99 = json.load(open(f"{d}/k6-summary.json"))["metrics"]["http_req_duration{phase:measure}"]["p(99)"]
    runs.append((p99, d))
runs.sort()
print(runs[len(runs) // 2][1])
EOF
}

# shoot SCENARIO LABEL PANEL...: renders each panel over the median run's range.
shoot() {
  local scenario=$1 label=$2 dir range
  shift 2
  dir=$(median_run "$scenario" "$label")
  range=$(python3 -I -c "import json,sys; g=json.load(open(sys.argv[1]))['time_range']['grafana']; print(f\"from={g['from_ms']}&to={g['to_ms']}\")" "$dir/manifest.json")
  for panel in "$@"; do
    curl -fsS -o "$OUT/$scenario-$label-$panel.png" \
      "$GRAFANA/render/d-solo/llm-gateway/llm-gateway?orgId=1&panelId=$panel&$range&width=1000&height=400&tz=UTC"
    echo "$OUT/$scenario-$label-$panel.png  ($dir)"
  done
}

# Panels: 2 requests/s, 5 in flight, 6 end-to-end latency, 7 TTFT, 8 processing time, 9 goroutines, 15 cache hit ratio,
# 16 cache lookups, 19 embedding latency, 22 breaker state, 23 fallbacks, 26 upstream attempts, 28 rate-limit rejections.
shoot baseline unary-gateway-r450 2 6 8 9
shoot baseline stream-gateway-r100 6 7 8
shoot streams gateway-r50 5 9 6
shoot fault error-r150 2 22 23 26
shoot multi rpm 2 28
shoot multi tpm 2 28
shoot cache zipf1.0 15 16 19
