#!/usr/bin/env bash
# Reproduce the stall of DESIGN.md §12 item 16: the sequence that preceded it, CYCLES times — a streaming ramp to 200/s
# (as the streaming knee search), run.sh's metering checks (about 30-60 s without traffic), then unary requests at
# 150/s (as the first baseline run). After each cycle: gateway_metering_stalls_total and the gateway's stall log lines.
# Results go to loadtest/results/_repro/ (not read by the report).
#
# Usage: loadtest/stallrepro.sh   (ADMIN_TOKEN required; CYCLES default 3)
set -euo pipefail
cd "$(dirname "$0")/.."

: "${ADMIN_TOKEN:?}"
out=loadtest/results/_repro
mkdir -p "$out"
stalls() { curl -fsS http://localhost:8080/metrics | awk '$1=="gateway_metering_stalls_total"{print $2}'; }
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
for c in $(seq "${CYCLES:-3}"); do
  before=$(stalls)
  MEM_K6=1536m SCENARIO=_repro LABEL=ramp RUN=$c TARGET=gateway MODE=stream RATE=25 WARMUP=0 DURATION=140 VUS=400 MAX_VUS=1000 \
    SCRIPT=k6/knee.js EXTRA_K6_ENV="STAGES=50,100,150,200 RAMP=5 HOLD=30" loadtest/run.sh >/dev/null
  SCENARIO=_repro LABEL=after-idle RUN=$c TARGET=gateway MODE=unary RATE=150 WARMUP=0 DURATION=60 VUS=60 MAX_VUS=120 \
    loadtest/run.sh >/dev/null
  echo "cycle $c: stalls $before -> $(stalls)" | tee -a "$out/cycles.txt"
done
docker logs --since "$since" llm-gateway-gateway-1 2>&1 | grep 'has not acknowledged' > "$out/stall-log.jsonl" || true
echo "stall log lines: $(wc -l < "$out/stall-log.jsonl")" | tee -a "$out/cycles.txt"
