#!/usr/bin/env bash
# Cache hit-rate replay (DESIGN.md §18.7 scenario 5, §16.11): two gateway instances behind Nginx, each with an embedding
# cap of 4 (8 divided by 2), TEI on fewer cores than in Phase 6 (§18.2: gateway-1 on core 1, TEI on cores 2-3, gateway-2
# on core 3 with the dependencies).
#
#   loadtest/replay.sh capacity   bring the replay stack up and re-measure TEI's capacity at the total cap of 8
#                                 (tools/cachereplay -mode budget) into loadtest/results/cache/tei-capacity/
#   RATE=n loadtest/replay.sh run uniform, Zipf s=1.0 and Zipf s=1.2, RUNS times each, from an empty cache every run
#   loadtest/replay.sh restore    back to the single-instance stack without TEI; restarts Prometheus
#
# ADMIN_TOKEN required. PARAPHRASE (default 0.5): probability that a request is a paraphrase rather than the question.
set -euo pipefail
cd "$(dirname "$0")/.."

: "${ADMIN_TOKEN:?}"
COMPOSE=(docker compose --progress quiet -f deploy/docker-compose.yml -f deploy/docker-compose.loadtest.yml --profile metering --profile obs)
export METERING_BROKERS=kafka:9092

# up starts TEI and waits until its model is loaded (it has no healthcheck), then the two gateways, then Nginx without
# its optional dependency gateway-3 (compose would start it with the multi profile).
up() {
  export EMBEDDING_URL=http://embedding:80 RATELIMIT_INSTANCES=2 EMBED_MAX_IN_FLIGHT=4 MEM_GATEWAY=384m NGINX_CONF=nginx-2.conf \
    CPUSET_GATEWAY=1 CPUSET_GATEWAY_2=3 CPUSET_TEI=2-3
  "${COMPOSE[@]}" --profile embedding up -d embedding
  for _ in $(seq 300); do curl -fsS http://localhost:8090/health >/dev/null 2>&1 && break; sleep 1; done
  curl -fsS http://localhost:8090/health >/dev/null
  "${COMPOSE[@]}" --profile multi --profile embedding up -d --wait --no-deps gateway gateway-2
  "${COMPOSE[@]}" --profile multi up -d --wait --no-deps nginx
}

# flush empties the response cache (exact entries and semantic documents); the RediSearch index is not a key and stays.
flush() {
  docker exec llm-gateway-redis-cache-1 sh -c 'redis-cli --scan | xargs -r -n 500 redis-cli UNLINK >/dev/null'
}

case "${1:-}" in
  capacity)
    up
    out=loadtest/results/cache/tei-capacity
    mkdir -p "$out"
    go run ./tools/cachereplay -mode budget -caps 8 -rates "${CAP_RATES:-10,20,30,40,50,60}" -requests "${CAP_REQUESTS:-1000}" -out "$out"
    ;;
  run)
    : "${RATE:?}"
    up
    for run in $(seq "${FIRST_RUN:-1}" "${RUNS:-3}"); do
      for dist in uniform:0 zipf1.0:1.0 zipf1.2:1.2; do
        for attempt in 1 2; do
          flush
          rc=0
          SCENARIO=cache LABEL="${dist%%:*}" RUN=$run TARGET=nginx MODE=unary RATE=$RATE WARMUP=0 SCRIPT=k6/replay.js \
            TENANT_SEMANTIC=1 VUS=$((RATE * 2)) MAX_VUS=$((RATE * 8)) \
            EXTRA_K6_ENV="ZIPF_S=${dist#*:} PARAPHRASE=${PARAPHRASE:-0.5} SEED=$run K6_CSV_TIME_FORMAT=unix_micro" \
            loadtest/run.sh >/dev/null || rc=$?
          [ $rc -eq 0 ] && break
          [ $rc -eq 3 ] || { echo "replay: $dist run $run failed (exit $rc)" >&2; exit $rc; }
          echo "replay: $dist run $run void (attempt $attempt)" >&2
          [ $attempt -eq 2 ] && { echo "replay: $dist run $run void twice, stopping" >&2; exit 3; }
        done
      done
    done
    ;;
  restore)
    "${COMPOSE[@]}" --profile multi --profile embedding stop gateway-2 nginx embedding
    "${COMPOSE[@]}" --profile multi --profile embedding rm -f gateway-2 nginx embedding
    "${COMPOSE[@]}" up -d --wait gateway
    "${COMPOSE[@]}" restart prometheus   # drop the removed instance's discovery target (DESIGN.md §12 item 17)
    ;;
  *) echo "usage: loadtest/replay.sh capacity | run | restore" >&2; exit 2 ;;
esac
