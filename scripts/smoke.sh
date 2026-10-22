#!/usr/bin/env bash
# Phase 1 冒烟测试：需要 gateway(:8080) 和 mockllm(:9000) 已启动。
set -euo pipefail
GW=${GW:-http://localhost:8080}
MOCK=${MOCK:-http://localhost:9000}
BODY='{"model":"mock-chat","messages":[{"role":"user","content":"hello"}]}'

echo "== 1. models"
curl -fsS "$GW/v1/models"; echo

echo "== 2. non-stream (注意响应头 X-Request-ID / X-Gateway-Provider)"
curl -fsS -D - "$GW/v1/chat/completions" -H 'Content-Type: application/json' -d "$BODY"; echo

echo "== 3. stream (-N 关闭 curl 缓冲，应看到 chunk 逐个出现)"
curl -fsS -N "$GW/v1/chat/completions" -H 'Content-Type: application/json' \
  -d '{"model":"mock-chat","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"hello"}]}' | tail -n 6

echo "== 4. error format: unknown model -> 404"
curl -sS -o /dev/stdout -w ' [HTTP %{http_code}]\n' "$GW/v1/chat/completions" -d '{"model":"nope","messages":[{"role":"user","content":"x"}]}'

echo "== 5. client disconnect -> upstream canceled"
before=$(curl -fsS "$MOCK/mock/stats" | sed -E 's/.*"canceled":([0-9]+).*/\1/')
curl -fsS -X PUT "$MOCK/mock/config" -d '{"completion_tokens":500,"chunk_interval":"50ms"}' >/dev/null
curl -sS -N --max-time 1 "$GW/v1/chat/completions" -d '{"model":"mock-chat","stream":true,"messages":[{"role":"user","content":"long"}]}' >/dev/null || true
sleep 0.5
after=$(curl -fsS "$MOCK/mock/stats" | sed -E 's/.*"canceled":([0-9]+).*/\1/')
curl -fsS -X PUT "$MOCK/mock/config" -d '{"completion_tokens":50,"chunk_interval":"20ms"}' >/dev/null
echo "mock canceled: $before -> $after"
[ "$after" -gt "$before" ] && echo "OK: upstream saw the disconnect" || { echo "FAIL"; exit 1; }

echo "== 6. upstream failure -> 502 (fault injection)"
curl -fsS -X PUT "$MOCK/mock/config" -d '{"error_rate":1}' >/dev/null
curl -sS -o /dev/stdout -w ' [HTTP %{http_code}]\n' "$GW/v1/chat/completions" -d "$BODY"
curl -fsS -X PUT "$MOCK/mock/config" -d '{"error_rate":0}' >/dev/null
echo "all smoke checks done"
