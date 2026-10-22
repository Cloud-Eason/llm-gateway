#!/usr/bin/env bash
# 冒烟测试：需要网关（业务 :8080、Admin :8081）和 mockllm 已启动，且设置了 ADMIN_TOKEN。
#   export ADMIN_TOKEN=$(openssl rand -hex 32); make up; make smoke
set -euo pipefail
GW=${GW:-http://localhost:8080}
ADMIN=${ADMIN:-http://localhost:8081}
MOCK=${MOCK:-http://localhost:9000}
MOCK_B=${MOCK_B:-http://localhost:9001}
: "${ADMIN_TOKEN:?ADMIN_TOKEN must be set}"

json() { python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"; }
admin() { # admin METHOD PATH [BODY]
  curl -fsS -X "$1" "$ADMIN$2" -H "Authorization: Bearer $ADMIN_TOKEN" -H "X-Admin-Actor: smoke" \
    -H 'Content-Type: application/json' ${3:+-d "$3"}
}
code() { curl -sS -o /dev/null -w '%{http_code}' "$@"; }
check() { # check NAME GOT WANT
  if [ "$2" = "$3" ]; then echo "OK   $1"; else echo "FAIL $1: got $2, want $3"; exit 1; fi
}

echo "== 0. 通过 Admin API 准备租户和 key"
TENANT=$(admin POST /admin/tenants "{\"name\":\"smoke-$(date +%s%N)\"}" | json 'd["tenant"]["id"]')
KEY=$(admin POST /admin/keys "{\"tenant_id\":\"$TENANT\",\"name\":\"smoke\",\"allowed_models\":[\"*\"],\"rpm_limit\":600,\"tpm_limit\":1000000}")
KEY_ID=$(echo "$KEY" | json 'd["key"]["id"]')
API_KEY=$(echo "$KEY" | json 'd["api_key"]')
LIMITED=$(admin POST /admin/keys "{\"tenant_id\":\"$TENANT\",\"name\":\"limited\",\"allowed_models\":[\"not-deployed-yet\"],\"rpm_limit\":1,\"tpm_limit\":1}" | json 'd["api_key"]')
echo "tenant=$TENANT key=$(echo "$KEY" | json 'd["key"]["key_prefix"]')…"
AUTH=(-H "Authorization: Bearer $API_KEY" -H 'Content-Type: application/json')
BODY='{"model":"mock-chat","messages":[{"role":"user","content":"hello"}]}'

echo "== 1. 认证与权限"
check "no key -> 401" "$(code "$GW/v1/models")" 401
check "unknown key -> 401" "$(code -H "Authorization: Bearer sk-gw-$(printf '0%.0s' {1..43})" "$GW/v1/models")" 401
check "limited key on mock-chat -> 403" "$(code -H "Authorization: Bearer $LIMITED" "$GW/v1/chat/completions" -d "$BODY")" 403
check "limited key sees no models" "$(curl -fsS -H "Authorization: Bearer $LIMITED" "$GW/v1/models" | json 'len(d["data"])')" 0
check "full key sees mock-chat" "$(curl -fsS "${AUTH[@]}" "$GW/v1/models" | json '"mock-chat" in [m["id"] for m in d["data"]]')" True

echo "== 2. non-stream"
check "non-stream -> 200" "$(code "${AUTH[@]}" "$GW/v1/chat/completions" -d "$BODY")" 200

echo "== 3. stream（逐 chunk 输出，以 [DONE] 结束）"
check "stream ends with [DONE]" "$(curl -fsS -N "${AUTH[@]}" "$GW/v1/chat/completions" \
  -d '{"model":"mock-chat","stream":true,"messages":[{"role":"user","content":"hello"}]}' | grep -c '^data: \[DONE\]')" 1

echo "== 4. unknown model -> 404"
check "unknown model" "$(code "${AUTH[@]}" "$GW/v1/chat/completions" -d '{"model":"nope","messages":[{"role":"user","content":"x"}]}')" 404

echo "== 5. client disconnect -> upstream canceled"
before=$(curl -fsS "$MOCK/mock/stats" | json 'd["canceled"]')
curl -fsS -X PUT "$MOCK/mock/config" -d '{"completion_tokens":500,"chunk_interval":"50ms"}' >/dev/null
curl -sS -N --max-time 1 "${AUTH[@]}" "$GW/v1/chat/completions" -d '{"model":"mock-chat","stream":true,"messages":[{"role":"user","content":"long"}]}' >/dev/null || true
sleep 0.5
after=$(curl -fsS "$MOCK/mock/stats" | json 'd["canceled"]')
curl -fsS -X PUT "$MOCK/mock/config" -d '{"completion_tokens":50,"chunk_interval":"20ms"}' >/dev/null
check "mock saw the disconnect ($before -> $after)" "$([ "$after" -gt "$before" ] && echo yes)" yes

echo "== 6. 容错：fallback、换 key、全部失败"
curl -fsS -X PUT "$MOCK/mock/config" -d '{"error_rate":1}' >/dev/null
HDRS=$(curl -sS -D - -o /dev/null "${AUTH[@]}" "$GW/v1/chat/completions" -d "$BODY" | tr -d '\r')
check "primary 100% errors -> served by fallback" "$(echo "$HDRS" | head -1 | awk '{print $2}')" 200
check "X-Gateway-Fallback" "$(echo "$HDRS" | grep -i '^x-gateway-fallback' | awk '{print $2}')" 1
check "X-Gateway-Provider" "$(echo "$HDRS" | grep -i '^x-gateway-provider' | awk '{print $2}')" mock-b
echo "     （完整的尝试记录见网关访问日志的 upstream_attempts 字段）"
curl -fsS -X PUT "$MOCK_B/mock/config" -d '{"error_rate":1}' >/dev/null
check "all upstreams fail -> 502" "$(code "${AUTH[@]}" "$GW/v1/chat/completions" -d "$BODY")" 502
curl -fsS -X PUT "$MOCK/mock/config" -d '{"error_rate":0}' >/dev/null
curl -fsS -X PUT "$MOCK_B/mock/config" -d '{"error_rate":0}' >/dev/null

before=$(curl -fsS "$MOCK/mock/stats" | json 'd["by_key"].get("mock-key-0", 0)')
curl -fsS -X PUT "$MOCK/mock/config" -d '{"rate_limit_keys":["mock-key-0"]}' >/dev/null
for i in 1 2 3 4; do
  check "key m0 rate limited, request $i served by key m1 (no fallback)" \
    "$(curl -sS -D - -o /dev/null "${AUTH[@]}" "$GW/v1/chat/completions" -d "$BODY" | tr -d '\r' | grep -ci '^x-gateway-provider: mock$')" 1
done
after=$(curl -fsS "$MOCK/mock/stats" | json 'd["by_key"].get("mock-key-0", 0)')
check "rate-limited key tried at most once, then cooled down ($before -> $after)" "$([ $((after - before)) -le 1 ] && echo yes)" yes
curl -fsS -X PUT "$MOCK/mock/config" -d '{"rate_limit_keys":[]}' >/dev/null

echo "== 7. 限流：RPM 打满后 429，响应头与 Retry-After"
RL_KEY=$(admin POST /admin/keys "{\"tenant_id\":\"$TENANT\",\"name\":\"rl\",\"allowed_models\":[\"*\"],\"rpm_limit\":3,\"tpm_limit\":1000000}" | json 'd["api_key"]')
RL=(-H "Authorization: Bearer $RL_KEY" -H 'Content-Type: application/json')
for i in 1 2 3; do check "rpm request $i" "$(code "${RL[@]}" "$GW/v1/chat/completions" -d "$BODY")" 200; done
HDRS=$(curl -sS -D - -o /dev/null "${RL[@]}" "$GW/v1/chat/completions" -d "$BODY")
check "4th request -> 429" "$(echo "$HDRS" | head -1 | awk '{print $2}')" 429
check "x-ratelimit-remaining-requests" "$(echo "$HDRS" | grep -i '^x-ratelimit-remaining-requests' | tr -d '\r' | awk '{print $2}')" 0
check "x-ratelimit-limit-tokens" "$(echo "$HDRS" | grep -i '^x-ratelimit-limit-tokens' | tr -d '\r' | awk '{print $2}')" 1000000
RA=$(echo "$HDRS" | grep -i '^retry-after' | tr -d '\r' | awk '{print $2}')
check "Retry-After in (0, 20] (RPM 3 refills one request per 20s): got ${RA}s" "$([ "$RA" -gt 0 ] && [ "$RA" -le 20 ] && echo yes)" yes

echo "== 8. 配额：先检查，事后按实际用量扣"
Q_KEY=$(admin POST /admin/keys "{\"tenant_id\":\"$TENANT\",\"name\":\"quota\",\"allowed_models\":[\"*\"],\"rpm_limit\":60,\"tpm_limit\":1000000,\"daily_token_limit\":10}" | json 'd["api_key"]')
Q=(-H "Authorization: Bearer $Q_KEY" -H 'Content-Type: application/json')
check "first request passes (quota not pre-charged)" "$(code "${Q[@]}" "$GW/v1/chat/completions" -d "$BODY")" 200
check "second request -> insufficient_quota" "$(curl -sS "${Q[@]}" "$GW/v1/chat/completions" -d "$BODY" | json 'd["error"]["code"]')" insufficient_quota

echo "== 9. 禁用 key 的生效时间"
inv=$(admin PATCH "/admin/keys/$KEY_ID" '{"status":"disabled"}' | json 'd["cache_invalidation"]')
start=$(date +%s%N)
while [ "$(code "${AUTH[@]}" "$GW/v1/models")" != 401 ]; do
  [ $(( ($(date +%s%N) - start) / 1000000 )) -gt 35000 ] && { echo "FAIL key still valid after 35s"; exit 1; }
  sleep 0.01
done
echo "OK   disabled key rejected after $(( ($(date +%s%N) - start) / 1000000 ))ms (cache_invalidation=$inv)"
check "disabled code" "$(curl -sS "${AUTH[@]}" "$GW/v1/models" | json 'd["error"]["code"]')" api_key_disabled

echo "== 10. 响应缓存"
C_KEY=$(admin POST /admin/keys "{\"tenant_id\":\"$TENANT\",\"name\":\"cache\",\"allowed_models\":[\"*\"],\"rpm_limit\":600,\"tpm_limit\":1000000}" | json 'd["api_key"]')
AUTH=(-H "Authorization: Bearer $C_KEY" -H 'Content-Type: application/json')   # 第 9 步已经禁用了原来的 key
CBODY="{\"model\":\"mock-chat\",\"temperature\":0,\"messages\":[{\"role\":\"user\",\"content\":\"cache $(date +%s%N)\"}]}"
hdr() { curl -sS -D - -o /dev/null "${AUTH[@]}" "$GW/v1/chat/completions" "$@" | tr -d '\r' | grep -i '^x-gateway-cache:' | awk '{print $2}'; }
check "temperature 0, first request" "$(hdr -d "$CBODY")" MISS
sleep 0.5   # 缓存写入是异步的
check "same request again" "$(hdr -d "$CBODY")" HIT-EXACT
check "X-Gateway-Cache: bypass" "$(hdr -H 'X-Gateway-Cache: bypass' -d "$CBODY")" BYPASS
check "temperature unset is not cached" "$(hdr -d "$BODY")" BYPASS
SBODY=$(echo "$CBODY" | sed 's/"temperature":0/"temperature":0,"stream":true/')
check "stream request replays the cached answer" "$(hdr -N -d "$SBODY")" HIT-EXACT
check "replayed stream ends with [DONE]" "$(curl -fsS -N "${AUTH[@]}" "$GW/v1/chat/completions" -d "$SBODY" | grep -c '^data: \[DONE\]')" 1
# singleflight：两个相同的新请求几乎同时到达，第二个由第一个的上游调用服务
NBODY=$(echo "$CBODY" | sed "s/cache [0-9]*/sf $(date +%s%N)/")
hdr -d "$NBODY" >/dev/null & sleep 0.05; second=$(hdr -d "$NBODY"); wait
check "concurrent identical request is coalesced" "$([ "$second" = COALESCED ] || [ "$second" = HIT-EXACT ] && echo yes)" yes

echo "== 11. 审计日志"
check "audit actions for the key" "$(admin GET "/admin/audit?target_id=$KEY_ID" | json '",".join(e["action"] for e in d["data"])')" "key.update,key.create"
echo "all smoke checks passed"
