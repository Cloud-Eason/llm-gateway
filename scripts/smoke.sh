#!/usr/bin/env bash
# 冒烟测试：需要网关（业务 :8080、Admin :8081）和 mockllm 已启动，且设置了 ADMIN_TOKEN。
#   export ADMIN_TOKEN=$(openssl rand -hex 32); make up; make smoke
set -euo pipefail
GW=${GW:-http://localhost:8080}
ADMIN=${ADMIN:-http://localhost:8081}
MOCK=${MOCK:-http://localhost:9000}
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

echo "== 6. upstream failure -> 502"
curl -fsS -X PUT "$MOCK/mock/config" -d '{"error_rate":1}' >/dev/null
status=$(code "${AUTH[@]}" "$GW/v1/chat/completions" -d "$BODY")
curl -fsS -X PUT "$MOCK/mock/config" -d '{"error_rate":0}' >/dev/null
check "fault injection" "$status" 502

echo "== 7. 禁用 key 的生效时间"
inv=$(admin PATCH "/admin/keys/$KEY_ID" '{"status":"disabled"}' | json 'd["cache_invalidation"]')
start=$(date +%s%N)
while [ "$(code "${AUTH[@]}" "$GW/v1/models")" != 401 ]; do
  [ $(( ($(date +%s%N) - start) / 1000000 )) -gt 35000 ] && { echo "FAIL key still valid after 35s"; exit 1; }
  sleep 0.01
done
echo "OK   disabled key rejected after $(( ($(date +%s%N) - start) / 1000000 ))ms (cache_invalidation=$inv)"
check "disabled code" "$(curl -sS "${AUTH[@]}" "$GW/v1/models" | json 'd["error"]["code"]')" api_key_disabled

echo "== 8. 审计日志"
check "audit actions for the key" "$(admin GET "/admin/audit?target_id=$KEY_ID" | json '",".join(e["action"] for e in d["data"])')" "key.update,key.create"
echo "all smoke checks passed"
