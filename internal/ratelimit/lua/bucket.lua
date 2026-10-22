-- 单桶扣减：缓存命中的请求只扣 RPM，不扣 TPM 和配额（DESIGN.md §11.1、§16.1）。
-- KEYS: 1 桶
-- ARGV: 1 now_ms(''=Redis TIME), 2 rate, 3 cap, 4 cost
-- 返回: {allowed, retry_after_ms, remaining, reset_ms}
local now = now_ms(ARGV[1])
local rate, cap, cost = tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
local t = load_bucket(KEYS[1], rate, cap, now)
local wait = ms_until(cost - t, rate)
if wait > 0 then
  return {0, wait, math.floor(math.max(t, 0)), ms_until(cap - t, rate)}
end
t = t - cost
save_bucket(KEYS[1], t, rate, cap, now)
return {1, 0, math.floor(math.max(t, 0)), ms_until(cap - t, rate)}
