-- RPM + TPM 预扣 + 日/月配额检查，全过或全不过：任何一项不通过就不修改任何状态（DESIGN.md §11.1）。
-- KEYS: 1 RPM 桶, 2 TPM 桶, 3 日配额计数, 4 月配额计数
-- ARGV: 1 now_ms(''=Redis TIME), 2 rpm_rate, 3 rpm_cap, 4 tpm_rate, 5 tpm_cap, 6 tpm_cost,
--       7 daily_limit, 8 monthly_limit（0 = 不限）
-- 返回: {allowed, dimension, retry_after_ms, rpm_remaining, rpm_reset_ms, tpm_remaining, tpm_reset_ms}
local now = now_ms(ARGV[1])
local rpm_rate, rpm_cap = tonumber(ARGV[2]), tonumber(ARGV[3])
local tpm_rate, tpm_cap, cost = tonumber(ARGV[4]), tonumber(ARGV[5]), tonumber(ARGV[6])
local daily, monthly = tonumber(ARGV[7]), tonumber(ARGV[8])

local r = load_bucket(KEYS[1], rpm_rate, rpm_cap, now)
local t = load_bucket(KEYS[2], tpm_rate, tpm_cap, now)

local function reply(allowed, dim, retry)
  return {allowed, dim, retry,
    math.floor(math.max(r, 0)), ms_until(rpm_cap - r, rpm_rate),
    math.floor(math.max(t, 0)), ms_until(tpm_cap - t, tpm_rate)}
end

-- 单次需求超过桶容量：等多久都不会通过，不给 Retry-After。
if cost > tpm_cap then
  return reply(0, 'request_too_large', 0)
end
-- 配额：先检查、不预扣，事后按实际用量扣减（settle.lua）。
if daily > 0 and (tonumber(redis.call('GET', KEYS[3])) or 0) >= daily then
  return reply(0, 'quota_daily', 0)
end
if monthly > 0 and (tonumber(redis.call('GET', KEYS[4])) or 0) >= monthly then
  return reply(0, 'quota_monthly', 0)
end

-- Retry-After 取两个桶中更晚满足的那个：等待之后两个维度都能通过。
-- TPM 余额为负（欠账）时，等待时间即“(欠账额 + 本次 cost) ÷ 补充速率”。
local r_wait = ms_until(1 - r, rpm_rate)
local t_wait = ms_until(cost - t, tpm_rate)
if r_wait > 0 or t_wait > 0 then
  local dim = 'rpm'
  if t_wait > r_wait then
    dim = 'tpm'
  end
  return reply(0, dim, math.max(r_wait, t_wait))
end

r = r - 1
t = t - cost
save_bucket(KEYS[1], r, rpm_rate, rpm_cap, now)
save_bucket(KEYS[2], t, tpm_rate, tpm_cap, now)
return reply(1, '', 0)
