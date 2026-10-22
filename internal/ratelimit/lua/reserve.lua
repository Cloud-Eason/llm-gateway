-- RPM + TPM reservation + daily/monthly quota check, all or nothing: if any check fails, no state is modified (DESIGN.md §11.1).
-- KEYS: 1 RPM bucket, 2 TPM bucket, 3 daily quota counter, 4 monthly quota counter
-- ARGV: 1 now_ms(''=Redis TIME), 2 rpm_rate, 3 rpm_cap, 4 tpm_rate, 5 tpm_cap, 6 tpm_cost,
--       7 daily_limit, 8 monthly_limit (0 = unlimited)
-- Returns: {allowed, dimension, retry_after_ms, rpm_remaining, rpm_reset_ms, tpm_remaining, tpm_reset_ms}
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

-- A single demand exceeding the bucket capacity will never pass no matter how long it waits, so no Retry-After is given.
if cost > tpm_cap then
  return reply(0, 'request_too_large', 0)
end
-- Quotas: checked up front without reservation, deducted by actual usage afterwards (settle.lua).
if daily > 0 and (tonumber(redis.call('GET', KEYS[3])) or 0) >= daily then
  return reply(0, 'quota_daily', 0)
end
if monthly > 0 and (tonumber(redis.call('GET', KEYS[4])) or 0) >= monthly then
  return reply(0, 'quota_monthly', 0)
end

-- Retry-After is taken from whichever bucket is satisfied later: after waiting, both dimensions pass.
-- When the TPM balance is negative (debt), the wait is "(debt + this cost) ÷ refill rate".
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
