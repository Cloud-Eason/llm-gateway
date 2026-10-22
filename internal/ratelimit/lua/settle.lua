-- Settlement: refund the difference or charge the shortfall on the TPM bucket by actual usage, and add actual usage to the daily/monthly quota counters (DESIGN.md §11.4, §11.5).
-- KEYS: 1 TPM bucket, 2 daily quota counter, 3 monthly quota counter
-- ARGV: 1 now_ms, 2 tpm_rate, 3 tpm_cap, 4 max_debt, 5 delta (actual - reserved), 6 actual,
--       7 day_ttl_ms, 8 month_ttl_ms (0 = do not add to quotas, e.g. for upstream-side buckets)
local now = now_ms(ARGV[1])
local rate, cap, max_debt = tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
local delta, actual = tonumber(ARGV[5]), tonumber(ARGV[6])
local day_ttl, month_ttl = tonumber(ARGV[7]), tonumber(ARGV[8])

if delta ~= 0 then
  local t = load_bucket(KEYS[1], rate, cap, now) - delta
  -- Refunds never exceed capacity; overspending goes into debt, but not below the floor: the floor only caps the rate-limit penalty, and quota counters still accumulate the full actual usage.
  if t > cap then
    t = cap
  end
  if t < -max_debt then
    t = -max_debt
  end
  save_bucket(KEYS[1], t, rate, cap, now)
end

if actual > 0 and day_ttl > 0 then
  redis.call('INCRBY', KEYS[2], actual)
  redis.call('PEXPIRE', KEYS[2], day_ttl)
  redis.call('INCRBY', KEYS[3], actual)
  redis.call('PEXPIRE', KEYS[3], month_ttl)
end
return 1
