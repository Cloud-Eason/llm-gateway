-- 对账：按实际用量对 TPM 桶多退少补，并按实际用量累加日/月配额计数（DESIGN.md §11.4、§11.5）。
-- KEYS: 1 TPM 桶, 2 日配额计数, 3 月配额计数
-- ARGV: 1 now_ms, 2 tpm_rate, 3 tpm_cap, 4 max_debt, 5 delta（实际 - 预扣）, 6 actual,
--       7 day_ttl_ms, 8 month_ttl_ms（为 0 时不累加配额，如上游侧的桶）
local now = now_ms(ARGV[1])
local rate, cap, max_debt = tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
local delta, actual = tonumber(ARGV[5]), tonumber(ARGV[6])
local day_ttl, month_ttl = tonumber(ARGV[7]), tonumber(ARGV[8])

if delta ~= 0 then
  local t = load_bucket(KEYS[1], rate, cap, now) - delta
  -- 退还不超过容量；超额时欠账，但不低于下限：下限只限制限速惩罚，配额计数仍按实际完整累加。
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
