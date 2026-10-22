-- Shared functions: prepended to every script on the Go side.
-- Rates are always in "tokens per millisecond"; times are in milliseconds.

-- The production path passes an empty string and uses the Redis server time: all gateway instances share one clock,
-- so clock drift between instances cannot create or destroy tokens. Tests pass explicit values to precisely verify refill, debt and Retry-After.
local function now_ms(arg)
  if arg ~= nil and arg ~= '' then
    return tonumber(arg)
  end
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

-- Read the bucket and refill tokens for the elapsed time; a missing bucket counts as full. If the capacity is lowered, the balance is truncated too.
local function load_bucket(key, rate, cap, now)
  local v = redis.call('HMGET', key, 't', 'ts')
  local tokens, ts = tonumber(v[1]), tonumber(v[2])
  if tokens == nil or ts == nil then
    return cap
  end
  if now > ts then
    tokens = tokens + (now - ts) * rate
  end
  if tokens > cap then
    tokens = cap
  end
  return tokens
end

-- Write the bucket back. TTL = time to refill completely + 1s: a bucket recreated after expiry is full, equivalent to the refilled state, so cold keys are reclaimed automatically.
local function save_bucket(key, tokens, rate, cap, now)
  redis.call('HSET', key, 't', tostring(tokens), 'ts', now)
  redis.call('PEXPIRE', key, math.ceil((cap - tokens) / rate) + 1000)
end

-- Milliseconds needed for the balance to gain another `need` tokens.
local function ms_until(need, rate)
  if need <= 0 then
    return 0
  end
  return math.ceil(need / rate)
end
