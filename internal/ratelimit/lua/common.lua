-- 公共函数：在 Go 侧拼接到每个脚本的开头。
-- 速率单位统一为“令牌/毫秒”，时间单位为毫秒。

-- 生产路径传空字符串，使用 Redis 服务器时间：多个网关实例共用一个时钟，
-- 避免实例间时钟漂移导致令牌凭空增减。测试传入具体值，以精确验证补充、欠账与 Retry-After。
local function now_ms(arg)
  if arg ~= nil and arg ~= '' then
    return tonumber(arg)
  end
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

-- 读取桶并按经过的时间补充令牌；不存在的桶视为满桶。容量调小后余额同样被截断。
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

-- 写回桶。TTL = 补满所需时间 + 1s：过期后重新创建的桶是满的，与补满后的状态等价，冷 key 自动回收。
local function save_bucket(key, tokens, rate, cap, now)
  redis.call('HSET', key, 't', tostring(tokens), 'ts', now)
  redis.call('PEXPIRE', key, math.ceil((cap - tokens) / rate) + 1000)
end

-- 余额再补充 need 个令牌所需的毫秒数。
local function ms_until(need, rate)
  if need <= 0 then
    return 0
  end
  return math.ceil(need / rate)
end
