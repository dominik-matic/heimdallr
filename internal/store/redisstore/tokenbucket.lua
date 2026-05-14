local key = KEYS[1]
local maxTokens = tonumber(ARGV[1])
local refillRate = tonumber(ARGV[2])

-- read current time, convert it to ms
local time = redis.call('TIME')
local nowMs = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

-- read state and initialize it if it's missing
local data = redis.call('HMGET', key, 'tokens', 'lastRefillMs')
local tokens = tonumber(data[1])
local lastRefillMs = tonumber(data[2])
if tokens == nil then
    tokens = maxTokens
    lastRefillMs = nowMs
end

-- refill and try to consume
local elapsedSec = (nowMs - lastRefillMs) / 1000
local newTokens = math.min(maxTokens, tokens + elapsedSec * refillRate)

local allowed = 0
local retryAfterMs = 0
if newTokens >= 1 then
    newTokens = newTokens - 1
    allowed = 1
else
    retryAfterMs = math.ceil((1 - newTokens) / refillRate * 1000)
end

local remaining = math.floor(newTokens)
local ttl = math.ceil(2 * maxTokens / refillRate)

-- persist
redis.call('HSET', key, 'tokens', newTokens, 'lastRefillMs', nowMs)
redis.call('EXPIRE', key, ttl)

return {allowed, remaining, retryAfterMs}

