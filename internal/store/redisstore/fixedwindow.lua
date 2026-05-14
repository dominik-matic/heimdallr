local key = KEYS[1]
local limit = tonumber(ARGV[1])
local windowSeconds = tonumber(ARGV[2])

local time = redis.call('TIME')
local nowSeconds = tonumber(time[1])
local nowMs = nowSeconds * 1000 + math.floor(tonumber(time[2]) / 1000)
local windowIdx = math.floor(nowSeconds / windowSeconds)

local storeKey = key .. ':' .. windowIdx

local count = redis.call('INCR', storeKey)
if count == 1 then
    redis.call('EXPIRE', storeKey, windowSeconds)
end

local allowed = 0
if count <= limit then
    allowed = 1
end

local remaining = math.max(0, limit - count)
local retryAfterMs = 0
if allowed == 0 then
    retryAfterMs = windowSeconds * 1000 - (nowMs % (windowSeconds * 1000))
end
return {allowed, remaining, retryAfterMs}

