local key = KEYS[1]
local logSize = tonumber(ARGV[1])
local windowMs = tonumber(ARGV[2])

-- read current time, convert it to ms
local time = redis.call('TIME')
local nowMs = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

-- calculate cutoff time
local cutoff = nowMs - windowMs

-- trim all expired entries
redis.call('ZREMRANGEBYSCORE', key, '-inf', cutoff)

-- check if there's place for another element in the log and calculate the rest
local count = redis.call('ZCARD', key)
local allowed = 0
local retryAfterMs = 0

if count < logSize then
    redis.call('ZADD', key, nowMs, nowMs .. ':' .. math.random())
    redis.call('PEXPIRE', key, windowMs)
    allowed = 1
else
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    retryAfterMs = tonumber(oldest[2]) + windowMs - nowMs
end

local remaining = math.max(0, logSize - redis.call('ZCARD', key))

return {allowed, remaining, retryAfterMs}
