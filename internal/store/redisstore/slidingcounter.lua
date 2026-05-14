local key = KEYS[1]
local limit = tonumber(ARGV[1])
local windowSeconds = tonumber(ARGV[2])

-- track whether anything happened that needs persisting
local stateChanged = false

-- read current time and derive the window index
local time = redis.call('TIME')
local nowSeconds = tonumber(time[1])
local nowMs = nowSeconds * 1000 + math.floor(tonumber(time[2]) / 1000)
local windowIdx = math.floor(nowSeconds / windowSeconds)

-- fetch state (currentIdx == nil means key doesn't exist)
local data = redis.call('HMGET', key, 'currentIdx', 'previous', 'current')
local currentIdx = tonumber(data[1])
local previous = tonumber(data[2])
local current = tonumber(data[3])

-- handle rotation: fresh init, normal rollover, or gap
if currentIdx == nil or windowIdx > currentIdx + 1 then
    previous = 0
    current = 0
    stateChanged = true
elseif windowIdx == currentIdx + 1 then
    previous = current
    current = 0
    stateChanged = true
end
currentIdx = windowIdx

-- weighted estimate: previous decays linearly across the current window
local windowStartMs = windowIdx * windowSeconds * 1000
local elapsedMs = nowMs - windowStartMs
local fraction = 1 - ((elapsedMs / 1000) / windowSeconds)
local estimatedCount = current + previous * fraction

-- try to consume one slot; if denied, compute when retry will be allowed
local allowed = 0
local retryAfterMs = 0
if estimatedCount < limit then
    allowed = 1
    current = current + 1
    stateChanged = true
else
    if previous <= 0 or current >= limit then
        -- wait until next window
        retryAfterMs = windowSeconds * 1000 - elapsedMs
    else
        -- calculate when the fraction will drop and allow for passage
        local targetFraction = (limit - current) / previous
        local fractionDrop = fraction - targetFraction
        retryAfterMs = math.ceil(fractionDrop * windowSeconds * 1000)
    end
end

-- persist state if anything changed
if stateChanged then
    redis.call('HSET', key, 'currentIdx', currentIdx, 'previous', previous, 'current', current)
end

local remaining = limit - estimatedCount
if allowed == 1 then
    -- refresh ttl only on real activity
    redis.call('EXPIRE', key, windowSeconds)
    remaining = remaining - 1
end
remaining = math.max(0, remaining)

return {allowed, remaining, retryAfterMs}
