local key = KEYS[1]
local windowSeconds = tonumber(ARGV[1])
local windowIdx = tonumber(ARGV[2])

local storeKey = key .. ':' .. windowIdx

local count = redis.call('INCR', storeKey)
if count == 1 then
    redis.call('EXPIRE', storeKey, windowSeconds)
end
return count

