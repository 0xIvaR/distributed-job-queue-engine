-- rateLimiter.lua
-- KEYS[1] = bucket key (e.g. rate_limit:127.0.0.1)
-- ARGV[1] = burstCapacity (number)
-- ARGV[2] = refillRatePerSec (number)
-- ARGV[3] = nowMs (number)
-- ARGV[4] = cost (number, default 1)

local bucketKey = KEYS[1]
local burstCapacity = tonumber(ARGV[1])
local refillRatePerSec = tonumber(ARGV[2])
local nowMs = tonumber(ARGV[3])
local cost = tonumber(ARGV[4]) or 1

local bucket = redis.call('HMGET', bucketKey, 'tokens', 'lastRefillMs')
local tokens = tonumber(bucket[1])
local lastRefillMs = tonumber(bucket[2])

if tokens == nil then
    tokens = burstCapacity
    lastRefillMs = nowMs
else
    local elapsedMs = math.max(0, nowMs - lastRefillMs)
    local tokensToAdd = (elapsedMs / 1000.0) * refillRatePerSec
    tokens = math.min(burstCapacity, tokens + tokensToAdd)
    lastRefillMs = nowMs
end

-- Key TTL: keep bucket alive for twice the time needed to fully refill from empty
local ttl = math.ceil((burstCapacity / refillRatePerSec) * 2)
if ttl < 5 then ttl = 5 end

if tokens >= cost then
    tokens = tokens - cost
    redis.call('HMSET', bucketKey, 'tokens', tokens, 'lastRefillMs', lastRefillMs)
    redis.call('EXPIRE', bucketKey, ttl)
    return { 1, math.floor(tokens), 0 }
else
    redis.call('HMSET', bucketKey, 'tokens', tokens, 'lastRefillMs', lastRefillMs)
    redis.call('EXPIRE', bucketKey, ttl)
    local missing = cost - tokens
    local retryAfter = math.ceil(missing / refillRatePerSec)
    if retryAfter < 1 then retryAfter = 1 end
    return { 0, math.floor(tokens), retryAfter }
end
