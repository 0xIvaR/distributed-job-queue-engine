-- failJob.lua
-- KEYS[1] = queue:processing
-- KEYS[2] = queue:delayed
-- KEYS[3] = queue:dlq
-- ARGV[1] = jobId
-- ARGV[2] = isExhausted ("1" = true, "0" = false)
-- ARGV[3] = delayScore (now + delayMs)
-- ARGV[4] = now (timestamp in ms)

local processingQueue = KEYS[1]
local delayedQueue = KEYS[2]
local dlqQueue = KEYS[3]

local jobId = ARGV[1]
local isExhausted = ARGV[2]
local delayScore = tonumber(ARGV[3])
local now = tonumber(ARGV[4])

-- 1. Remove from processing set
redis.call('ZREM', processingQueue, jobId)

-- 2. Route based on exhaustion flag
if isExhausted == "1" then
    redis.call('ZADD', dlqQueue, now, jobId)
    return "DLQ"
else
    redis.call('ZADD', delayedQueue, delayScore, jobId)
    return "DELAYED"
end
