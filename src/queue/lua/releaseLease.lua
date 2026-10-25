-- releaseLease.lua
-- Atomically returns an in-flight job from queue:processing back to queue:ready
-- KEYS[1] = queue:processing
-- KEYS[2] = queue:ready
-- ARGV[1] = jobId
-- ARGV[2] = priorityScore

local processingQueue = KEYS[1]
local readyQueue = KEYS[2]
local jobId = ARGV[1]
local score = tonumber(ARGV[2])

redis.call('ZREM', processingQueue, jobId)
redis.call('ZADD', readyQueue, score, jobId)

return 1
