-- claimJob.lua
-- KEYS[1] = queue:ready
-- KEYS[2] = queue:delayed
-- KEYS[3] = queue:processing
-- ARGV[1] = now (timestamp in ms)
-- ARGV[2] = leaseTimeoutMs (lease duration in ms)

local readyQueue = KEYS[1]
local delayedQueue = KEYS[2]
local processingQueue = KEYS[3]

local now = tonumber(ARGV[1])
local leaseTimeoutMs = tonumber(ARGV[2])
local leaseExpiration = now + leaseTimeoutMs

-- 1. Promote due delayed jobs to ready queue
local dueDelayed = redis.call('ZRANGEBYSCORE', delayedQueue, 0, now, 'WITHSCORES')
if #dueDelayed > 0 then
    for i = 1, #dueDelayed, 2 do
        local jobId = dueDelayed[i]
        local score = tonumber(dueDelayed[i + 1])
        redis.call('ZADD', readyQueue, score, jobId)
        redis.call('ZREM', delayedQueue, jobId)
    end
end

-- 2. Pop lowest score job from ready queue
local popped = redis.call('ZPOPMIN', readyQueue, 1)
if #popped == 0 then
    return nil
end

local jobId = popped[1]
local score = popped[2]

-- 3. Add to processing queue with lease expiration
redis.call('ZADD', processingQueue, leaseExpiration, jobId)

return { jobId, score, tostring(leaseExpiration) }
