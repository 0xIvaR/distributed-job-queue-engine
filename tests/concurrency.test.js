const { dequeueJob } = require('../src/queue/dequeue');
const redisModule = require('../src/queue/redis');
const jobRepository = require('../src/db/jobRepository');
const { calculateScore } = require('../src/queue/scoring');
const { PRIORITY_TIERS } = require('../src/utils/constants');

jest.mock('../src/queue/redis');
jest.mock('../src/db/jobRepository');

describe('50-Worker Concurrency & Race-Condition Verification (Milestone 12)', () => {
  let mockRedis;
  let readySet;
  let processingSet;
  let delayedSet;

  /**
   * Faithfully simulates the atomic Redis Lua script (claimJob.lua)
   * guaranteeing atomic single-threaded execution inside the Redis engine.
   */
  function atomicClaimJob(readyKey, delayedKey, processingKey, nowStr, leaseTimeoutStr) {
    const now = parseInt(nowStr, 10);
    const leaseTimeout = parseInt(leaseTimeoutStr, 10);

    // 1. Promote due delayed jobs
    for (const [jobId, score] of delayedSet.entries()) {
      if (score <= now) {
        delayedSet.delete(jobId);
        readySet.set(jobId, score);
      }
    }

    // 2. Atomic ZPOPMIN from ready set
    if (readySet.size === 0) {
      return null;
    }

    // Find lowest score
    let lowestJobId = null;
    let lowestScore = Infinity;
    for (const [jobId, score] of readySet.entries()) {
      if (score < lowestScore) {
        lowestScore = score;
        lowestJobId = jobId;
      }
    }

    readySet.delete(lowestJobId);

    // 3. Add to processing set with lease expiration
    const leaseExpiration = now + leaseTimeout;
    processingSet.set(lowestJobId, leaseExpiration);

    return [lowestJobId, lowestScore.toString(), leaseExpiration.toString()];
  }

  beforeEach(() => {
    jest.clearAllMocks();
    readySet = new Map();
    processingSet = new Map();
    delayedSet = new Map();

    mockRedis = {
      claimJob: jest.fn().mockImplementation((r, d, p, now, lease) => {
        return Promise.resolve(atomicClaimJob(r, d, p, now, lease));
      })
    };
    redisModule.getRedisClient.mockReturnValue(mockRedis);

    jobRepository.updateJobStatus.mockImplementation((id, updateData) => {
      return Promise.resolve({
        id,
        status: updateData.toStatus,
        worker_pid: updateData.workerPid
      });
    });
  });

  it('should guarantee 100% unique execution when 50 concurrent workers race for 50 queued jobs', async () => {
    const TOTAL_JOBS = 50;
    const WORKER_COUNT = 50;

    // 1. Populate 50 jobs with mixed priorities
    const priorities = [PRIORITY_TIERS.HIGH, PRIORITY_TIERS.NORMAL, PRIORITY_TIERS.LOW];
    for (let i = 1; i <= TOTAL_JOBS; i++) {
      const jobId = `job-concurrent-${i}`;
      const priority = priorities[i % 3];
      const score = calculateScore(priority, Date.now() + i);
      readySet.set(jobId, score);
    }

    expect(readySet.size).toBe(TOTAL_JOBS);
    expect(processingSet.size).toBe(0);

    // 2. Fire 50 simultaneous dequeue calls at the exact same millisecond
    const claimPromises = [];
    for (let w = 1; w <= WORKER_COUNT; w++) {
      const workerPid = 2000 + w;
      claimPromises.push(dequeueJob(workerPid, 30000));
    }

    const results = await Promise.all(claimPromises);

    // 3. Verify exactly 50 jobs were claimed
    const successfulClaims = results.filter((res) => res !== null && res.job);
    expect(successfulClaims.length).toBe(TOTAL_JOBS);

    // 4. Verify 100% uniqueness (Set of claimed job IDs has size 50)
    const claimedJobIds = new Set(successfulClaims.map((res) => res.job.id));
    expect(claimedJobIds.size).toBe(TOTAL_JOBS);

    // 5. Verify Redis state: Ready is empty, Processing contains all 50
    expect(readySet.size).toBe(0);
    expect(processingSet.size).toBe(TOTAL_JOBS);

    // 6. Verify each claim was assigned to the correct unique worker PID
    const claimedPids = new Set(successfulClaims.map((res) => res.job.worker_pid));
    expect(claimedPids.size).toBe(WORKER_COUNT);
  });

  it('should prevent over-allocation when 50 concurrent workers race for only 10 available jobs', async () => {
    const AVAILABLE_JOBS = 10;
    const WORKER_COUNT = 50;

    // Populate 10 jobs
    for (let i = 1; i <= AVAILABLE_JOBS; i++) {
      const jobId = `scarce-job-${i}`;
      readySet.set(jobId, calculateScore(2, Date.now() + i));
    }

    // 50 workers compete
    const claimPromises = [];
    for (let w = 1; w <= WORKER_COUNT; w++) {
      claimPromises.push(dequeueJob(3000 + w, 30000));
    }

    const results = await Promise.all(claimPromises);

    // Exactly 10 workers get a job
    const successfulClaims = results.filter((r) => r !== null && r.job);
    expect(successfulClaims.length).toBe(AVAILABLE_JOBS);

    // Exactly 40 workers receive null
    const emptyClaims = results.filter((r) => r === null);
    expect(emptyClaims.length).toBe(WORKER_COUNT - AVAILABLE_JOBS);

    // 100% unique pickup among winners
    const claimedJobIds = new Set(successfulClaims.map((r) => r.job.id));
    expect(claimedJobIds.size).toBe(AVAILABLE_JOBS);
    expect(readySet.size).toBe(0);
    expect(processingSet.size).toBe(AVAILABLE_JOBS);
  });
});
