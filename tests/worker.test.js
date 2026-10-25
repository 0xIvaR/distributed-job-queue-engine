const { dequeueJob } = require('../src/queue/dequeue');
const { executeJob, JobTimeoutError } = require('../src/workers/executor');
const { Worker } = require('../src/workers/worker');
const redisModule = require('../src/queue/redis');
const jobRepository = require('../src/db/jobRepository');
const { registerHandler } = require('../src/workers/handlers');
const { JOB_STATUS, QUEUE_KEYS } = require('../src/utils/constants');

jest.mock('../src/queue/redis');
jest.mock('../src/db/jobRepository');

describe('Worker Engine & Execution State Machine (Milestones 6 & 7)', () => {
  let mockRedis;

  beforeEach(() => {
    jest.clearAllMocks();
    mockRedis = {
      claimJob: jest.fn(),
      failJob: jest.fn().mockResolvedValue('OK'),
      zrem: jest.fn().mockResolvedValue(1)
    };
    redisModule.getRedisClient.mockReturnValue(mockRedis);
  });

  describe('dequeueJob (Milestone 6)', () => {
    it('should return null when queue is empty', async () => {
      mockRedis.claimJob.mockResolvedValue(null);
      const res = await dequeueJob(1234);
      expect(res).toBeNull();
    });

    it('should lease job from Redis and update PostgreSQL status to RUNNING', async () => {
      const now = Date.now();
      const leaseExp = now + 30000;
      mockRedis.claimJob.mockResolvedValue(['job-uuid-1', '100000', leaseExp.toString()]);
      jobRepository.updateJobStatus.mockResolvedValue({
        id: 'job-uuid-1',
        status: JOB_STATUS.RUNNING
      });

      const res = await dequeueJob(1234, 30000);
      expect(res).not.toBeNull();
      expect(res.job.id).toBe('job-uuid-1');
      expect(res.leaseExpiration).toBe(leaseExp);
      expect(jobRepository.updateJobStatus).toHaveBeenCalledWith(
        'job-uuid-1',
        expect.objectContaining({
          fromStatus: [JOB_STATUS.QUEUED, JOB_STATUS.RETRYING],
          toStatus: JOB_STATUS.RUNNING,
          workerPid: 1234
        })
      );
    });
  });

  describe('executeJob & Timeout Wrapper (Milestone 7)', () => {
    it('should complete job, remove from processing set, and update PG to COMPLETED', async () => {
      const mockJob = {
        id: 'job-uuid-success',
        type: 'mock_success',
        payload: {}
      };
      registerHandler('mock_success', async () => ({ ok: true }));
      jobRepository.updateJobStatus.mockResolvedValue({ id: mockJob.id, status: JOB_STATUS.COMPLETED });

      const res = await executeJob(mockJob, { timeoutMs: 1000 });
      expect(res.success).toBe(true);
      expect(mockRedis.zrem).toHaveBeenCalledWith(QUEUE_KEYS.PROCESSING, mockJob.id);
      expect(jobRepository.updateJobStatus).toHaveBeenCalledWith(
        mockJob.id,
        expect.objectContaining({
          fromStatus: JOB_STATUS.RUNNING,
          toStatus: JOB_STATUS.COMPLETED
        })
      );
    });

    it('should enforce execution timeout with Promise.race and return error', async () => {
      const mockJob = {
        id: 'job-uuid-timeout',
        type: 'mock_slow',
        payload: {}
      };
      registerHandler('mock_slow', () => new Promise(resolve => {
        const timer = setTimeout(resolve, 500);
        if (timer.unref) timer.unref();
      }));

      const res = await executeJob(mockJob, { timeoutMs: 50 });
      expect(res.success).toBe(false);
      expect(res.error).toBeInstanceOf(JobTimeoutError);
      expect(res.error.message).toContain('exceeded execution timeout');
    });

    it('should handle unhandled job type cleanly', async () => {
      const mockJob = {
        id: 'job-uuid-unknown',
        type: 'unknown_type',
        payload: {}
      };

      const res = await executeJob(mockJob);
      expect(res.success).toBe(false);
      expect(res.error.message).toContain('No handler registered');
    });
  });

  describe('Worker Polling Loop Backoff', () => {
    it('should start, process, and stop gracefully', () => {
      const worker = new Worker({ pollIntervalMs: 100 });
      expect(worker.isRunning).toBe(false);
      worker.start();
      expect(worker.isRunning).toBe(true);
      worker.stop();
      expect(worker.isRunning).toBe(false);
    });
  });
});