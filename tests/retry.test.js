const request = require('supertest');
const app = require('../src/server');
const { calculateBackoff } = require('../src/retry/backoff');
const { handleJobFailure } = require('../src/retry/retryEngine');
const redisModule = require('../src/queue/redis');
const jobRepository = require('../src/db/jobRepository');
const enqueueModule = require('../src/queue/enqueue');
const { JOB_STATUS, QUEUE_KEYS } = require('../src/utils/constants');

jest.mock('../src/queue/redis');
jest.mock('../src/db/jobRepository');
jest.mock('../src/queue/enqueue');

describe('Exponential Backoff, Jitter & Dead Letter Queue (Milestone 8)', () => {
  let mockRedis;

  beforeEach(() => {
    jest.clearAllMocks();
    mockRedis = {
      failJob: jest.fn().mockResolvedValue('OK'),
      zrem: jest.fn().mockResolvedValue(1)
    };
    redisModule.getRedisClient.mockReturnValue(mockRedis);
  });

  describe('calculateBackoff', () => {
    it('should respect exponential growth bounded by maxDelayMs', () => {
      // Deterministic test with mock randomFn returning 1.0
      const deterministicRandom = () => 1.0;
      const d0 = calculateBackoff(0, 1000, 30000, deterministicRandom); // 1000 * 2^0 = 1000
      const d1 = calculateBackoff(1, 1000, 30000, deterministicRandom); // 1000 * 2^1 = 2000
      const d2 = calculateBackoff(2, 1000, 30000, deterministicRandom); // 1000 * 2^2 = 4000
      const d10 = calculateBackoff(10, 1000, 30000, deterministicRandom); // capped at 30000

      expect(d0).toBe(1000);
      expect(d1).toBe(2000);
      expect(d2).toBe(4000);
      expect(d10).toBe(30000);
    });

    it('should stay strictly within [0, temp] range when using standard Math.random', () => {
      for (let attempt = 0; attempt < 5; attempt++) {
        const delay = calculateBackoff(attempt);
        const maxPossible = Math.min(30000, 1000 * Math.pow(2, attempt));
        expect(delay).toBeGreaterThanOrEqual(0);
        expect(delay).toBeLessThanOrEqual(maxPossible);
      }
    });
  });

  describe('handleJobFailure', () => {
    it('should schedule retry in delayed queue when attempts < max_retries', async () => {
      const mockJob = { id: 'job-1', attempts: 0, max_retries: 3 };
      const err = new Error('Transient error');

      const res = await handleJobFailure(mockJob, err);

      expect(res.status).toBe(JOB_STATUS.RETRYING);
      expect(res.isExhausted).toBe(false);
      expect(res.attempts).toBe(1);
      expect(mockRedis.failJob).toHaveBeenCalledWith(
        QUEUE_KEYS.PROCESSING,
        QUEUE_KEYS.DELAYED,
        QUEUE_KEYS.DLQ,
        'job-1',
        '0',
        expect.any(String),
        expect.any(String)
      );
      expect(jobRepository.updateJobStatus).toHaveBeenCalledWith(
        'job-1',
        expect.objectContaining({
          fromStatus: JOB_STATUS.RUNNING,
          toStatus: JOB_STATUS.RETRYING,
          attempts: 1,
          errorMessage: 'Transient error'
        })
      );
    });

    it('should route to Dead Letter Queue (DLQ) when retries exhausted', async () => {
      const mockJob = { id: 'job-2', attempts: 2, max_retries: 3 };
      const err = new Error('Fatal persistent error');

      const res = await handleJobFailure(mockJob, err);

      expect(res.status).toBe(JOB_STATUS.DEAD);
      expect(res.isExhausted).toBe(true);
      expect(res.attempts).toBe(3);
      expect(mockRedis.failJob).toHaveBeenCalledWith(
        QUEUE_KEYS.PROCESSING,
        QUEUE_KEYS.DELAYED,
        QUEUE_KEYS.DLQ,
        'job-2',
        '1',
        '0',
        expect.any(String)
      );
      expect(jobRepository.updateJobStatus).toHaveBeenCalledWith(
        'job-2',
        expect.objectContaining({
          fromStatus: JOB_STATUS.RUNNING,
          toStatus: JOB_STATUS.DEAD,
          attempts: 3,
          errorMessage: 'Fatal persistent error'
        })
      );
    });
  });

  describe('POST /jobs/:id/retry (Operator DLQ Replay)', () => {
    it('should replay DEAD job back to ready queue', async () => {
      const deadJob = {
        id: 'job-dead-1',
        status: JOB_STATUS.DEAD,
        priority: 1
      };
      jobRepository.getJobById.mockResolvedValue(deadJob);
      enqueueModule.enqueueJob.mockResolvedValue({ score: 10000000001000 });
      jobRepository.updateJobStatus.mockResolvedValue({
        id: 'job-dead-1',
        status: JOB_STATUS.QUEUED
      });

      const res = await request(app).post('/jobs/job-dead-1/retry');

      expect(res.status).toBe(200);
      expect(res.body.message).toContain('re-queued');
      expect(mockRedis.zrem).toHaveBeenCalledWith(QUEUE_KEYS.DLQ, 'job-dead-1');
      expect(enqueueModule.enqueueJob).toHaveBeenCalledWith(deadJob);
      expect(jobRepository.updateJobStatus).toHaveBeenCalledWith(
        'job-dead-1',
        expect.objectContaining({
          fromStatus: JOB_STATUS.DEAD,
          toStatus: JOB_STATUS.QUEUED,
          attempts: 0
        })
      );
    });

    it('should reject replay for non-DEAD jobs with 400', async () => {
      jobRepository.getJobById.mockResolvedValue({
        id: 'job-running-1',
        status: JOB_STATUS.RUNNING
      });

      const res = await request(app).post('/jobs/job-running-1/retry');
      expect(res.status).toBe(400);
      expect(res.body.error).toBe('Invalid Job Status');
    });

    it('should return 404 when replaying non-existent job', async () => {
      jobRepository.getJobById.mockResolvedValue(null);

      const res = await request(app).post('/jobs/job-unknown/retry');
      expect(res.status).toBe(404);
      expect(res.body.error).toBe('Job not found');
    });
  });
});
