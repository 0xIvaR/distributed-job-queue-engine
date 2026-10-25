const request = require('supertest');
const app = require('../src/server');
const jobRepository = require('../src/db/jobRepository');
const enqueueModule = require('../src/queue/enqueue');
const postgres = require('../src/db/postgres');
const redisModule = require('../src/queue/redis');
const { JOB_STATUS } = require('../src/utils/constants');

jest.mock('../src/db/jobRepository');
jest.mock('../src/queue/enqueue');
jest.mock('../src/db/postgres');
jest.mock('../src/queue/redis');

describe('Express Producer API (Milestone 5)', () => {
  beforeEach(() => {
    jest.clearAllMocks();
  });

  describe('GET /health', () => {
    it('should return 200 when both Postgres and Redis are healthy', async () => {
      postgres.checkHealth.mockResolvedValue(true);
      redisModule.ping.mockResolvedValue(true);

      const res = await request(app).get('/health');
      expect(res.status).toBe(200);
      expect(res.body.status).toBe('healthy');
      expect(res.body.services).toEqual({ postgres: 'up', redis: 'up' });
    });

    it('should return 503 when Postgres is down', async () => {
      postgres.checkHealth.mockResolvedValue(false);
      redisModule.ping.mockResolvedValue(true);

      const res = await request(app).get('/health');
      expect(res.status).toBe(503);
      expect(res.body.status).toBe('degraded');
      expect(res.body.services.postgres).toBe('down');
    });

    it('should return 503 when Redis is down', async () => {
      postgres.checkHealth.mockResolvedValue(true);
      redisModule.ping.mockResolvedValue(false);

      const res = await request(app).get('/health');
      expect(res.status).toBe(503);
      expect(res.body.status).toBe('degraded');
      expect(res.body.services.redis).toBe('down');
    });
  });

  describe('POST /jobs', () => {
    it('should successfully ingest job with 201 Created and priority score', async () => {
      const mockJob = {
        id: 'uuid-1234',
        type: 'send_email',
        priority: 1,
        status: JOB_STATUS.QUEUED,
        created_at: new Date().toISOString()
      };
      jobRepository.createJob.mockResolvedValue(mockJob);
      enqueueModule.enqueueJob.mockResolvedValue({
        jobId: 'uuid-1234',
        score: 10000000001234,
        priority: 1
      });

      const res = await request(app)
        .post('/jobs')
        .send({
          type: 'send_email',
          payload: { to: 'user@example.com' },
          priority: 'HIGH'
        });

      expect(res.status).toBe(201);
      expect(res.body.id).toBe('uuid-1234');
      expect(res.body.status).toBe('QUEUED');
      expect(res.body.priorityScore).toBe(10000000001234);
      expect(jobRepository.createJob).toHaveBeenCalled();
      expect(enqueueModule.enqueueJob).toHaveBeenCalledWith(mockJob);
    });

    it('should reject invalid payload with 400 Bad Request and Zod details', async () => {
      const res = await request(app)
        .post('/jobs')
        .send({
          // missing 'type'
          priority: 'INVALID_PRIORITY'
        });

      expect(res.status).toBe(400);
      expect(res.body.error).toBe('Validation Error');
      expect(res.body.details).toEqual(expect.arrayContaining([
        expect.objectContaining({ field: 'type' })
      ]));
    });

    it('should execute compensating rollback when Redis enqueue fails', async () => {
      const mockJob = {
        id: 'uuid-fail-5678',
        type: 'send_email',
        priority: 2,
        status: JOB_STATUS.QUEUED
      };
      jobRepository.createJob.mockResolvedValue(mockJob);
      enqueueModule.enqueueJob.mockRejectedValue(new Error('Redis connection timeout'));
      jobRepository.updateJobStatus.mockResolvedValue({ id: mockJob.id, status: JOB_STATUS.DEAD });

      const res = await request(app)
        .post('/jobs')
        .send({
          type: 'send_email',
          payload: { to: 'fail@example.com' }
        });

      expect(res.status).toBe(503);
      expect(res.body.error).toBe('Queue backend unavailable');
      expect(jobRepository.updateJobStatus).toHaveBeenCalledWith(
        'uuid-fail-5678',
        expect.objectContaining({
          fromStatus: JOB_STATUS.QUEUED,
          toStatus: JOB_STATUS.DEAD,
          errorMessage: expect.stringContaining('REDIS_ENQUEUE_FAILED')
        })
      );
    });

    it('should handle idempotent job creation when idempotency key exists and job is completed', async () => {
      jobRepository.createJob.mockResolvedValue({
        id: 'uuid-existing',
        type: 'send_email',
        priority: 2,
        status: JOB_STATUS.COMPLETED
      });

      const res = await request(app)
        .post('/jobs')
        .send({
          type: 'send_email',
          payload: { to: 'existing@example.com' },
          idempotencyKey: 'idemp-123'
        });

      expect(res.status).toBe(200);
      expect(res.body.id).toBe('uuid-existing');
      expect(res.body.message).toContain('idempotent');
      expect(enqueueModule.enqueueJob).not.toHaveBeenCalled();
    });
  });

  describe('GET /jobs/:id', () => {
    it('should return job with audit logs when found', async () => {
      jobRepository.getJobById.mockResolvedValue({
        id: 'uuid-1',
        type: 'email',
        audit_logs: [{ to_status: 'QUEUED' }]
      });

      const res = await request(app).get('/jobs/uuid-1');
      expect(res.status).toBe(200);
      expect(res.body.id).toBe('uuid-1');
      expect(res.body.audit_logs).toHaveLength(1);
    });

    it('should return 404 when job not found', async () => {
      jobRepository.getJobById.mockResolvedValue(null);

      const res = await request(app).get('/jobs/missing-uuid');
      expect(res.status).toBe(404);
      expect(res.body.error).toBe('Job not found');
    });
  });

  describe('GET /jobs', () => {
    it('should return paginated jobs list', async () => {
      jobRepository.listJobs.mockResolvedValue({
        total: 1,
        jobs: [{ id: 'uuid-1', type: 'email' }]
      });

      const res = await request(app).get('/jobs?limit=10&offset=0');
      expect(res.status).toBe(200);
      expect(res.body.total).toBe(1);
      expect(res.body.jobs).toHaveLength(1);
    });
  });

  describe('404 Route handling', () => {
    it('should return 404 for unknown endpoints', async () => {
      const res = await request(app).get('/unknown-route');
      expect(res.status).toBe(404);
      expect(res.body.error).toBe('Endpoint not found');
    });
  });
});