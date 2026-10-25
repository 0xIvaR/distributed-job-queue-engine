const request = require('supertest');
const app = require('../src/server');
const redisModule = require('../src/queue/redis');
const postgres = require('../src/db/postgres');
const jobRepository = require('../src/db/jobRepository');

jest.mock('../src/queue/redis');
jest.mock('../src/db/postgres');
jest.mock('../src/db/jobRepository');

describe('Admin Metrics API & Live Observability Dashboard (Milestone 10)', () => {
  let mockRedis;

  beforeEach(() => {
    jest.clearAllMocks();
    mockRedis = {
      zcard: jest.fn().mockImplementation((key) => {
        if (key === 'queue:ready') return Promise.resolve(15);
        if (key === 'queue:processing') return Promise.resolve(3);
        if (key === 'queue:delayed') return Promise.resolve(2);
        if (key === 'queue:dlq') return Promise.resolve(1);
        return Promise.resolve(0);
      }),
      hgetall: jest.fn().mockResolvedValue({
        '1001': JSON.stringify({ pid: 1001, state: 'IDLE', currentJobId: null, timestamp: Date.now() }),
        '1002': JSON.stringify({ pid: 1002, state: 'PROCESSING', currentJobId: 'job-1', timestamp: Date.now() })
      })
    };
    redisModule.getRedisClient.mockReturnValue(mockRedis);

    postgres.query.mockResolvedValue({
      rows: [
        { status: 'QUEUED', count: 15 },
        { status: 'RUNNING', count: 3 },
        { status: 'COMPLETED', count: 120 },
        { status: 'DEAD', count: 1 }
      ]
    });

    jobRepository.listJobs.mockResolvedValue({
      total: 1,
      jobs: [
        {
          id: 'dead-job-1',
          type: 'email',
          attempts: 3,
          max_retries: 3,
          error_message: 'Fatal timeout',
          failed_at: new Date().toISOString()
        }
      ]
    });
  });

  describe('GET /admin', () => {
    it('should serve the Live Dashboard HTML document', async () => {
      const res = await request(app).get('/admin/');
      expect(res.status).toBe(200);
      expect(res.text).toContain('Distributed Job Queue');
      expect(res.text).toContain('QueueEngine');
    });
  });

  describe('GET /admin/metrics', () => {
    it('should aggregate Redis queue depths, PostgreSQL status counts, and worker telemetry', async () => {
      const res = await request(app).get('/admin/metrics');

      expect(res.status).toBe(200);
      expect(res.body.queues).toEqual({
        ready: 15,
        processing: 3,
        delayed: 2,
        dlq: 1
      });

      expect(res.body.database.QUEUED).toBe(15);
      expect(res.body.database.RUNNING).toBe(3);
      expect(res.body.database.COMPLETED).toBe(120);
      expect(res.body.database.DEAD).toBe(1);

      expect(res.body.workers.count).toBe(2);
      expect(res.body.workers.items[0].pid).toBe(1001);
      expect(res.body.workers.items[1].pid).toBe(1002);

      expect(res.body.dlq.total).toBe(1);
      expect(res.body.dlq.recent.length).toBe(1);
      expect(res.body.dlq.recent[0].id).toBe('dead-job-1');

      expect(res.body.system).toHaveProperty('uptimeSeconds');
      expect(res.body.system).toHaveProperty('memoryUsageMb');
    });
  });
});
