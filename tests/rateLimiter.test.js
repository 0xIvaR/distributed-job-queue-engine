const request = require('supertest');
const express = require('express');
const { createRateLimiter } = require('../src/api/middleware/rateLimiter');
const redisModule = require('../src/queue/redis');

jest.mock('../src/queue/redis');

describe('Token Bucket Rate Limiter (Milestone 10)', () => {
  let mockRedis;
  let testApp;

  beforeEach(() => {
    jest.clearAllMocks();
    mockRedis = {
      rateLimiter: jest.fn()
    };
    redisModule.getRedisClient.mockReturnValue(mockRedis);

    testApp = express();
    testApp.use(express.json());
    testApp.post(
      '/test-jobs',
      createRateLimiter({ burst: 5, rate: 2 }),
      (req, res) => res.status(201).json({ success: true })
    );
  });

  it('should allow requests within burst capacity and attach rate limit headers', async () => {
    // Lua returns [allowed (1), remaining (4), retryAfter (0)]
    mockRedis.rateLimiter.mockResolvedValue([1, 4, 0]);

    const res = await request(testApp).post('/test-jobs').send({});

    expect(res.status).toBe(201);
    expect(res.body.success).toBe(true);
    expect(res.headers['x-ratelimit-limit']).toBe('5');
    expect(res.headers['x-ratelimit-remaining']).toBe('4');
  });

  it('should return HTTP 429 and Retry-After header when tokens are exhausted', async () => {
    // Lua returns [allowed (0), remaining (0), retryAfter (3)]
    mockRedis.rateLimiter.mockResolvedValue([0, 0, 3]);

    const res = await request(testApp).post('/test-jobs').send({});

    expect(res.status).toBe(429);
    expect(res.headers['retry-after']).toBe('3');
    expect(res.headers['x-ratelimit-remaining']).toBe('0');
    expect(res.body.error).toBe('Too Many Requests');
    expect(res.body.retryAfter).toBe(3);
  });

  it('should fail open and allow request if Redis throws an unexpected error', async () => {
    mockRedis.rateLimiter.mockRejectedValue(new Error('Redis connection refused'));

    const res = await request(testApp).post('/test-jobs').send({});

    expect(res.status).toBe(201);
    expect(res.body.success).toBe(true);
  });
});
