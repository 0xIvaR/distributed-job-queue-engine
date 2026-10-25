const { enqueueJob } = require('../src/queue/enqueue');
const redisModule = require('../src/queue/redis');
const { QUEUE_KEYS } = require('../src/utils/constants');

jest.mock('../src/queue/redis');

describe('Queue Enqueue Engine (Milestone 4)', () => {
  let mockPipeline;
  let mockRedis;

  beforeEach(() => {
    mockPipeline = {
      zadd: jest.fn().mockReturnThis(),
      hset: jest.fn().mockReturnThis(),
      expire: jest.fn().mockReturnThis(),
      exec: jest.fn().mockResolvedValue([[null, 1], [null, 1], [null, 1]])
    };

    mockRedis = {
      pipeline: jest.fn().mockReturnValue(mockPipeline)
    };

    redisModule.getRedisClient.mockReturnValue(mockRedis);
  });

  it('should enqueue job into queue:ready and cache metadata', async () => {
    const job = {
      id: 'test-uuid-1234',
      type: 'send_email',
      priority: 1,
      payload: { to: 'test@example.com' }
    };

    const res = await enqueueJob(job);

    expect(res.jobId).toBe(job.id);
    expect(mockRedis.pipeline).toHaveBeenCalled();
    expect(mockPipeline.zadd).toHaveBeenCalledWith(
      QUEUE_KEYS.READY,
      expect.any(Number),
      job.id
    );
    expect(mockPipeline.hset).toHaveBeenCalledWith(
      `${QUEUE_KEYS.JOB_PREFIX}${job.id}`,
      expect.objectContaining({ id: job.id, type: job.type })
    );
    expect(mockPipeline.exec).toHaveBeenCalled();
  });
});