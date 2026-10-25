const EventEmitter = require('events');
const childProcess = require('child_process');
const { WorkerPoolManager } = require('../src/workers/manager');
const { gracefulShutdown } = require('../src/server');
const redisModule = require('../src/queue/redis');
const postgres = require('../src/db/postgres');
const jobRepository = require('../src/db/jobRepository');
const { QUEUE_KEYS, JOB_STATUS, IPC_MESSAGES } = require('../src/utils/constants');

jest.mock('child_process');
jest.mock('../src/queue/redis');
jest.mock('../src/db/postgres');
jest.mock('../src/db/jobRepository');

describe('Graceful Shutdown & Chaos Engineering (Milestone 11)', () => {
  let mockRedis;
  let mockChildren;
  let pidCounter;

  function createMockChild() {
    const child = new EventEmitter();
    child.pid = ++pidCounter;
    child.send = jest.fn((msg) => {
      if (msg && msg.type === IPC_MESSAGES.SHUTDOWN) {
        process.nextTick(() => child.emit('exit', 0, null));
      }
    });
    child.kill = jest.fn((sig) => {
      process.nextTick(() => child.emit('exit', sig === 'SIGKILL' ? 137 : 0, sig));
    });
    return child;
  }

  beforeEach(() => {
    jest.clearAllMocks();
    pidCounter = 2000;
    mockChildren = [];

    childProcess.fork.mockImplementation(() => {
      const child = createMockChild();
      mockChildren.push(child);
      return child;
    });

    mockRedis = {
      zrange: jest.fn().mockResolvedValue([]),
      releaseLease: jest.fn().mockResolvedValue(1),
      zrem: jest.fn().mockResolvedValue(1),
      quit: jest.fn().mockResolvedValue('OK')
    };
    redisModule.getRedisClient.mockReturnValue(mockRedis);
    redisModule.closeRedis.mockResolvedValue();
    postgres.drainPool.mockResolvedValue();
  });

  describe('WorkerPoolManager.releaseActiveLeases()', () => {
    it('should unbind active jobs from queue:processing and return to queue:ready upon grace timeout expiration', async () => {
      const manager = new WorkerPoolManager({ workerCount: 0 });
      mockRedis.zrange.mockResolvedValue(['job-stuck-1']);
      jobRepository.getJobById.mockResolvedValue({
        id: 'job-stuck-1',
        priority: 1,
        created_at: new Date(1700000000000).toISOString()
      });
      jobRepository.updateJobStatus.mockResolvedValue({
        id: 'job-stuck-1',
        status: JOB_STATUS.QUEUED
      });

      const released = await manager.releaseActiveLeases();

      expect(released).toBe(1);
      expect(mockRedis.zrange).toHaveBeenCalledWith(QUEUE_KEYS.PROCESSING, 0, -1);
      expect(mockRedis.releaseLease).toHaveBeenCalledWith(
        QUEUE_KEYS.PROCESSING,
        QUEUE_KEYS.READY,
        'job-stuck-1',
        expect.any(String)
      );
      expect(jobRepository.updateJobStatus).toHaveBeenCalledWith(
        'job-stuck-1',
        expect.objectContaining({
          toStatus: JOB_STATUS.QUEUED,
          workerPid: 'shutdown-fallback'
        })
      );
    });

    it('should handle empty processing queue gracefully', async () => {
      const manager = new WorkerPoolManager({ workerCount: 0 });
      mockRedis.zrange.mockResolvedValue([]);

      const released = await manager.releaseActiveLeases();
      expect(released).toBe(0);
      expect(mockRedis.releaseLease).not.toHaveBeenCalled();
    });
  });

  describe('WorkerPoolManager.stop() Grace Period & Fallback', () => {
    it('should wait for workers and execute lease release fallback if workers do not exit in time', async () => {
      const manager = new WorkerPoolManager({ workerCount: 1 });
      manager.start();

      const child = mockChildren[0];
      // Override send so worker IGNORES shutdown and stays alive
      child.send = jest.fn();

      mockRedis.zrange.mockResolvedValue(['in-flight-job-99']);
      jobRepository.getJobById.mockResolvedValue({
        id: 'in-flight-job-99',
        priority: 2,
        created_at: new Date().toISOString()
      });

      // Stop with a short 50ms grace timeout for testing
      await manager.stop(50);

      // Verify SIGKILL was dispatched
      expect(child.kill).toHaveBeenCalledWith('SIGKILL');
      // Verify in-flight lease was released back to ready queue
      expect(mockRedis.releaseLease).toHaveBeenCalledWith(
        QUEUE_KEYS.PROCESSING,
        QUEUE_KEYS.READY,
        'in-flight-job-99',
        expect.any(String)
      );
      expect(manager.workers.size).toBe(0);
    });
  });

  describe('API Server gracefulShutdown', () => {
    it('should close HTTP server, drain Postgres pool, and close Redis connection', async () => {
      const mockServer = {
        close: jest.fn((cb) => cb())
      };

      await gracefulShutdown(mockServer, 'SIGTERM');

      expect(mockServer.close).toHaveBeenCalled();
      expect(postgres.drainPool).toHaveBeenCalled();
      expect(redisModule.closeRedis).toHaveBeenCalled();
    });
  });
});
