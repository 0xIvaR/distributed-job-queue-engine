const EventEmitter = require('events');
const childProcess = require('child_process');
const { WorkerPoolManager } = require('../src/workers/manager');
const redisModule = require('../src/queue/redis');
const jobRepository = require('../src/db/jobRepository');
const retryEngine = require('../src/retry/retryEngine');
const { IPC_MESSAGES, WORKER_STATE, JOB_STATUS, QUEUE_KEYS } = require('../src/utils/constants');

jest.mock('child_process');
jest.mock('../src/queue/redis');
jest.mock('../src/db/jobRepository');
jest.mock('../src/retry/retryEngine');

describe('Worker Pool Manager & Zombie Reaper (Milestone 9)', () => {
  let mockRedis;
  let mockChildren;
  let pidCounter;

  function createMockChildProcess() {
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
    pidCounter = 1000;
    mockChildren = [];

    childProcess.fork.mockImplementation(() => {
      const child = createMockChildProcess();
      mockChildren.push(child);
      return child;
    });

    mockRedis = {
      zrangebyscore: jest.fn().mockResolvedValue([]),
      zrem: jest.fn().mockResolvedValue(1)
    };
    redisModule.getRedisClient.mockReturnValue(mockRedis);
  });

  describe('Worker Pool Initialization & Registry', () => {
    it('should spawn WORKER_COUNT isolated worker processes and track them in registry', () => {
      const manager = new WorkerPoolManager({ workerCount: 3 });
      manager.start();

      expect(childProcess.fork).toHaveBeenCalledTimes(3);
      expect(manager.workers.size).toBe(3);

      const status = manager.getStatus();
      expect(status.workerCount).toBe(3);
      expect(status.activeWorkers).toBe(3);
      expect(status.workers[0].state).toBe(WORKER_STATE.IDLE);

      manager.stop();
    });
  });

  describe('IPC Message Protocol', () => {
    let manager;
    let child1;

    beforeEach(() => {
      manager = new WorkerPoolManager({ workerCount: 1 });
      manager.start();
      child1 = mockChildren[0];
    });

    afterEach(async () => {
      await manager.stop();
    });

    it('should update worker registry upon receiving HEARTBEAT message', () => {
      const heartbeatPayload = {
        type: IPC_MESSAGES.HEARTBEAT,
        pid: child1.pid,
        state: WORKER_STATE.PROCESSING,
        currentJobId: 'job-xyz-123',
        timestamp: 1700000000000
      };

      child1.emit('message', heartbeatPayload);

      const workerInfo = manager.workers.get(child1.pid);
      expect(workerInfo.state).toBe(WORKER_STATE.PROCESSING);
      expect(workerInfo.currentJobId).toBe('job-xyz-123');
      expect(workerInfo.lastHeartbeat).toBe(1700000000000);
    });

    it('should transition worker state to PROCESSING on JOB_STARTED and back to IDLE on JOB_FINISHED', () => {
      // 1. Send JOB_STARTED
      child1.emit('message', {
        type: IPC_MESSAGES.JOB_STARTED,
        pid: child1.pid,
        jobId: 'job-batch-1',
        timestamp: Date.now()
      });

      let workerInfo = manager.workers.get(child1.pid);
      expect(workerInfo.state).toBe(WORKER_STATE.PROCESSING);
      expect(workerInfo.currentJobId).toBe('job-batch-1');

      // 2. Send JOB_FINISHED
      child1.emit('message', {
        type: IPC_MESSAGES.JOB_FINISHED,
        pid: child1.pid,
        jobId: 'job-batch-1',
        success: true,
        durationMs: 42,
        timestamp: Date.now()
      });

      workerInfo = manager.workers.get(child1.pid);
      expect(workerInfo.state).toBe(WORKER_STATE.IDLE);
      expect(workerInfo.currentJobId).toBeNull();
    });
  });

  describe('Crash Auto-Respawn & Crash-Loop Backoff', () => {
    it('should auto-respawn a crashed worker to maintain pool count', () => {
      const manager = new WorkerPoolManager({ workerCount: 2 });
      manager.start();

      expect(manager.workers.size).toBe(2);
      const initialChildren = [...mockChildren];
      const deadChild = initialChildren[0];

      // Simulate crash with exit code 1
      deadChild.emit('exit', 1, null);

      expect(manager.workers.has(deadChild.pid)).toBe(false);
      expect(manager.workers.size).toBe(2);
      expect(mockChildren.length).toBe(3); // 2 initial + 1 replacement

      manager.stop();
    });

    it('should throttle respawn with exponential backoff when crash threshold exceeded', () => {
      jest.useFakeTimers();

      const manager = new WorkerPoolManager({
        workerCount: 1,
        maxCrashCount: 2,
        crashWindowMs: 30000,
        crashBackoffMs: 1000
      });
      manager.start();

      const child = mockChildren[0];

      // Crash 1 (under threshold)
      child.emit('exit', 1, null);
      expect(mockChildren.length).toBe(2);

      // Crash 2 (at threshold)
      const child2 = mockChildren[1];
      child2.emit('exit', 1, null);
      expect(mockChildren.length).toBe(3);

      // Crash 3 (exceeds threshold by 1: delay = 1000 * 2^1 = 2000ms)
      const child3 = mockChildren[2];
      child3.emit('exit', 1, null);

      // Should NOT have respawned immediately
      expect(mockChildren.length).toBe(3);

      // Advance timers by backoff delay
      jest.advanceTimersByTime(2000);

      // Now should have respawned
      expect(mockChildren.length).toBe(4);

      manager.stop();
      jest.useRealTimers();
    });
  });

  describe('Zombie Reaper (Stalled Job Recovery)', () => {
    let manager;

    beforeEach(() => {
      manager = new WorkerPoolManager({ workerCount: 0 });
    });

    afterEach(async () => {
      await manager.stop();
    });

    it('should reap expired leases from queue:processing and route through retryEngine', async () => {
      mockRedis.zrangebyscore.mockResolvedValue(['job-stalled-1']);
      jobRepository.getJobById.mockResolvedValue({
        id: 'job-stalled-1',
        status: JOB_STATUS.RUNNING,
        attempts: 1,
        max_retries: 3
      });
      retryEngine.handleJobFailure.mockResolvedValue({
        status: JOB_STATUS.RETRYING,
        attempts: 2
      });

      const res = await manager.reapStalledJobs();

      expect(mockRedis.zrangebyscore).toHaveBeenCalledWith(
        QUEUE_KEYS.PROCESSING,
        0,
        expect.any(Number)
      );
      expect(jobRepository.getJobById).toHaveBeenCalledWith('job-stalled-1');
      expect(retryEngine.handleJobFailure).toHaveBeenCalledWith(
        expect.objectContaining({ id: 'job-stalled-1' }),
        expect.any(Error),
        expect.objectContaining({ workerPid: 'reaper' })
      );
      expect(res.reapedCount).toBe(1);
    });

    it('should cleanly remove orphaned Redis job with no database record', async () => {
      mockRedis.zrangebyscore.mockResolvedValue(['ghost-job-999']);
      jobRepository.getJobById.mockResolvedValue(null);

      const res = await manager.reapStalledJobs();

      expect(mockRedis.zrem).toHaveBeenCalledWith(QUEUE_KEYS.PROCESSING, 'ghost-job-999');
      expect(retryEngine.handleJobFailure).not.toHaveBeenCalled();
      expect(res.reapedCount).toBe(0);
    });

    it('should return empty result if no leases are expired', async () => {
      mockRedis.zrangebyscore.mockResolvedValue([]);

      const res = await manager.reapStalledJobs();
      expect(res.reapedCount).toBe(0);
      expect(res.jobs).toEqual([]);
    });
  });

  describe('Graceful Pool Shutdown', () => {
    it('should broadcast SHUTDOWN IPC message to all child processes and drain pool', async () => {
      const manager = new WorkerPoolManager({ workerCount: 2 });
      manager.start();

      const children = [...mockChildren];
      expect(manager.workers.size).toBe(2);

      await manager.stop(500);

      expect(children[0].send).toHaveBeenCalledWith({ type: IPC_MESSAGES.SHUTDOWN });
      expect(children[1].send).toHaveBeenCalledWith({ type: IPC_MESSAGES.SHUTDOWN });

      expect(manager.workers.size).toBe(0);
      expect(manager.isShuttingDown).toBe(true);
    });
  });
});
