require('dotenv').config();
const { dequeueJob } = require('../queue/dequeue');
const { executeJob } = require('./executor');
const { getRedisClient } = require('../queue/redis');
const { DEFAULTS, IPC_MESSAGES, WORKER_STATE } = require('../utils/constants');
const logger = require('../utils/logger');

class Worker {
  constructor(options = {}) {
    this.workerPid = options.workerPid || process.pid;
    this.pollIntervalMs = options.pollIntervalMs || DEFAULTS.IDLE_POLL_INTERVAL_MS;
    this.currentBackoffMs = this.pollIntervalMs;
    this.maxBackoffMs = options.maxBackoffMs || 5000;
    this.heartbeatIntervalMs = options.heartbeatIntervalMs || DEFAULTS.HEARTBEAT_INTERVAL_MS;
    this.isRunning = false;
    this.timer = null;
    this.heartbeatTimer = null;
    this.state = WORKER_STATE.STOPPED;
    this.currentJobId = null;
  }

  sendIPC(message) {
    if (typeof process.send === 'function') {
      try {
        process.send(message);
      } catch (err) {
        logger.warn({ err: err.message, workerPid: this.workerPid }, 'Failed to send IPC message to master');
      }
    }
  }

  async syncRedisHeartbeat() {
    try {
      const client = getRedisClient();
      await client.hset(
        'workers:heartbeats',
        this.workerPid.toString(),
        JSON.stringify({
          pid: this.workerPid,
          state: this.state,
          currentJobId: this.currentJobId,
          timestamp: Date.now()
        })
      );
    } catch (err) {
      // Ignore if Redis is mocked or temporarily unavailable
    }
  }

  async clearRedisHeartbeat() {
    try {
      const client = getRedisClient();
      await client.hdel('workers:heartbeats', this.workerPid.toString());
    } catch (err) {
      // Ignore
    }
  }

  startHeartbeat() {
    if (this.heartbeatTimer) return;
    this.syncRedisHeartbeat().catch(() => {});
    this.heartbeatTimer = setInterval(() => {
      this.sendIPC({
        type: IPC_MESSAGES.HEARTBEAT,
        pid: this.workerPid,
        state: this.state,
        currentJobId: this.currentJobId,
        timestamp: Date.now()
      });
      this.syncRedisHeartbeat().catch(() => {});
    }, this.heartbeatIntervalMs);

    if (this.heartbeatTimer.unref) {
      this.heartbeatTimer.unref();
    }
  }

  stopHeartbeat() {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    this.clearRedisHeartbeat().catch(() => {});
  }

  async processNext() {
    if (!this.isRunning) return;

    try {
      const lease = await dequeueJob(this.workerPid);

      if (lease && lease.job) {
        // Reset idle backoff on successful pickup
        this.currentBackoffMs = this.pollIntervalMs;
        this.state = WORKER_STATE.PROCESSING;
        this.currentJobId = lease.job.id;

        this.sendIPC({
          type: IPC_MESSAGES.JOB_STARTED,
          pid: this.workerPid,
          jobId: lease.job.id,
          timestamp: Date.now()
        });

        const result = await executeJob(lease.job, { workerPid: this.workerPid });

        this.sendIPC({
          type: IPC_MESSAGES.JOB_FINISHED,
          pid: this.workerPid,
          jobId: lease.job.id,
          success: result && result.success !== false,
          durationMs: result ? result.durationMs : 0,
          timestamp: Date.now()
        });

        this.state = WORKER_STATE.IDLE;
        this.currentJobId = null;
      } else {
        // Queue was empty: apply exponential idle backoff
        this.currentBackoffMs = Math.min(this.currentBackoffMs * 1.5, this.maxBackoffMs);
      }
    } catch (err) {
      this.state = WORKER_STATE.IDLE;
      this.currentJobId = null;
      logger.error({ err, workerPid: this.workerPid }, 'Error in worker loop iteration');
    }

    if (this.isRunning) {
      this.timer = setTimeout(() => this.processNext(), this.currentBackoffMs);
    }
  }

  start() {
    if (this.isRunning) return;
    this.isRunning = true;
    this.state = WORKER_STATE.IDLE;
    this.startHeartbeat();
    logger.info({ workerPid: this.workerPid }, 'Worker polling loop started');
    this.processNext();
  }

  stop() {
    this.isRunning = false;
    this.state = WORKER_STATE.STOPPED;
    this.currentJobId = null;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    this.stopHeartbeat();
    logger.info({ workerPid: this.workerPid }, 'Worker polling loop stopped');
  }
}

if (require.main === module) {
  const worker = new Worker();
  worker.start();

  const shutdown = () => {
    worker.stop();
    process.exit(0);
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);

  process.on('message', (msg) => {
    if (msg && msg.type === IPC_MESSAGES.SHUTDOWN) {
      shutdown();
    }
  });
}

module.exports = { Worker };