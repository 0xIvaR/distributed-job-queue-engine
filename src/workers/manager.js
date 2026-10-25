require('dotenv').config();
const childProcess = require('child_process');
const path = require('path');
const { getRedisClient } = require('../queue/redis');
const jobRepository = require('../db/jobRepository');
const { handleJobFailure } = require('../retry/retryEngine');
const { calculateScore } = require('../queue/scoring');
const { QUEUE_KEYS, JOB_STATUS, IPC_MESSAGES, WORKER_STATE, DEFAULTS } = require('../utils/constants');
const logger = require('../utils/logger');

class WorkerPoolManager {
  constructor(options = {}) {
    this.workerCount = options.workerCount || DEFAULTS.WORKER_COUNT;
    this.workerScriptPath = options.workerScriptPath || path.join(__dirname, 'worker.js');
    this.reaperIntervalMs = options.reaperIntervalMs || DEFAULTS.REAPER_INTERVAL_MS;
    this.crashWindowMs = options.crashWindowMs || DEFAULTS.CRASH_WINDOW_MS;
    this.maxCrashCount = options.maxCrashCount || DEFAULTS.MAX_CRASH_COUNT;
    this.crashBackoffMs = options.crashBackoffMs || DEFAULTS.CRASH_BACKOFF_MS;

    this.workers = new Map(); // pid -> { pid, process, state, lastHeartbeat, currentJobId, startedAt }
    this.crashHistory = [];   // Array of timestamps
    this.reaperTimer = null;
    this.isShuttingDown = false;
  }

  start() {
    if (this.isShuttingDown) return;
    logger.info({ workerCount: this.workerCount }, 'Starting worker pool manager');

    for (let i = 0; i < this.workerCount; i++) {
      this.spawnWorker();
    }

    this.startReaper();
  }

  spawnWorker() {
    if (this.isShuttingDown) return null;

    const child = childProcess.fork(this.workerScriptPath, [], {
      env: { ...process.env, WORKER_MANAGED: 'true' },
      silent: false
    });

    const pid = child.pid;
    const workerInfo = {
      pid,
      process: child,
      state: WORKER_STATE.IDLE,
      lastHeartbeat: Date.now(),
      currentJobId: null,
      startedAt: Date.now()
    };

    this.workers.set(pid, workerInfo);

    logger.info({ pid, poolSize: this.workers.size }, 'Spawned worker process');

    child.on('message', (msg) => {
      this.handleWorkerMessage(pid, msg);
    });

    child.on('exit', (code, signal) => {
      this.handleWorkerExit(pid, code, signal);
    });

    return child;
  }

  handleWorkerMessage(pid, msg) {
    if (!msg || !msg.type) return;

    const workerInfo = this.workers.get(pid);
    if (!workerInfo) return;

    switch (msg.type) {
      case IPC_MESSAGES.HEARTBEAT:
        workerInfo.lastHeartbeat = msg.timestamp || Date.now();
        workerInfo.state = msg.state || workerInfo.state;
        workerInfo.currentJobId = msg.currentJobId || null;
        break;

      case IPC_MESSAGES.JOB_STARTED:
        workerInfo.state = WORKER_STATE.PROCESSING;
        workerInfo.currentJobId = msg.jobId;
        logger.info({ pid, jobId: msg.jobId }, 'Worker started processing job');
        break;

      case IPC_MESSAGES.JOB_FINISHED:
        workerInfo.state = WORKER_STATE.IDLE;
        workerInfo.currentJobId = null;
        logger.info({
          pid,
          jobId: msg.jobId,
          success: msg.success,
          durationMs: msg.durationMs
        }, 'Worker finished processing job');
        break;

      default:
        logger.debug({ pid, msg }, 'Received unknown IPC message from worker');
    }
  }

  handleWorkerExit(pid, code, signal) {
    this.workers.delete(pid);
    logger.warn({ pid, code, signal, remainingWorkers: this.workers.size }, 'Worker process exited');

    if (this.isShuttingDown) return;

    const now = Date.now();
    this.crashHistory.push(now);

    // Prune crashes older than crashWindowMs
    this.crashHistory = this.crashHistory.filter(t => now - t <= this.crashWindowMs);

    let delayMs = 0;
    if (this.crashHistory.length > this.maxCrashCount) {
      const excess = this.crashHistory.length - this.maxCrashCount;
      delayMs = Math.min(30000, this.crashBackoffMs * Math.pow(2, excess));
      logger.error({
        crashCount: this.crashHistory.length,
        delayMs
      }, 'High worker crash frequency detected; applying crash-loop backoff before respawn');
    }

    if (delayMs > 0) {
      const timer = setTimeout(() => {
        if (!this.isShuttingDown && this.workers.size < this.workerCount) {
          this.spawnWorker();
        }
      }, delayMs);
      if (timer.unref) timer.unref();
    } else {
      if (this.workers.size < this.workerCount) {
        this.spawnWorker();
      }
    }
  }

  startReaper() {
    if (this.reaperTimer) return;
    this.reaperTimer = setInterval(() => {
      this.reapStalledJobs().catch(err => {
        logger.error({ err }, 'Error during stalled job reaper execution');
      });
    }, this.reaperIntervalMs);

    if (this.reaperTimer.unref) {
      this.reaperTimer.unref();
    }
    logger.info({ intervalMs: this.reaperIntervalMs }, 'Stalled job zombie reaper started');
  }

  stopReaper() {
    if (this.reaperTimer) {
      clearInterval(this.reaperTimer);
      this.reaperTimer = null;
    }
  }

  async reapStalledJobs() {
    const client = getRedisClient();
    const now = Date.now();

    // Find all jobs whose lease expiration in queue:processing is <= now
    const expiredJobIds = await client.zrangebyscore(QUEUE_KEYS.PROCESSING, 0, now);

    if (!expiredJobIds || expiredJobIds.length === 0) {
      return { reapedCount: 0, jobs: [] };
    }

    logger.warn({ count: expiredJobIds.length, expiredJobIds }, 'Detected expired leases in queue:processing; reaping stalled jobs');

    const reapedJobs = [];

    for (const jobId of expiredJobIds) {
      try {
        const job = await jobRepository.getJobById(jobId);

        if (!job) {
          await client.zrem(QUEUE_KEYS.PROCESSING, jobId);
          logger.warn({ jobId }, 'Removed orphaned job with no database record from queue:processing');
          continue;
        }

        if (job.status === JOB_STATUS.RUNNING) {
          const failureResult = await handleJobFailure(
            job,
            new Error('Job lease expired (worker stalled or crashed)'),
            { workerPid: 'reaper', durationMs: DEFAULTS.LEASE_TIMEOUT_MS }
          );
          reapedJobs.push({ jobId, result: failureResult });
        } else {
          // Status in DB is already terminal (or retried), just remove from processing
          await client.zrem(QUEUE_KEYS.PROCESSING, jobId);
        }
      } catch (err) {
        logger.error({ jobId, err: err.message }, 'Failed to reap stalled job');
      }
    }

    return { reapedCount: reapedJobs.length, jobs: reapedJobs };
  }

  getStatus() {
    const workers = [];
    for (const [pid, info] of this.workers.entries()) {
      workers.push({
        pid,
        state: info.state,
        lastHeartbeat: info.lastHeartbeat,
        currentJobId: info.currentJobId,
        startedAt: info.startedAt
      });
    }
    return {
      workerCount: this.workerCount,
      activeWorkers: workers.length,
      crashesInWindow: this.crashHistory.length,
      workers
    };
  }

  async releaseActiveLeases() {
    try {
      const client = getRedisClient();
      const activeJobIds = await client.zrange(QUEUE_KEYS.PROCESSING, 0, -1);
      if (!activeJobIds || activeJobIds.length === 0) return 0;

      logger.warn({ count: activeJobIds.length, activeJobIds }, 'Releasing active worker leases back to ready queue due to shutdown timeout');

      let releasedCount = 0;
      for (const jobId of activeJobIds) {
        try {
          const job = await jobRepository.getJobById(jobId);
          if (job) {
            const score = calculateScore(job.priority || 2, new Date(job.created_at).getTime());
            await client.releaseLease(
              QUEUE_KEYS.PROCESSING,
              QUEUE_KEYS.READY,
              jobId,
              score.toString()
            );

            await jobRepository.updateJobStatus(jobId, {
              fromStatus: [JOB_STATUS.RUNNING, JOB_STATUS.QUEUED, JOB_STATUS.RETRYING],
              toStatus: JOB_STATUS.QUEUED,
              errorMessage: 'Graceful shutdown grace timeout expired; job returned to ready queue',
              workerPid: 'shutdown-fallback'
            });
            releasedCount++;
          } else {
            await client.zrem(QUEUE_KEYS.PROCESSING, jobId);
          }
        } catch (itemErr) {
          logger.error({ jobId, err: itemErr.message }, 'Failed to release lease during shutdown');
        }
      }
      return releasedCount;
    } catch (err) {
      logger.error({ err: err.message }, 'Error during releaseActiveLeases');
      return 0;
    }
  }

  async stop(graceTimeoutMs = 10000) {
    this.isShuttingDown = true;
    this.stopReaper();
    logger.info({ activeWorkers: this.workers.size }, 'Shutting down worker pool manager');

    const exitPromises = [];

    for (const [, workerInfo] of this.workers.entries()) {
      exitPromises.push(new Promise((resolve) => {
        let resolved = false;

        const timeout = setTimeout(() => {
          if (!resolved) {
            resolved = true;
            logger.warn({ pid: workerInfo.pid }, 'Worker failed to finish in-flight job within grace period; force-terminating');
            try {
              workerInfo.process.kill('SIGKILL');
            } catch (e) {
              // ignore
            }
            resolve();
          }
        }, graceTimeoutMs);

        if (timeout.unref) timeout.unref();

        workerInfo.process.once('exit', () => {
          if (!resolved) {
            resolved = true;
            clearTimeout(timeout);
            resolve();
          }
        });

        // Send graceful shutdown signal via IPC
        try {
          workerInfo.process.send({ type: IPC_MESSAGES.SHUTDOWN });
        } catch (e) {
          try {
            workerInfo.process.kill('SIGTERM');
          } catch (err) {
            // ignore
          }
        }
      }));
    }

    await Promise.all(exitPromises);

    // Lease release fallback: if any jobs remain in processing queue, return them to ready queue
    await this.releaseActiveLeases();

    this.workers.clear();
    logger.info('All worker processes shut down successfully');
  }
}

if (require.main === module) {
  const manager = new WorkerPoolManager();
  manager.start();

  const handleSignal = async (sig) => {
    logger.info({ signal: sig }, 'Received shutdown signal in master manager');
    await manager.stop();
    process.exit(0);
  };

  process.on('SIGINT', () => handleSignal('SIGINT'));
  process.on('SIGTERM', () => handleSignal('SIGTERM'));

  process.on('uncaughtException', async (err) => {
    logger.fatal({ err: err.message, stack: err.stack }, 'Uncaught Exception in worker manager');
    await manager.stop();
    process.exit(1);
  });

  process.on('unhandledRejection', async (reason) => {
    logger.fatal({ reason }, 'Unhandled Rejection in worker manager');
    await manager.stop();
    process.exit(1);
  });
}

module.exports = { WorkerPoolManager };