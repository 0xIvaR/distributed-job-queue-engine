const { getRedisClient } = require('../queue/redis');
const { QUEUE_KEYS, JOB_STATUS } = require('../utils/constants');
const jobRepository = require('../db/jobRepository');
const { getHandler } = require('./handlers');
const { handleJobFailure } = require('../retry/retryEngine');
const logger = require('../utils/logger');

class JobTimeoutError extends Error {
  constructor(message, timeoutMs) {
    super(message);
    this.name = 'JobTimeoutError';
    this.timeoutMs = timeoutMs;
  }
}

async function executeJob(job, options = {}) {
  const { timeoutMs = 10000, workerPid = process.pid } = options;
  const handler = getHandler(job.type);

  if (!handler) {
    const err = new Error(`No handler registered for job type: ${job.type}`);
    logger.error({ jobId: job.id, type: job.type }, err.message);
    const failureResult = await handleJobFailure(job, err, { workerPid, durationMs: 0 });
    return { success: false, error: err, failureResult };
  }

  const startTime = Date.now();

  try {
    // 1. Enforce timeout boundary with Promise.race
    const timeoutPromise = new Promise((_, reject) => {
      const timer = setTimeout(() => {
        reject(new JobTimeoutError(`Job exceeded execution timeout of ${timeoutMs}ms`, timeoutMs));
      }, timeoutMs);
      if (timer.unref) timer.unref();
    });

    const result = await Promise.race([
      handler(job),
      timeoutPromise
    ]);

    const durationMs = Date.now() - startTime;

    // 2. Atomic Completion: Remove from queue:processing and update PostgreSQL
    const client = getRedisClient();
    await client.zrem(QUEUE_KEYS.PROCESSING, job.id);

    await jobRepository.updateJobStatus(job.id, {
      fromStatus: JOB_STATUS.RUNNING,
      toStatus: JOB_STATUS.COMPLETED,
      workerPid
    });

    logger.info({ jobId: job.id, durationMs, workerPid }, 'Job successfully completed');
    return { success: true, result, durationMs };
  } catch (err) {
    const durationMs = Date.now() - startTime;
    logger.error({
      jobId: job.id,
      err: err.message,
      stack: err.stack,
      durationMs,
      workerPid
    }, 'Job execution failed');

    // 3. Delegate to retry/DLQ engine
    const failureResult = await handleJobFailure(job, err, { workerPid, durationMs });

    return {
      success: false,
      error: err,
      durationMs,
      failureResult
    };
  }
}

module.exports = {
  executeJob,
  JobTimeoutError
};
