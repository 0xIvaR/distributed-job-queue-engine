const { getRedisClient } = require('../queue/redis');
const { QUEUE_KEYS, JOB_STATUS } = require('../utils/constants');
const jobRepository = require('../db/jobRepository');
const { calculateBackoff } = require('./backoff');
const logger = require('../utils/logger');

async function handleJobFailure(job, err, options = {}) {
  const { workerPid = process.pid, durationMs = 0 } = options;
  const currentAttempts = (job.attempts || 0) + 1;
  const maxRetries = job.max_retries !== undefined ? job.max_retries : 3;
  const isExhausted = currentAttempts >= maxRetries;
  const now = Date.now();

  const client = getRedisClient();

  if (isExhausted) {
    // 1. Move to DLQ in Redis
    await client.failJob(
      QUEUE_KEYS.PROCESSING,
      QUEUE_KEYS.DELAYED,
      QUEUE_KEYS.DLQ,
      job.id,
      '1',
      '0',
      now.toString()
    );

    // 2. Update PostgreSQL status to DEAD
    await jobRepository.updateJobStatus(job.id, {
      fromStatus: JOB_STATUS.RUNNING,
      toStatus: JOB_STATUS.DEAD,
      attempts: currentAttempts,
      errorMessage: err.message,
      workerPid
    });

    logger.warn({
      jobId: job.id,
      attempts: currentAttempts,
      maxRetries,
      workerPid,
      durationMs,
      err: err.message
    }, 'Job retries exhausted; routed to Dead Letter Queue (DLQ)');

    return {
      status: JOB_STATUS.DEAD,
      attempts: currentAttempts,
      isExhausted: true
    };
  } else {
    // 1. Calculate jittered backoff delay
    const delayMs = calculateBackoff(currentAttempts);
    const delayScore = now + delayMs;

    // 2. Move to delayed queue in Redis
    await client.failJob(
      QUEUE_KEYS.PROCESSING,
      QUEUE_KEYS.DELAYED,
      QUEUE_KEYS.DLQ,
      job.id,
      '0',
      delayScore.toString(),
      now.toString()
    );

    // 3. Update PostgreSQL status to RETRYING
    await jobRepository.updateJobStatus(job.id, {
      fromStatus: JOB_STATUS.RUNNING,
      toStatus: JOB_STATUS.RETRYING,
      attempts: currentAttempts,
      errorMessage: err.message,
      workerPid
    });

    logger.info({
      jobId: job.id,
      attempts: currentAttempts,
      maxRetries,
      delayMs,
      nextRetryAt: new Date(delayScore).toISOString(),
      workerPid
    }, 'Job failed; scheduled for retry in delayed queue');

    return {
      status: JOB_STATUS.RETRYING,
      attempts: currentAttempts,
      delayMs,
      nextRetryAt: delayScore,
      isExhausted: false
    };
  }
}

module.exports = { handleJobFailure };
