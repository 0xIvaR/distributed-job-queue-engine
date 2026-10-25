const { getRedisClient } = require('./redis');
const { QUEUE_KEYS, JOB_STATUS, DEFAULTS } = require('../utils/constants');
const jobRepository = require('../db/jobRepository');
const logger = require('../utils/logger');

async function dequeueJob(workerPid = process.pid, leaseTimeoutMs = DEFAULTS.LEASE_TIMEOUT_MS) {
  const client = getRedisClient();
  const now = Date.now();
  const start = Date.now();

  const result = await client.claimJob(
    QUEUE_KEYS.READY,
    QUEUE_KEYS.DELAYED,
    QUEUE_KEYS.PROCESSING,
    now.toString(),
    leaseTimeoutMs.toString()
  );

  if (!result || !result[0]) {
    return null;
  }

  const [jobId, score, leaseExpirationStr] = result;
  const leaseExpiration = parseInt(leaseExpirationStr, 10);
  const latency = Date.now() - start;

  logger.info({
    jobId,
    workerPid,
    score,
    latency: `${latency}ms`,
    leaseExpiration: new Date(leaseExpiration).toISOString()
  }, 'Job claimed from queue via atomic Lua lease');

  // Update PostgreSQL status: QUEUED or RETRYING -> RUNNING
  const job = await jobRepository.updateJobStatus(jobId, {
    fromStatus: [JOB_STATUS.QUEUED, JOB_STATUS.RETRYING],
    toStatus: JOB_STATUS.RUNNING,
    workerPid
  });

  if (!job) {
    logger.warn({ jobId }, 'Job leased from Redis but not found or not in QUEUED/RETRYING status in PostgreSQL');
    return null;
  }

  return {
    job,
    leaseExpiration
  };
}

module.exports = { dequeueJob };