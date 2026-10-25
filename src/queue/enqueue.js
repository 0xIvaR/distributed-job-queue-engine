const { getRedisClient } = require('./redis');
const { calculateScore } = require('./scoring');
const { QUEUE_KEYS } = require('../utils/constants');
const logger = require('../utils/logger');

async function enqueueJob(job) {
  const client = getRedisClient();
  const score = calculateScore(job.priority);
  const metadataKey = `${QUEUE_KEYS.JOB_PREFIX}${job.id}`;

  const pipeline = client.pipeline();
  pipeline.zadd(QUEUE_KEYS.READY, score, job.id);
  pipeline.hset(metadataKey, {
    id: job.id,
    type: job.type || 'default',
    priority: String(job.priority),
    score: score.toString(),
    enqueuedAt: Date.now().toString()
  });
  pipeline.expire(metadataKey, 86400 * 7); // 7 days retention

  const results = await pipeline.exec();
  for (const [err] of results) {
    if (err) {
      logger.error({ err, jobId: job.id }, 'Redis pipeline failed during enqueue');
      throw err;
    }
  }

  logger.info({ jobId: job.id, score, priority: job.priority }, 'Job enqueued to ready set');
  return {
    jobId: job.id,
    score,
    priority: job.priority
  };
}

module.exports = { enqueueJob };