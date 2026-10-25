const express = require('express');
const { validateBody, createJobSchema } = require('../middleware/validate');
const { rateLimiterMiddleware } = require('../middleware/rateLimiter');
const jobRepository = require('../../db/jobRepository');
const { enqueueJob } = require('../../queue/enqueue');
const { getRedisClient } = require('../../queue/redis');
const { JOB_STATUS, QUEUE_KEYS } = require('../../utils/constants');
const logger = require('../../utils/logger');

const router = express.Router();

router.post('/', rateLimiterMiddleware, validateBody(createJobSchema), async (req, res, next) => {
  const { type, payload, priority, maxRetries, idempotencyKey } = req.body;
  let persistedJob = null;

  try {
    // 1. Persist to PostgreSQL (QUEUED status)
    persistedJob = await jobRepository.createJob({
      type,
      payload,
      priority,
      maxRetries,
      idempotencyKey
    });

    // If job was already created due to idempotency key and not in QUEUED state, return existing
    if (idempotencyKey && persistedJob.status !== JOB_STATUS.QUEUED) {
      return res.status(200).json({
        id: persistedJob.id,
        status: persistedJob.status,
        type: persistedJob.type,
        priority: persistedJob.priority,
        message: 'Job already exists (idempotent submission)'
      });
    }

    // 2. Dual-Write to Redis queue:ready with composite float score
    let enqueueResult;
    try {
      enqueueResult = await enqueueJob(persistedJob);
    } catch (redisErr) {
      logger.error({ redisErr, jobId: persistedJob.id }, 'Redis enqueue failed; triggering PostgreSQL compensation rollback');

      // Compensate: mark job as DEAD with error details so it is not orphaned
      await jobRepository.updateJobStatus(persistedJob.id, {
        fromStatus: JOB_STATUS.QUEUED,
        toStatus: JOB_STATUS.DEAD,
        errorMessage: `REDIS_ENQUEUE_FAILED: ${redisErr.message}`
      });

      return res.status(503).json({
        error: 'Queue backend unavailable',
        message: 'Job could not be queued into Redis; transaction compensated',
        jobId: persistedJob.id
      });
    }

    return res.status(201).json({
      id: persistedJob.id,
      status: persistedJob.status,
      type: persistedJob.type,
      priority: persistedJob.priority,
      priorityScore: enqueueResult.score,
      createdAt: persistedJob.created_at
    });
  } catch (err) {
    next(err);
  }
});

router.post('/:id/retry', async (req, res, next) => {
  try {
    const job = await jobRepository.getJobById(req.params.id);
    if (!job) {
      return res.status(404).json({ error: 'Job not found' });
    }

    if (job.status !== JOB_STATUS.DEAD) {
      return res.status(400).json({
        error: 'Invalid Job Status',
        message: `Only DEAD jobs can be replayed from DLQ. Current status: ${job.status}`
      });
    }

    // 1. Remove from DLQ in Redis
    const client = getRedisClient();
    await client.zrem(QUEUE_KEYS.DLQ, job.id);

    // 2. Re-enqueue to ready set with fresh score
    const enqueueResult = await enqueueJob(job);

    // 3. Update PostgreSQL status back to QUEUED
    const updatedJob = await jobRepository.updateJobStatus(job.id, {
      fromStatus: JOB_STATUS.DEAD,
      toStatus: JOB_STATUS.QUEUED,
      attempts: 0,
      errorMessage: null,
      workerPid: process.pid
    });

    logger.info({ jobId: job.id, priorityScore: enqueueResult.score }, 'Operator replayed job from DLQ back to ready queue');

    return res.status(200).json({
      message: 'Job successfully re-queued from Dead Letter Queue',
      job: updatedJob,
      priorityScore: enqueueResult.score
    });
  } catch (err) {
    next(err);
  }
});

router.get('/:id', async (req, res, next) => {
  try {
    const job = await jobRepository.getJobById(req.params.id);
    if (!job) {
      return res.status(404).json({ error: 'Job not found' });
    }
    return res.status(200).json(job);
  } catch (err) {
    next(err);
  }
});

router.get('/', async (req, res, next) => {
  try {
    const { status, limit = 50, offset = 0 } = req.query;
    const result = await jobRepository.listJobs({
      status,
      limit: parseInt(limit, 10),
      offset: parseInt(offset, 10)
    });
    return res.status(200).json(result);
  } catch (err) {
    next(err);
  }
});

module.exports = router;