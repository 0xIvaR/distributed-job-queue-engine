const express = require('express');
const path = require('path');
const { getRedisClient } = require('../../queue/redis');
const postgres = require('../../db/postgres');
const jobRepository = require('../../db/jobRepository');
const { QUEUE_KEYS, JOB_STATUS } = require('../../utils/constants');
const logger = require('../../utils/logger');

const router = express.Router();

// Serves the Live Dashboard HTML
router.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, '../../../public/admin/index.html'));
});

// Returns aggregated real-time metrics for dashboard polling
router.get('/metrics', async (req, res, next) => {
  try {
    const client = getRedisClient();
    const now = Date.now();

    // 1. Redis Queue Depths
    const [readyCount, delayedCount, processingCount, dlqCount] = await Promise.all([
      client.zcard(QUEUE_KEYS.READY).catch(() => 0),
      client.zcard(QUEUE_KEYS.DELAYED).catch(() => 0),
      client.zcard(QUEUE_KEYS.PROCESSING).catch(() => 0),
      client.zcard(QUEUE_KEYS.DLQ).catch(() => 0)
    ]);

    // 2. PostgreSQL Status Counts
    let pgStatusCounts = {
      QUEUED: 0,
      RUNNING: 0,
      RETRYING: 0,
      COMPLETED: 0,
      DEAD: 0
    };

    try {
      const pgRes = await postgres.query(
        'SELECT status, COUNT(*)::int as count FROM jobs GROUP BY status;'
      );
      if (pgRes && pgRes.rows) {
        for (const row of pgRes.rows) {
          if (row.status in pgStatusCounts) {
            pgStatusCounts[row.status] = parseInt(row.count, 10);
          }
        }
      }
    } catch (pgErr) {
      logger.warn({ err: pgErr.message }, 'Failed to query PostgreSQL status counts for admin metrics');
    }

    // 3. Worker Cluster Telemetry
    let activeWorkers = [];
    try {
      const rawWorkers = await client.hgetall('workers:heartbeats');
      if (rawWorkers) {
        for (const [, jsonStr] of Object.entries(rawWorkers)) {
          try {
            const parsed = JSON.parse(jsonStr);
            // Ignore heartbeats older than 10 seconds
            if (now - parsed.timestamp <= 10000) {
              activeWorkers.push(parsed);
            }
          } catch (e) {
            // Ignore parse errors
          }
        }
      }
    } catch (workerErr) {
      logger.warn({ err: workerErr.message }, 'Failed to fetch worker heartbeats from Redis');
    }

    // Sort workers by PID
    activeWorkers.sort((a, b) => a.pid - b.pid);

    // 4. DLQ Recent Jobs for Dashboard Inspector
    let recentDeadJobs = [];
    try {
      const deadJobsResult = await jobRepository.listJobs({
        status: JOB_STATUS.DEAD,
        limit: 10,
        offset: 0
      });
      recentDeadJobs = deadJobsResult.jobs || [];
    } catch (deadErr) {
      logger.warn({ err: deadErr.message }, 'Failed to fetch dead jobs list');
    }

    const payload = {
      timestamp: now,
      system: {
        uptimeSeconds: Math.floor(process.uptime()),
        memoryUsageMb: Math.round(process.memoryUsage().heapUsed / 1024 / 1024),
        nodeVersion: process.version
      },
      queues: {
        ready: readyCount,
        delayed: delayedCount,
        processing: processingCount,
        dlq: dlqCount
      },
      database: pgStatusCounts,
      workers: {
        count: activeWorkers.length,
        items: activeWorkers
      },
      dlq: {
        total: dlqCount,
        recent: recentDeadJobs
      }
    };

    return res.status(200).json(payload);
  } catch (err) {
    next(err);
  }
});

module.exports = router;
