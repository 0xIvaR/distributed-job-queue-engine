const express = require('express');
const postgres = require('../../db/postgres');
const redisModule = require('../../queue/redis');

const router = express.Router();

router.get('/', async (req, res) => {
  const [pgHealthy, redisHealthy] = await Promise.all([
    postgres.checkHealth(),
    redisModule.ping()
  ]);

  const isHealthy = pgHealthy && redisHealthy;
  const status = isHealthy ? 'healthy' : 'degraded';
  const statusCode = isHealthy ? 200 : 503;

  return res.status(statusCode).json({
    status,
    timestamp: new Date().toISOString(),
    services: {
      postgres: pgHealthy ? 'up' : 'down',
      redis: redisHealthy ? 'up' : 'down'
    }
  });
});

module.exports = router;