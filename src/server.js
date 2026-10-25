require('dotenv').config();
const express = require('express');
const path = require('path');
const logger = require('./utils/logger');
const healthRoutes = require('./api/routes/health');
const jobsRoutes = require('./api/routes/jobs');
const adminRoutes = require('./api/routes/admin');
const postgres = require('./db/postgres');
const { closeRedis } = require('./queue/redis');
const { errorHandler } = require('./api/middleware/errorHandler');

const app = express();

app.use(express.json());

// Request logging middleware
app.use((req, res, next) => {
  const start = Date.now();
  res.on('finish', () => {
    const duration = Date.now() - start;
    logger.info({
      method: req.method,
      url: req.originalUrl,
      status: res.statusCode,
      duration: `${duration}ms`
    }, 'HTTP Request');
  });
  next();
});

// Static assets for Live Observability Dashboard
app.use('/admin', express.static(path.join(__dirname, '../public/admin')));

// Routes
app.use('/health', healthRoutes);
app.use('/jobs', jobsRoutes);
app.use('/admin', adminRoutes);

// 404 handler
app.use((req, res) => {
  res.status(404).json({ error: 'Endpoint not found' });
});

// Global error handler
app.use(errorHandler);

const PORT = process.env.PORT || 3000;
let serverInstance = null;

async function gracefulShutdown(server, signal = 'SIGTERM') {
  logger.info({ signal }, 'Graceful shutdown initiated for API server');

  if (server) {
    await new Promise((resolve) => {
      server.close(() => {
        logger.info('HTTP server closed; connections drained');
        resolve();
      });
    });
  }

  try {
    await postgres.drainPool();
    logger.info('PostgreSQL connection pool drained');
  } catch (err) {
    logger.error({ err: err.message }, 'Error draining PostgreSQL pool');
  }

  try {
    await closeRedis();
    logger.info('Redis connection closed');
  } catch (err) {
    logger.error({ err: err.message }, 'Error closing Redis client');
  }

  logger.info('API server graceful shutdown completed');
}

if (require.main === module) {
  serverInstance = app.listen(PORT, () => {
    logger.info(`Producer API server running on port ${PORT}`);
  });

  const handleTermination = async (signal) => {
    await gracefulShutdown(serverInstance, signal);
    process.exit(0);
  };

  process.on('SIGTERM', () => handleTermination('SIGTERM'));
  process.on('SIGINT', () => handleTermination('SIGINT'));

  process.on('uncaughtException', async (err) => {
    logger.fatal({ err: err.message, stack: err.stack }, 'Uncaught Exception in API server');
    await gracefulShutdown(serverInstance, 'uncaughtException');
    process.exit(1);
  });

  process.on('unhandledRejection', async (reason) => {
    logger.fatal({ reason }, 'Unhandled Rejection in API server');
    await gracefulShutdown(serverInstance, 'unhandledRejection');
    process.exit(1);
  });
}

module.exports = app;
module.exports.gracefulShutdown = gracefulShutdown;