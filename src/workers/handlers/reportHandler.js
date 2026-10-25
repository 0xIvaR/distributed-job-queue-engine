const logger = require('../../utils/logger');

async function reportHandler(job) {
  const { reportType = 'daily_summary', dateRange = 'last_24h', simulateFailure = false, delayMs = 0 } = job.payload || {};

  if (delayMs > 0) {
    await new Promise(resolve => setTimeout(resolve, delayMs));
  }

  if (simulateFailure) {
    throw new Error('Simulated database query failure during report compilation');
  }

  logger.info({ jobId: job.id, reportType, dateRange }, 'Report compiled successfully');
  return { generated: true, reportType, rowCount: 1500, compiledAt: new Date().toISOString() };
}

module.exports = { reportHandler };