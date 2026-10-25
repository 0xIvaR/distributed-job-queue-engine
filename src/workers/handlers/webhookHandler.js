const logger = require('../../utils/logger');

async function webhookHandler(job) {
  const { url, payload = {}, simulateFailure = false, delayMs = 0 } = job.payload || {};

  if (!url) {
    throw new Error('Webhook target "url" is required');
  }

  if (delayMs > 0) {
    await new Promise(resolve => setTimeout(resolve, delayMs));
  }

  if (simulateFailure) {
    throw new Error('Simulated HTTP 502 Bad Gateway from webhook endpoint');
  }

  logger.info({ jobId: job.id, url, payloadKeys: Object.keys(payload) }, 'Webhook delivered successfully');
  return { status: 200, response: 'OK', deliveredAt: new Date().toISOString() };
}

module.exports = { webhookHandler };
