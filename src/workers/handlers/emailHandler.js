const logger = require('../../utils/logger');

async function emailHandler(job) {
  const { to, subject = 'Notification', template = 'default', simulateFailure = false, delayMs = 0 } = job.payload || {};

  if (!to) {
    throw new Error('Email recipient "to" is required');
  }

  if (delayMs > 0) {
    await new Promise(resolve => setTimeout(resolve, delayMs));
  }

  if (simulateFailure) {
    throw new Error('Simulated transient email SMTP connection failure');
  }

  logger.info({ jobId: job.id, to, subject, template }, 'Email sent successfully');
  return { delivered: true, to, sentAt: new Date().toISOString() };
}

module.exports = { emailHandler };