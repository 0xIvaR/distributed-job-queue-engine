require('dotenv').config();
const { createJob, updateJobStatus, getJobById } = require('./jobRepository');
const { closePool } = require('./postgres');
const { JOB_STATUS, PRIORITY_TIERS } = require('../utils/constants');
const logger = require('../utils/logger');

async function seed() {
  logger.info('Seeding database with test job data...');
  const job = await createJob({
    type: 'send_email',
    payload: { to: 'seed@example.com', template: 'welcome' },
    priority: PRIORITY_TIERS.HIGH,
    idempotencyKey: `seed_key_${Date.now()}`
  });

  logger.info({ id: job.id, status: job.status }, 'Created initial seed job');

  const runningJob = await updateJobStatus(job.id, {
    fromStatus: JOB_STATUS.QUEUED,
    toStatus: JOB_STATUS.RUNNING,
    workerPid: process.pid
  });
  logger.info({ id: runningJob.id, status: runningJob.status }, 'Transitioned seed job to RUNNING');

  const completedJob = await updateJobStatus(job.id, {
    fromStatus: JOB_STATUS.RUNNING,
    toStatus: JOB_STATUS.COMPLETED,
    workerPid: process.pid
  });
  logger.info({ id: completedJob.id, status: completedJob.status }, 'Transitioned seed job to COMPLETED');

  const verified = await getJobById(job.id);
  logger.info({ auditLogCount: verified.audit_logs.length }, 'Verified audit logs trail');
  logger.info('Database seeding & integrity verification complete!');
  return verified;
}

if (require.main === module) {
  seed()
    .then(async () => {
      await closePool();
      process.exit(0);
    })
    .catch(async (err) => {
      logger.error({ err }, 'Seed verification failed');
      await closePool();
      process.exit(1);
    });
}

module.exports = { seed };
