#!/usr/bin/env node
require('dotenv').config();
const { getRedisClient, ping } = require('../src/queue/redis');
const postgres = require('../src/db/postgres');
const jobRepository = require('../src/db/jobRepository');
const { enqueueJob } = require('../src/queue/enqueue');
const { PRIORITY_TIERS } = require('../src/utils/constants');
const { runMigrations } = require('../src/db/migrate');
const logger = require('../src/utils/logger');

async function seedDemoBatch() {
  console.log('\n======================================================');
  console.log(' Distributed Job Queue Engine — Demo Batch Ingestion');
  console.log('======================================================');

  const isRedisUp = await ping();
  const isPgUp = await postgres.checkHealth();

  if (!isRedisUp || !isPgUp) {
    console.error('❌ Infrastructure Error: Redis or PostgreSQL is not reachable.');
    console.error('👉 Please start the local containers first using: npm run infra:up\n');
    process.exit(1);
  }

  // Ensure database migrations are applied before seeding
  try {
    await runMigrations();
  } catch (migrationErr) {
    logger.error({ err: migrationErr }, 'Failed to ensure migrations prior to demo batch ingestion');
    process.exit(1);
  }

  const TOTAL_JOBS = 1000;
  console.log(`Ingesting ${TOTAL_JOBS.toLocaleString()} demo jobs across priorities and handlers...`);

  const client = getRedisClient();
  const startTime = Date.now();

  const types = ['email', 'report', 'webhook'];
  const priorityDistribution = [
    { priority: PRIORITY_TIERS.HIGH, count: 200, label: 'HIGH' },
    { priority: PRIORITY_TIERS.NORMAL, count: 500, label: 'NORMAL' },
    { priority: PRIORITY_TIERS.LOW, count: 300, label: 'LOW' }
  ];

  let currentId = 1;
  const jobsToCreate = [];

  for (const group of priorityDistribution) {
    for (let i = 0; i < group.count; i++) {
      const type = types[currentId % types.length];
      const willFail = (currentId % 20 === 0); // 5% intentional failure rate to demonstrate DLQ

      const payload = {
        demoId: currentId,
        type,
        timestamp: new Date().toISOString(),
        simulateFailure: willFail
      };

      if (type === 'email') {
        payload.to = `user_${currentId}@example.com`;
        payload.subject = `Demo Notification #${currentId}`;
      } else if (type === 'report') {
        payload.reportType = 'monthly_metrics';
        payload.rows = 5000;
      } else if (type === 'webhook') {
        payload.url = `https://httpbin.org/post?id=${currentId}`;
        payload.event = 'user.signup';
      }

      jobsToCreate.push({
        type,
        payload,
        priority: group.priority,
        maxRetries: willFail ? 2 : 3
      });

      currentId++;
    }
  }

  // Ingest in chunks of 50
  const CHUNK_SIZE = 50;
  for (let i = 0; i < jobsToCreate.length; i += CHUNK_SIZE) {
    const chunk = jobsToCreate.slice(i, i + CHUNK_SIZE);
    await Promise.all(
      chunk.map(async (jobData) => {
        const persisted = await jobRepository.createJob(jobData);
        await enqueueJob(persisted);
      })
    );
    process.stdout.write(`  -> Ingested ${Math.min(i + CHUNK_SIZE, TOTAL_JOBS)} / ${TOTAL_JOBS} jobs\r`);
  }

  const elapsedSec = ((Date.now() - startTime) / 1000).toFixed(2);
  console.log(`\n\n✔ Successfully ingested ${TOTAL_JOBS} jobs in ${elapsedSec}s!`);
  console.log('👉 Open your browser to view live processing:');
  console.log('   http://localhost:3000/admin\n');

  await postgres.closePool();
  await client.quit();
  process.exit(0);
}

if (require.main === module) {
  seedDemoBatch().catch(err => {
    logger.error({ err }, 'Demo batch ingestion failed');
    process.exit(1);
  });
}

module.exports = { seedDemoBatch };
