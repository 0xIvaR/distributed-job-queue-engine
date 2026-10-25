require('dotenv').config();
const fs = require('fs');
const path = require('path');
const { query, withTransaction, closePool } = require('./postgres');
const logger = require('../utils/logger');

async function runMigrations() {
  logger.info('Starting PostgreSQL database migrations');

  await query(`
    CREATE TABLE IF NOT EXISTS schema_migrations (
      version VARCHAR(255) PRIMARY KEY,
      applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
  `);

  const migrationsDir = path.join(__dirname, 'migrations');
  if (!fs.existsSync(migrationsDir)) {
    logger.warn('No migrations directory found');
    return;
  }

  const files = fs.readdirSync(migrationsDir).filter(f => f.endsWith('.sql')).sort();
  const appliedRes = await query('SELECT version FROM schema_migrations');
  const applied = new Set(appliedRes.rows.map(r => r.version));

  for (const file of files) {
    if (!applied.has(file)) {
      logger.info({ file }, 'Applying migration');
      const sql = fs.readFileSync(path.join(migrationsDir, file), 'utf8');

      await withTransaction(async (client) => {
        await client.query(sql);
        await client.query('INSERT INTO schema_migrations (version) VALUES ($1)', [file]);
      });

      logger.info({ file }, 'Migration applied successfully');
    }
  }

  logger.info('All database migrations completed successfully');
}

if (require.main === module) {
  runMigrations()
    .then(async () => {
      await closePool();
      process.exit(0);
    })
    .catch(async (err) => {
      logger.error({ err }, 'Migration failed');
      await closePool();
      process.exit(1);
    });
}

module.exports = { runMigrations };