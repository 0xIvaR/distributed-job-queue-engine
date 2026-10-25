const postgres = require('./postgres');
const { JOB_STATUS, PRIORITY_TIERS, DEFAULTS } = require('../utils/constants');

async function createJob(jobData, externalClient = null) {
  const {
    type,
    payload = {},
    priority = PRIORITY_TIERS.NORMAL,
    maxRetries = DEFAULTS.MAX_RETRIES,
    idempotencyKey = null
  } = jobData;

  const execute = async (client) => {
    if (idempotencyKey) {
      const existing = await client.query(
        'SELECT * FROM jobs WHERE idempotency_key = $1',
        [idempotencyKey]
      );
      if (existing.rows.length > 0) {
        return existing.rows[0];
      }
    }

    const insertSql = `
      INSERT INTO jobs (type, payload, priority, status, max_retries, idempotency_key)
      VALUES ($1, $2, $3, $4, $5, $6)
      RETURNING *;
    `;
    const res = await client.query(insertSql, [
      type,
      JSON.stringify(payload),
      priority,
      JOB_STATUS.QUEUED,
      maxRetries,
      idempotencyKey
    ]);
    const job = res.rows[0];

    await client.query(
      `INSERT INTO job_audit_logs (job_id, from_status, to_status)
       VALUES ($1, NULL, $2);`,
      [job.id, JOB_STATUS.QUEUED]
    );

    return job;
  };

  if (externalClient) {
    return execute(externalClient);
  }
  return postgres.withTransaction(execute);
}

async function getJobById(id, externalClient = null) {
  const executor = externalClient || postgres;
  const jobRes = await executor.query('SELECT * FROM jobs WHERE id = $1', [id]);
  if (!jobRes || !jobRes.rows || jobRes.rows.length === 0) {
    return null;
  }

  const auditRes = await executor.query(
    'SELECT * FROM job_audit_logs WHERE job_id = $1 ORDER BY created_at ASC',
    [id]
  );
  return {
    ...jobRes.rows[0],
    audit_logs: auditRes ? auditRes.rows : []
  };
}

async function getAuditLogs(jobId, externalClient = null) {
  const executor = externalClient || postgres;
  const auditRes = await executor.query(
    'SELECT * FROM job_audit_logs WHERE job_id = $1 ORDER BY created_at ASC',
    [jobId]
  );
  return auditRes ? auditRes.rows : [];
}

async function updateJobStatus(id, updateData, externalClient = null) {
  const {
    fromStatus = null,
    toStatus,
    workerPid = null,
    errorMessage = null,
    attempts = null
  } = updateData;

  const execute = async (client) => {
    let actualFromStatus = fromStatus;
    if (Array.isArray(fromStatus)) {
      const current = await client.query('SELECT status FROM jobs WHERE id = $1', [id]);
      if (!current || !current.rows || current.rows.length === 0) {
        return null;
      }
      actualFromStatus = current.rows[0].status;
      if (!fromStatus.includes(actualFromStatus)) {
        return null;
      }
    }

    let updateSql = `
      UPDATE jobs
      SET status = $1,
          updated_at = NOW(),
          attempts = COALESCE($2, attempts),
          error_message = COALESCE($3, error_message)
    `;
    const params = [toStatus, attempts, errorMessage, id];
    let paramIndex = 5;

    if (toStatus === JOB_STATUS.RUNNING) {
      updateSql += ', started_at = COALESCE(started_at, NOW())';
    } else if (toStatus === JOB_STATUS.COMPLETED) {
      updateSql += ', completed_at = NOW()';
    } else if (toStatus === JOB_STATUS.DEAD) {
      updateSql += ', failed_at = NOW()';
    }

    updateSql += ' WHERE id = $4';

    if (actualFromStatus && !Array.isArray(actualFromStatus)) {
      updateSql += ` AND status = $${paramIndex}`;
      params.push(actualFromStatus);
    }

    updateSql += ' RETURNING *;';

    const res = await client.query(updateSql, params);
    if (!res || !res.rows || res.rows.length === 0) {
      return null;
    }

    const updatedJob = res.rows[0];

    await client.query(
      `INSERT INTO job_audit_logs (job_id, from_status, to_status, worker_pid, error_message)
       VALUES ($1, $2, $3, $4, $5);`,
      [id, actualFromStatus, toStatus, workerPid, errorMessage]
    );

    return updatedJob;
  };

  if (externalClient) {
    return execute(externalClient);
  }
  return postgres.withTransaction(execute);
}

async function listJobs({ status = null, limit = 50, offset = 0 } = {}) {
  let countSql = 'SELECT COUNT(*) as total FROM jobs';
  let dataSql = 'SELECT * FROM jobs';
  const params = [];

  if (status) {
    params.push(status);
    countSql += ' WHERE status = $1';
    dataSql += ' WHERE status = $1';
  }

  const countRes = await postgres.query(countSql, params);
  const total = countRes && countRes.rows && countRes.rows[0] ? parseInt(countRes.rows[0].total, 10) : 0;

  params.push(limit, offset);
  dataSql += ` ORDER BY created_at DESC LIMIT $${params.length - 1} OFFSET $${params.length}`;

  const res = await postgres.query(dataSql, params);
  return {
    total,
    jobs: res && res.rows ? res.rows : []
  };
}

module.exports = {
  createJob,
  getJobById,
  getAuditLogs,
  updateJobStatus,
  listJobs
};