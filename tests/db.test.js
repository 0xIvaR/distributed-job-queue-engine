const { createJob, updateJobStatus, getJobById, getAuditLogs, listJobs } = require('../src/db/jobRepository');
const postgres = require('../src/db/postgres');
const { JOB_STATUS } = require('../src/utils/constants');

jest.mock('../src/db/postgres');

describe('Job Repository Layer (Milestone 3)', () => {
  let mockClient;

  beforeEach(() => {
    mockClient = {
      query: jest.fn()
    };
    postgres.withTransaction.mockImplementation((callback) => callback(mockClient));
    postgres.query = jest.fn();
  });

  it('should create a job and record initial audit log', async () => {
    mockClient.query
      .mockResolvedValueOnce({ rows: [{ id: 'uuid-1', status: 'QUEUED', type: 'email' }] }) // insert job
      .mockResolvedValueOnce({ rows: [{ id: 1 }] }); // insert audit log

    const job = await createJob({
      type: 'email',
      payload: { to: 'a@b.com' }
    });

    expect(job.id).toBe('uuid-1');
    expect(mockClient.query).toHaveBeenCalledTimes(2);
    expect(mockClient.query.mock.calls[0][0]).toContain('INSERT INTO jobs');
    expect(mockClient.query.mock.calls[1][0]).toContain('INSERT INTO job_audit_logs');
  });

  it('should handle idempotent job creation when idempotency key exists', async () => {
    mockClient.query.mockResolvedValueOnce({ rows: [{ id: 'existing-uuid', idempotency_key: 'key-123' }] });

    const job = await createJob({
      type: 'email',
      payload: { to: 'a@b.com' },
      idempotencyKey: 'key-123'
    });

    expect(job.id).toBe('existing-uuid');
    expect(mockClient.query).toHaveBeenCalledTimes(1);
    expect(mockClient.query.mock.calls[0][0]).toContain('SELECT * FROM jobs WHERE idempotency_key');
  });

  it('should transition job status and record audit log with worker PID', async () => {
    mockClient.query
      .mockResolvedValueOnce({ rows: [{ id: 'uuid-1', status: JOB_STATUS.RUNNING }] })
      .mockResolvedValueOnce({ rows: [{ id: 2 }] });

    const updated = await updateJobStatus('uuid-1', {
      fromStatus: JOB_STATUS.QUEUED,
      toStatus: JOB_STATUS.RUNNING,
      workerPid: 1234
    });

    expect(updated.status).toBe(JOB_STATUS.RUNNING);
    expect(mockClient.query).toHaveBeenCalledTimes(2);
    expect(mockClient.query.mock.calls[0][0]).toContain('UPDATE jobs');
    expect(mockClient.query.mock.calls[1][0]).toContain('INSERT INTO job_audit_logs');
    expect(mockClient.query.mock.calls[1][1]).toEqual(['uuid-1', JOB_STATUS.QUEUED, JOB_STATUS.RUNNING, 1234, null]);
  });

  it('should get job by id with attached audit logs', async () => {
    postgres.query
      .mockResolvedValueOnce({ rows: [{ id: 'uuid-1', type: 'email' }] })
      .mockResolvedValueOnce({ rows: [{ id: 1, to_status: 'QUEUED' }] });

    const job = await getJobById('uuid-1');

    expect(job.id).toBe('uuid-1');
    expect(job.audit_logs).toHaveLength(1);
  });

  it('should return null when job is not found', async () => {
    postgres.query.mockResolvedValueOnce({ rows: [] });

    const job = await getJobById('non-existent');

    expect(job).toBeNull();
  });

  it('should list jobs with pagination', async () => {
    postgres.query
      .mockResolvedValueOnce({ rows: [{ total: '5' }] })
      .mockResolvedValueOnce({ rows: [{ id: '1' }, { id: '2' }] });

    const res = await listJobs({ limit: 2, offset: 0 });

    expect(res.total).toBe(5);
    expect(res.jobs).toHaveLength(2);
  });

  it('should get audit logs for a job', async () => {
    postgres.query.mockResolvedValueOnce({ rows: [{ id: 1 }, { id: 2 }] });

    const logs = await getAuditLogs('uuid-1');

    expect(logs).toHaveLength(2);
  });
});
