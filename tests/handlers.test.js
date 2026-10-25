const { emailHandler } = require('../src/workers/handlers/emailHandler');
const { reportHandler } = require('../src/workers/handlers/reportHandler');
const { webhookHandler } = require('../src/workers/handlers/webhookHandler');
const { getHandler } = require('../src/workers/handlers');

describe('Job Handlers Registry (Milestone 7)', () => {
  it('should execute emailHandler successfully', async () => {
    const res = await emailHandler({ id: '1', payload: { to: 'test@example.com' } });
    expect(res.delivered).toBe(true);
    expect(res.to).toBe('test@example.com');
  });

  it('should throw when emailHandler lacks recipient', async () => {
    await expect(emailHandler({ id: '1', payload: {} })).rejects.toThrow('recipient "to" is required');
  });

  it('should simulate transient failure in reportHandler when requested', async () => {
    await expect(reportHandler({ id: '2', payload: { simulateFailure: true } }))
      .rejects.toThrow('database query failure');
  });

  it('should execute reportHandler successfully', async () => {
    const res = await reportHandler({ id: '2', payload: { reportType: 'monthly' } });
    expect(res.generated).toBe(true);
    expect(res.reportType).toBe('monthly');
  });

  it('should execute webhookHandler successfully', async () => {
    const res = await webhookHandler({ id: '3', payload: { url: 'https://api.example.com/webhook' } });
    expect(res.status).toBe(200);
  });

  it('should throw when webhookHandler lacks url', async () => {
    await expect(webhookHandler({ id: '3', payload: {} })).rejects.toThrow('target "url" is required');
  });

  it('should simulate failure in webhookHandler', async () => {
    await expect(webhookHandler({ id: '3', payload: { url: 'https://test.com', simulateFailure: true } }))
      .rejects.toThrow('HTTP 502');
  });

  it('should resolve registered handler by type', () => {
    expect(getHandler('send_email')).toBe(emailHandler);
    expect(getHandler('generate_report')).toBe(reportHandler);
    expect(getHandler('webhook_call')).toBe(webhookHandler);
    expect(getHandler('unknown_job')).toBeNull();
  });
});
