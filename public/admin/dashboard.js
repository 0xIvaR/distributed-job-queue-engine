// public/admin/dashboard.js
document.addEventListener('DOMContentLoaded', () => {
  const statUptime = document.getElementById('statUptime');
  const statMemory = document.getElementById('statMemory');
  const statCompleted = document.getElementById('statCompleted');
  const statActiveWorkers = document.getElementById('statActiveWorkers');

  const countReady = document.getElementById('countReady');
  const countProcessing = document.getElementById('countProcessing');
  const countDelayed = document.getElementById('countDelayed');
  const countDLQ = document.getElementById('countDLQ');

  const workerBadge = document.getElementById('workerBadge');
  const workersContainer = document.getElementById('workersContainer');

  const dlqBadge = document.getElementById('dlqBadge');
  const dlqTableBody = document.getElementById('dlqTableBody');

  const connStatus = document.getElementById('connStatus');
  const connText = document.getElementById('connText');
  const refreshBtn = document.getElementById('refreshBtn');
  const toast = document.getElementById('toast');

  let isFetching = false;

  function showToast(message, isError = false) {
    toast.textContent = message;
    toast.style.borderColor = isError ? 'var(--accent-rose)' : 'var(--accent-cyan)';
    toast.classList.remove('hidden');
    setTimeout(() => {
      toast.classList.add('hidden');
    }, 3000);
  }

  function formatUptime(seconds) {
    if (seconds < 60) return `${seconds}s`;
    const mins = Math.floor(seconds / 60);
    const secs = seconds % 60;
    if (mins < 60) return `${mins}m ${secs}s`;
    const hrs = Math.floor(mins / 60);
    return `${hrs}h ${mins % 60}m`;
  }

  function formatTimeAgo(timestamp) {
    const elapsedSec = Math.max(0, Math.floor((Date.now() - timestamp) / 1000));
    return `${elapsedSec}s ago`;
  }

  async function replayJob(jobId, btn) {
    btn.disabled = true;
    btn.textContent = 'Replaying...';
    try {
      const res = await fetch(`/jobs/${jobId}/retry`, { method: 'POST' });
      const data = await res.json();
      if (res.ok) {
        showToast(`Job ${jobId.substring(0, 8)}... replayed back to ready queue!`);
        fetchMetrics();
      } else {
        showToast(data.message || data.error || 'Failed to replay job', true);
        btn.disabled = false;
        btn.textContent = '⚡ Replay';
      }
    } catch (err) {
      showToast('Network error replaying job', true);
      btn.disabled = false;
      btn.textContent = '⚡ Replay';
    }
  }

  async function fetchMetrics() {
    if (isFetching) return;
    isFetching = true;

    try {
      const res = await fetch('/admin/metrics');
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();

      // 1. Connection Indicator
      connText.textContent = 'LIVE (1s poll)';
      connStatus.querySelector('.status-dot').style.backgroundColor = 'var(--accent-green)';
      connStatus.querySelector('.status-dot').style.boxShadow = '0 0 8px var(--accent-green)';

      // 2. Telemetry
      statUptime.textContent = formatUptime(data.system.uptimeSeconds);
      statMemory.textContent = `${data.system.memoryUsageMb} MB`;
      statCompleted.textContent = (data.database && data.database.COMPLETED) || 0;
      statActiveWorkers.textContent = data.workers.count;

      // 3. Queue Depths
      countReady.textContent = data.queues.ready;
      countProcessing.textContent = data.queues.processing;
      countDelayed.textContent = data.queues.delayed;
      countDLQ.textContent = data.queues.dlq;

      // 4. Workers
      workerBadge.textContent = `${data.workers.count} Workers Online`;
      if (!data.workers.items || data.workers.items.length === 0) {
        workersContainer.innerHTML = '<div class="empty-state">No active workers currently reporting heartbeats.</div>';
      } else {
        workersContainer.innerHTML = data.workers.items.map(w => {
          const isProcessing = w.state === 'PROCESSING';
          const badgeClass = isProcessing ? 'badge-processing' : 'badge-idle';
          const jobText = w.currentJobId ? `Job: <code>${w.currentJobId.substring(0, 8)}...</code>` : 'Idle (polling queue)';

          return `
            <div class="worker-card">
              <div class="worker-top">
                <span class="worker-pid">PID ${w.pid}</span>
                <span class="worker-badge ${badgeClass}">${w.state}</span>
              </div>
              <div class="worker-job">${jobText}</div>
              <div class="worker-footer">
                <span>Heartbeat:</span>
                <span>${formatTimeAgo(w.timestamp)}</span>
              </div>
            </div>
          `;
        }).join('');
      }

      // 5. DLQ Table
      dlqBadge.textContent = `${data.dlq.total} Dead Jobs`;
      if (!data.dlq.recent || data.dlq.recent.length === 0) {
        dlqTableBody.innerHTML = `
          <tr>
            <td colspan="6" class="text-center text-muted" style="padding: 2rem;">
              No dead jobs in DLQ. All systems operational!
            </td>
          </tr>
        `;
      } else {
        dlqTableBody.innerHTML = data.dlq.recent.map(job => {
          const failedTime = job.failed_at ? new Date(job.failed_at).toLocaleTimeString() : 'N/A';
          const errMsg = job.error_message ? job.error_message.substring(0, 40) + '...' : 'Unknown error';

          return `
            <tr>
              <td><code>${job.id.substring(0, 8)}...</code></td>
              <td><span class="badge">${job.type}</span></td>
              <td>${job.attempts} / ${job.max_retries}</td>
              <td class="text-danger" title="${job.error_message || ''}">${errMsg}</td>
              <td>${failedTime}</td>
              <td style="text-align: right;">
                <button class="btn btn-sm btn-replay" data-id="${job.id}">⚡ Replay</button>
              </td>
            </tr>
          `;
        }).join('');

        // Attach replay click handlers
        dlqTableBody.querySelectorAll('.btn-replay').forEach(btn => {
          btn.addEventListener('click', () => {
            const id = btn.getAttribute('data-id');
            replayJob(id, btn);
          });
        });
      }
    } catch (err) {
      connText.textContent = 'OFFLINE';
      connStatus.querySelector('.status-dot').style.backgroundColor = 'var(--accent-rose)';
      connStatus.querySelector('.status-dot').style.boxShadow = '0 0 8px var(--accent-rose)';
    } finally {
      isFetching = false;
    }
  }

  // Initial fetch and start 1s polling loop
  fetchMetrics();
  setInterval(fetchMetrics, 1000);

  refreshBtn.addEventListener('click', () => {
    fetchMetrics();
    showToast('Refreshed metrics');
  });
});
