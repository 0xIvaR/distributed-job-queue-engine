const { DEFAULTS } = require('../utils/constants');

/**
 * Calculates exponential backoff with Full Random Jitter:
 * temp = min(maxDelayMs, baseDelayMs * 2^attempt)
 * sleep = random(0, temp)
 *
 * @param {number} attempt - Zero-indexed attempt count
 * @param {number} baseDelayMs - Base delay in milliseconds (default: 1000ms)
 * @param {number} maxDelayMs - Maximum delay cap in milliseconds (default: 30000ms)
 * @param {Function} randomFn - Random generator function (defaults to Math.random)
 * @returns {number} Delay in milliseconds
 */
function calculateBackoff(
  attempt,
  baseDelayMs = DEFAULTS.BASE_BACKOFF_MS || 1000,
  maxDelayMs = DEFAULTS.MAX_BACKOFF_MS || 30000,
  randomFn = Math.random
) {
  const safeAttempt = Math.max(0, attempt);
  const factor = Math.pow(2, safeAttempt);
  const temp = Math.min(maxDelayMs, baseDelayMs * factor);
  const jittered = Math.floor(randomFn() * temp);
  return jittered;
}

module.exports = { calculateBackoff };