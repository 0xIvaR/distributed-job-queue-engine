const { getRedisClient } = require('../../queue/redis');
const { DEFAULTS } = require('../../utils/constants');
const logger = require('../../utils/logger');

function createRateLimiter(options = {}) {
  const burstCapacity = options.burst || DEFAULTS.RATE_LIMIT_BURST || 20;
  const ratePerSecond = options.rate || DEFAULTS.RATE_LIMIT_PER_SECOND || 10;
  const keyPrefix = options.keyPrefix || 'rate_limit:';

  return async (req, res, next) => {
    try {
      const client = getRedisClient();
      const ip = req.ip || (req.connection && req.connection.remoteAddress) || '127.0.0.1';
      const bucketKey = `${keyPrefix}${ip}`;
      const nowMs = Date.now();
      const cost = 1;

      const result = await client.rateLimiter(
        bucketKey,
        burstCapacity.toString(),
        ratePerSecond.toString(),
        nowMs.toString(),
        cost.toString()
      );

      if (!result || !Array.isArray(result)) {
        return next();
      }

      const [allowed, remaining, retryAfter] = result;

      res.setHeader('X-RateLimit-Limit', burstCapacity);
      res.setHeader('X-RateLimit-Remaining', Math.max(0, parseInt(remaining, 10)));

      if (parseInt(allowed, 10) === 1) {
        return next();
      }

      const retryAfterSec = Math.max(1, parseInt(retryAfter, 10));
      res.setHeader('Retry-After', retryAfterSec);

      logger.warn({ ip, remaining, retryAfterSec }, 'Rate limit exceeded on request');

      return res.status(429).json({
        error: 'Too Many Requests',
        message: `Rate limit exceeded. Try again in ${retryAfterSec} second(s).`,
        retryAfter: retryAfterSec
      });
    } catch (err) {
      logger.error({ err: err.message }, 'Rate limiter middleware failed; failing open');
      return next();
    }
  };
}

const rateLimiterMiddleware = createRateLimiter();

module.exports = {
  createRateLimiter,
  rateLimiterMiddleware
};
