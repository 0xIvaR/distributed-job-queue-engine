const logger = require('../../utils/logger');

function errorHandler(err, req, res, next) { // eslint-disable-line no-unused-vars
  logger.error({ err, url: req.originalUrl, method: req.method }, 'Unhandled API Error');

  if (err.status) {
    return res.status(err.status).json({
      error: err.message,
      details: err.details || null
    });
  }

  return res.status(500).json({
    error: 'Internal Server Error',
    message: process.env.NODE_ENV === 'production' ? 'An unexpected error occurred' : err.message
  });
}

module.exports = { errorHandler };
