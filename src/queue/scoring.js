const { PRIORITY_TIERS } = require('../utils/constants');

const TIER_MULTIPLIER = 1e13;

function normalizePriority(priority) {
  if (typeof priority === 'number' && [1, 2, 3].includes(priority)) {
    return priority;
  }
  if (typeof priority === 'string') {
    const upper = priority.toUpperCase();
    if (PRIORITY_TIERS[upper]) {
      return PRIORITY_TIERS[upper];
    }
  }
  return PRIORITY_TIERS.NORMAL;
}

function calculateScore(priority, timestampMs = Date.now()) {
  const tier = normalizePriority(priority);
  return (tier * TIER_MULTIPLIER) + timestampMs;
}

function parseScore(score) {
  const tier = Math.floor(score / TIER_MULTIPLIER);
  const timestampMs = score % TIER_MULTIPLIER;
  return {
    tier,
    timestampMs,
    createdAt: new Date(timestampMs)
  };
}

module.exports = {
  TIER_MULTIPLIER,
  normalizePriority,
  calculateScore,
  parseScore
};
