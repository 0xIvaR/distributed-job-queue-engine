const { calculateScore, parseScore } = require('../src/queue/scoring');
const { PRIORITY_TIERS } = require('../src/utils/constants');

describe('Priority Scoring Engine (Milestone 4)', () => {
  it('should ensure HIGH priority has a lower score than NORMAL and LOW', () => {
    const now = Date.now();
    const highScore = calculateScore(PRIORITY_TIERS.HIGH, now);
    const normalScore = calculateScore(PRIORITY_TIERS.NORMAL, now);
    const lowScore = calculateScore(PRIORITY_TIERS.LOW, now);

    expect(highScore).toBeLessThan(normalScore);
    expect(normalScore).toBeLessThan(lowScore);
  });

  it('should guarantee HIGH submitted LATER still pops BEFORE NORMAL submitted EARLIER', () => {
    const earlyTimestamp = 1000000;
    const lateTimestamp = 2000000000; // Much later

    const normalScoreEarly = calculateScore(PRIORITY_TIERS.NORMAL, earlyTimestamp);
    const highScoreLate = calculateScore(PRIORITY_TIERS.HIGH, lateTimestamp);

    expect(highScoreLate).toBeLessThan(normalScoreEarly);
  });

  it('should maintain FIFO ordering within the same priority tier', () => {
    const t1 = 1700000000000;
    const t2 = 1700000001000;

    const score1 = calculateScore(PRIORITY_TIERS.NORMAL, t1);
    const score2 = calculateScore(PRIORITY_TIERS.NORMAL, t2);

    expect(score1).toBeLessThan(score2);
  });

  it('should parse score correctly back to tier and timestamp', () => {
    const ts = 1700000000555;
    const score = calculateScore(PRIORITY_TIERS.HIGH, ts);
    const parsed = parseScore(score);

    expect(parsed.tier).toBe(1);
    expect(parsed.timestampMs).toBe(ts);
    expect(parsed.createdAt.getTime()).toBe(ts);
  });

  it('should never exceed JavaScript MAX_SAFE_INTEGER', () => {
    const futureTimestamp = 2500000000000;
    const maxScore = calculateScore(PRIORITY_TIERS.LOW, futureTimestamp);

    expect(maxScore).toBeLessThan(Number.MAX_SAFE_INTEGER);
  });
});
