const fs = require('fs');
const path = require('path');
const Redis = require('ioredis');
const logger = require('../utils/logger');

let redisClient = null;

function registerLuaCommands(client) {
  const claimJobLuaPath = path.join(__dirname, 'lua', 'claimJob.lua');
  if (fs.existsSync(claimJobLuaPath)) {
    const script = fs.readFileSync(claimJobLuaPath, 'utf8');
    client.defineCommand('claimJob', {
      numberOfKeys: 3,
      lua: script
    });
    logger.info('Registered custom Redis Lua command: claimJob');
  }

  const failJobLuaPath = path.join(__dirname, 'lua', 'failJob.lua');
  if (fs.existsSync(failJobLuaPath)) {
    const script = fs.readFileSync(failJobLuaPath, 'utf8');
    client.defineCommand('failJob', {
      numberOfKeys: 3,
      lua: script
    });
    logger.info('Registered custom Redis Lua command: failJob');
  }

  const rateLimiterLuaPath = path.join(__dirname, 'lua', 'rateLimiter.lua');
  if (fs.existsSync(rateLimiterLuaPath)) {
    const script = fs.readFileSync(rateLimiterLuaPath, 'utf8');
    client.defineCommand('rateLimiter', {
      numberOfKeys: 1,
      lua: script
    });
    logger.info('Registered custom Redis Lua command: rateLimiter');
  }

  const releaseLeaseLuaPath = path.join(__dirname, 'lua', 'releaseLease.lua');
  if (fs.existsSync(releaseLeaseLuaPath)) {
    const script = fs.readFileSync(releaseLeaseLuaPath, 'utf8');
    client.defineCommand('releaseLease', {
      numberOfKeys: 2,
      lua: script
    });
    logger.info('Registered custom Redis Lua command: releaseLease');
  }
}

function getRedisClient() {
  if (!redisClient) {
    redisClient = new Redis({
      host: process.env.REDIS_HOST || 'localhost',
      port: parseInt(process.env.REDIS_PORT || '6379', 10),
      retryStrategy(times) {
        const delay = Math.min(times * 100, 3000);
        logger.warn({ times, delay }, 'Redis reconnecting...');
        return delay;
      },
      maxRetriesPerRequest: null,
      enableReadyCheck: true
    });

    registerLuaCommands(redisClient);

    redisClient.on('connect', () => {
      logger.info('Connected to Redis');
    });

    redisClient.on('ready', () => {
      logger.info('Redis connection ready');
    });

    redisClient.on('error', (err) => {
      logger.error({ err }, 'Redis connection error');
    });

    redisClient.on('close', () => {
      logger.warn('Redis connection closed');
    });
  }
  return redisClient;
}

function defineCommand(name, definition) {
  const client = getRedisClient();
  client.defineCommand(name, definition);
  logger.info({ commandName: name }, 'Loaded custom Redis Lua command');
}

async function ping() {
  try {
    const client = getRedisClient();
    const res = await client.ping();
    return res === 'PONG';
  } catch (err) {
    logger.error({ err }, 'Redis ping failed');
    return false;
  }
}

async function closeRedis() {
  if (redisClient) {
    logger.info('Closing Redis client');
    await redisClient.quit();
    redisClient = null;
  }
}

module.exports = {
  getRedisClient,
  defineCommand,
  ping,
  closeRedis
};