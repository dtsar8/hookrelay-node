// hookrelay (Node.js implementation): config, migrations, HTTP server.
// Delivery workers are wired in the next stage (worker.js).
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import pg from 'pg';

import { createApp } from './app.js';
import { DEFAULT_RETRY_DELAYS } from './domain.js';
import { Metrics } from './metrics.js';
import { Store, applyMigrations } from './store.js';
import { RateLimiter, startWorkers } from './worker.js';

const HERE = path.dirname(fileURLToPath(import.meta.url));

function envBool(key) {
  return ['1', 'true', 'yes', 'on'].includes((process.env[key] || '').trim().toLowerCase());
}

function envInt(key, def) {
  const v = Number.parseInt(process.env[key] || '', 10);
  return Number.isNaN(v) ? def : v;
}

export function loadConfig() {
  return {
    bindAddr: process.env.BIND_ADDR || '0.0.0.0:8080',
    workers: envInt('WORKERS', 10),
    pollIntervalMs: envInt('POLL_INTERVAL_MS', 500),
    requestTimeoutSec: envInt('REQUEST_TIMEOUT_SECS', 10),
    allowPrivate: envBool('ALLOW_PRIVATE_ENDPOINTS'),
    apiKey: process.env.API_KEY || '',
    maxPayloadBytes: envInt('MAX_PAYLOAD_BYTES', 262144),
    retryDelays: DEFAULT_RETRY_DELAYS,
  };
}

export function maxAttempts(cfg) {
  return cfg.retryDelays.length + 1;
}

async function openPool(dsn) {
  const pool = new pg.Pool({ connectionString: dsn, max: 20 });
  let lastErr;
  for (let attempt = 1; attempt <= 30; attempt++) {
    try {
      await pool.query('SELECT 1');
      return pool;
    } catch (e) {
      lastErr = e;
      console.error(`database not ready (attempt ${attempt}): ${e.message}`);
      await new Promise((r) => setTimeout(r, 2000));
    }
  }
  throw new Error(`cannot connect to database after retries: ${lastErr}`);
}

async function main() {
  const cfg = loadConfig();
  if (!cfg.apiKey) console.error('WARNING: API_KEY not set: API is open');
  if (cfg.allowPrivate) {
    console.error('WARNING: ALLOW_PRIVATE_ENDPOINTS=1: SSRF protection disabled (local dev only)');
  }
  const dsn = process.env.DATABASE_URL
    || 'postgres://rusthook:rusthook@localhost:5432/rusthook';
  const pool = await openPool(dsn);
  await applyMigrations(pool, path.join(HERE, '..', 'migrations'));
  console.log('database migrated');

  const state = { store: new Store(pool), cfg, metrics: new Metrics(), limiter: new RateLimiter() };
  startWorkers(state, cfg.workers);
  const [host, port] = cfg.bindAddr.split(':');
  const server = http.createServer(createApp(state));
  server.listen(Number(port) || 8080, host || '0.0.0.0', () => {
    console.log(`hookrelay-node listening on ${cfg.bindAddr} (workers=${cfg.workers})`);
  });
}

if (import.meta.url === `file://${process.argv[1]}`) {
  main().catch((e) => {
    console.error(e);
    process.exit(1);
  });
}
