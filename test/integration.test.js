// End-to-end integration test against a real Postgres (DATABASE_URL).
// Skipped when DATABASE_URL is unset. Flow mirrors Rust/Go/Python
// references: signed delivery -> idempotent replay is a no-op -> 500s
// exhaust retries -> DLQ -> replay -> delivered; double replay conflicts.
import assert from 'node:assert/strict';
import http from 'node:http';
import path from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import pg from 'pg';

import { createApp } from '../src/app.js';
import { sign } from '../src/domain.js';
import { Metrics } from '../src/metrics.js';
import { Store, applyMigrations } from '../src/store.js';
import { RateLimiter, startWorkers } from '../src/worker.js';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function req(base, method, p, payload = null) {
  const res = await fetch(base + p, {
    method,
    headers: { 'Content-Type': 'application/json' },
    body: payload === null ? undefined : JSON.stringify(payload),
  });
  const text = await res.text();
  return { status: res.status, json: text ? JSON.parse(text) : null, headers: res.headers };
}

async function waitStatus(base, eventId, want) {
  const deadline = Date.now() + 15000;
  let last = null;
  while (Date.now() < deadline) {
    const { json } = await req(base, 'GET', `/events/${eventId}`);
    last = json.deliveries[0].status;
    if (last === want) return json;
    await sleep(50);
  }
  assert.fail(`timed out waiting ${want}, last=${last}`);
}

test('full delivery flow', { skip: !process.env.DATABASE_URL }, async () => {
  const dsn = process.env.DATABASE_URL;
  const pool = new pg.Pool({ connectionString: dsn, max: 10 });
  const servers = [];
  let workers = null;
  try {
    await applyMigrations(pool, path.join(HERE, '..', 'migrations'));
    await pool.query('TRUNCATE attempts,dlq,deliveries,events,endpoints RESTART IDENTITY CASCADE');

    const cfg = {
      bindAddr: '127.0.0.1:0', workers: 1, pollIntervalMs: 20,
      requestTimeoutSec: 2, allowPrivate: true, apiKey: '',
      maxPayloadBytes: 1_000_000, retryDelays: [0.02, 0.05],
    };
    const state = {
      store: new Store(pool), cfg, metrics: new Metrics(), limiter: new RateLimiter(),
    };
    workers = startWorkers(state, 1);

    const api = http.createServer(createApp(state));
    servers.push(api);
    await new Promise((r) => api.listen(0, '127.0.0.1', r));
    const base = `http://127.0.0.1:${api.address().port}`;

    const received = [];
    let recvStatus = 200;
    const receiver = http.createServer((rq, rs) => {
      const chunks = [];
      rq.on('data', (c) => chunks.push(c));
      rq.on('end', () => {
        received.push({ body: Buffer.concat(chunks), headers: rq.headers });
        rs.writeHead(recvStatus);
        rs.end();
      });
    });
    servers.push(receiver);
    await new Promise((r) => receiver.listen(0, '127.0.0.1', r));
    const hookUrl = `http://127.0.0.1:${receiver.address().port}/hook`;
    const countFor = (eventId) => received.filter((r) => r.headers['x-event-id'] === eventId).length;

    // 1) endpoint
    let r = await req(base, 'POST', '/endpoints', { url: hookUrl, secret: 'test-secret-123' });
    assert.equal(r.status, 201);
    assert.equal(r.json.secret, 'test-secret-123');
    const epId = r.json.id;
    r = await req(base, 'GET', '/endpoints');
    assert.equal('secret' in r.json[0], false);

    // 2) event -> delivered with valid signature
    r = await req(base, 'POST', '/events', {
      type: 'user.created', payload: { hello: 'world' },
      idempotency_key: 'evt-1', endpoint_ids: [epId],
    });
    assert.equal(r.status, 201);
    const evId = r.json.id;
    await waitStatus(base, evId, 'delivered');
    assert.equal(received.length, 1);
    const first = received[0];
    assert.equal(first.headers['x-event-type'], 'user.created');
    const expectedSig = `v1=${sign('test-secret-123', first.headers['x-timestamp'], first.body)}`;
    assert.equal(first.headers['x-signature'], expectedSig);
    assert.deepEqual(JSON.parse(first.body.toString()), { hello: 'world' });

    // 3) idempotent replay
    r = await req(base, 'POST', '/events', {
      type: 'user.created', payload: { hello: 'world' },
      idempotency_key: 'evt-1', endpoint_ids: [epId],
    });
    assert.equal(r.status, 200);
    assert.equal(r.json.id, evId);
    assert.equal(r.headers.get('idempotency-replayed'), 'true');
    await sleep(300);
    assert.equal(countFor(evId), 1);

    // 4) receiver 500 -> DLQ -> replay -> delivered
    recvStatus = 500;
    r = await req(base, 'POST', '/endpoints', { url: hookUrl, secret: 'test-secret-456' });
    assert.equal(r.status, 201);
    const ep2Id = r.json.id;
    r = await req(base, 'POST', '/events', {
      type: 'user.deleted', payload: { id: 7 }, endpoint_ids: [ep2Id],
    });
    assert.equal(r.status, 201);
    const ev2Id = r.json.id;
    const detail = await waitStatus(base, ev2Id, 'dlq');
    assert.equal(detail.deliveries[0].attempt_count, 3);
    assert.equal(countFor(ev2Id), 3);

    r = await req(base, 'GET', '/dlq');
    assert.equal(r.json.length, 1);
    assert.equal(r.json[0].event_id, ev2Id);
    const dlqId = r.json[0].id;

    recvStatus = 200;
    r = await req(base, 'POST', `/dlq/${dlqId}/replay`, {});
    assert.equal(r.status, 200);
    assert.equal(r.json.status, 'pending');
    await waitStatus(base, ev2Id, 'delivered');
    assert.equal(countFor(ev2Id), 4);

    r = await req(base, 'POST', `/dlq/${dlqId}/replay`, {});
    assert.equal(r.status, 409);

    // 5) metrics
    const metricsText = await (await fetch(`${base}/metrics`)).text();
    assert.ok(metricsText.includes('webhook_delivery_total'));
    assert.ok(metricsText.includes(ep2Id));
  } finally {
    if (workers) workers.stop();
    await sleep(80);
    for (const s of servers) {
      s.closeAllConnections?.();
      await new Promise((r) => s.close(r));
    }
    await pool.end();
  }
});
