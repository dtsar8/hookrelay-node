// Delivery workers: poll Postgres for due deliveries, POST with HMAC,
// record the attempt, then retry / DLQ per policy.
// Delivery is at-least-once: receivers dedupe on X-Event-Id.
import {
  hostBlocked, isRetryableStatus, isSuccess, jittered, randomJitterFactor,
  retryDelay, sign, validateUrl,
} from './domain.js';
import { maxAttempts } from './main.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** Per-endpoint fixed-window limiter (in-memory; single-process assumption). */
export class RateLimiter {
  constructor() {
    this.hits = new Map();
  }

  tryAcquire(endpointId, perMin) {
    if (!perMin || perMin <= 0) return true;
    const now = Date.now();
    const cutoff = now - 60000;
    const q = (this.hits.get(endpointId) || []).filter((t) => t >= cutoff);
    if (q.length >= perMin) {
      this.hits.set(endpointId, q);
      return false;
    }
    q.push(now);
    this.hits.set(endpointId, q);
    return true;
  }
}

async function readExcerpt(resp) {
  try {
    const reader = resp.body.getReader();
    const chunks = [];
    let total = 0;
    while (total < 8192) {
      const { done, value } = await reader.read();
      if (done) break;
      chunks.push(value);
      total += value.length;
    }
    await reader.cancel().catch(() => {});
    const text = Buffer.concat(chunks).toString('utf8');
    return text ? text.slice(0, 1024) : null;
  } catch {
    return null;
  }
}

function elapsedMs(started) {
  return Math.min(Date.now() - started, 2 ** 31 - 1);
}

async function failOutcome(state, d, outcome, retryable) {
  const { store, cfg, metrics } = state;
  metrics.inc(d.endpoint_id, 'failed');
  const delay = retryable ? retryDelay(cfg.retryDelays, outcome.attempt_number) : null;
  try {
    if (delay !== null) {
      const when = new Date(Date.now() + jittered(delay, randomJitterFactor()) * 1000);
      await store.recordFailure(outcome, { retryAt: when });
      return;
    }
    const reason = retryable
      ? `max attempts exhausted (${outcome.attempt_number}/${maxAttempts(cfg)})`
      : `permanent failure: ${outcome.error || 'unknown'}`;
    metrics.inc(d.endpoint_id, 'dlq');
    console.log(`delivery moved to DLQ delivery=${d.id} attempt=${outcome.attempt_number} reason=${reason}`);
    await store.recordFailure(outcome, { dlqReason: reason });
  } catch (e) {
    console.error(`record_failure delivery=${d.id} failed: ${e.message}`);
  }
}

export async function processDelivery(state, d) {
  const { store, cfg, metrics, limiter } = state;
  const attemptNumber = d.attempt_count + 1;
  const started = Date.now();

  const failFast = async (errorText, retryable, code = null, excerpt = null) => {
    await failOutcome(state, d, {
      delivery_id: d.id, event_id: d.event_id, endpoint_id: d.endpoint_id,
      attempt_number: attemptNumber, response_code: code,
      response_excerpt: excerpt, error: errorText, latency_ms: elapsedMs(started),
    }, retryable);
  };

  if (!d.endpoint_active) {
    await store.cancelDelivery(d.id, 'endpoint disabled');
    return;
  }
  try {
    await validateUrl(d.endpoint_url, cfg.allowPrivate);
  } catch (e) {
    await failFast(e.message, false);
    return;
  }
  if (d.rate_limit_per_min != null
      && !limiter.tryAcquire(d.endpoint_id, d.rate_limit_per_min)) {
    await store.reschedule(d.id, new Date(Date.now() + 1000));
    return;
  }

  const body = Buffer.from(JSON.stringify(d.payload));
  const timestamp = String(Math.floor(Date.now() / 1000));
  const headers = {
    'Content-Type': 'application/json',
    'X-Signature': `v1=${sign(d.endpoint_secret, timestamp, body)}`,
    'X-Timestamp': timestamp,
    'X-Event-Id': d.event_id,
    'X-Event-Type': d.event_type,
    'X-Delivery-Id': d.id,
    'X-Attempt': String(attemptNumber),
  };
  if (d.idempotency_key) headers['X-Idempotency-Key'] = d.idempotency_key;

  let resp;
  let url = d.endpoint_url;
  try {
    for (let redirects = 0; ; redirects++) {
      resp = await fetch(url, {
        method: 'POST',
        headers,
        body,
        redirect: 'manual',
        signal: AbortSignal.timeout(cfg.requestTimeoutSec * 1000),
      });
      const location = resp.headers.get('location');
      const isRedirect = resp.status >= 300 && resp.status < 400 && location;
      if (!isRedirect) break;
      if (redirects >= 3) break; // surface the 3xx response as permanent failure
      const next = new URL(location, url);
      if (!cfg.allowPrivate && hostBlocked(next.hostname)) break;
      url = next.href;
    }
  } catch (e) {
    await failFast(`transport error: ${e.message}`, true);
    return;
  }

  const excerpt = await readExcerpt(resp);
  const code = resp.status;
  metrics.observe((Date.now() - started) / 1000);
  if (isSuccess(code)) {
    metrics.inc(d.endpoint_id, 'delivered');
    try {
      await store.recordSuccess({
        delivery_id: d.id, event_id: d.event_id, endpoint_id: d.endpoint_id,
        attempt_number: attemptNumber, response_code: code,
        response_excerpt: excerpt, error: null, latency_ms: elapsedMs(started),
      });
      console.log(`delivered delivery=${d.id} attempt=${attemptNumber} code=${code}`);
    } catch (e) { // will redeliver (at-least-once)
      console.error(`record_success delivery=${d.id} failed: ${e.message}`);
    }
    return;
  }
  await failFast(`HTTP ${code}`, isRetryableStatus(code), code, excerpt);
}

async function runWorker(state, id, controller) {
  const { store, cfg } = state;
  while (!controller.stopped) {
    let batch;
    try {
      batch = await store.claimDeliveries(1);
    } catch (e) {
      console.error(`worker ${id} claim failed: ${e.message}`);
      await sleep(1000);
      continue;
    }
    if (!batch.length) {
      await sleep(cfg.pollIntervalMs);
      continue;
    }
    for (const d of batch) {
      try {
        await processDelivery(state, d);
      } catch (e) { // never let one delivery kill the worker loop
        console.error(`worker ${id} delivery ${d.id} crashed: ${e.message}`);
      }
    }
  }
}

/** Start `count` worker loops; returns a controller with stop() (for tests). */
export function startWorkers(state, count) {
  const controller = { stopped: false };
  const loops = [];
  for (let i = 0; i < count; i++) loops.push(runWorker(state, i, controller));
  return {
    stop: () => { controller.stopped = true; },
    done: Promise.allSettled(loops),
  };
}
