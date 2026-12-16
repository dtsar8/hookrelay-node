// HTTP API: routing, handlers, auth, SSE stream. Transport is node:http.
import crypto from 'node:crypto';

import {
  ALREADY_REPLAYED, NOT_FOUND, OK,
} from './store.js';
import {
  STATUS_PENDING, generateSecret, isTerminal, validateUrl,
} from './domain.js';

class HttpError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function sendJson(res, status, obj, extraHeaders = {}) {
  const body = JSON.stringify(obj);
  res.writeHead(status, { 'Content-Type': 'application/json', ...extraHeaders });
  res.end(body);
}

function sendError(res, status, code, message) {
  sendJson(res, status, { error: { code, message } });
}

async function readBody(req, limit) {
  const chunks = [];
  let total = 0;
  for await (const chunk of req) {
    total += chunk.length;
    if (total > limit) {
      throw new HttpError(413, 'payload_too_large', 'request body too large');
    }
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}

async function readJson(req, limit) {
  const raw = await readBody(req, limit);
  try {
    return JSON.parse(raw.toString('utf8') || '{}');
  } catch (e) {
    throw new HttpError(400, 'bad_request', `invalid JSON: ${e.message}`);
  }
}

function endpointView(row, secret = null) {
  const view = {
    id: row.id,
    url: row.url,
    active: row.active,
    rate_limit_per_min: row.rate_limit_per_min,
    created_at: row.created_at,
  };
  if (row.description != null) view.description = row.description;
  if (secret != null) view.secret = secret;
  return view;
}

function deliveryView(row, attempts = null) {
  const view = {
    id: row.id,
    endpoint_id: row.endpoint_id,
    status: row.status,
    attempt_count: row.attempt_count,
    next_attempt_at: row.next_attempt_at,
    last_error: row.last_error,
  };
  if (attempts && attempts.length) view.attempts = attempts;
  return view;
}

function eventView(row, deliveries = null) {
  const view = {
    id: row.id,
    type: row.event_type,
    payload: row.payload,
    idempotency_key: row.idempotency_key,
    created_at: row.created_at,
  };
  if (deliveries && deliveries.length) view.deliveries = deliveries;
  return view;
}

function pageParams(url) {
  let limit = Number.parseInt(url.searchParams.get('limit') || '50', 10);
  let offset = Number.parseInt(url.searchParams.get('offset') || '0', 10);
  if (Number.isNaN(limit)) limit = 50;
  if (Number.isNaN(offset)) offset = 0;
  return { limit: Math.max(1, Math.min(200, limit)), offset: Math.max(0, offset) };
}

/**
 * createApp(state) -> async (req, res) handler for http.createServer.
 * state: { store, cfg, metrics } (worker/limiter added by main in stage 4).
 */
export function createApp(state) {
  const { store, cfg, metrics } = state;

  function authorized(req) {
    if (!cfg.apiKey) return true;
    const auth = req.headers.authorization || '';
    let provided = '';
    if (auth.startsWith('Bearer ')) provided = auth.slice(7);
    else if (auth.startsWith('bearer ')) provided = auth.slice(7);
    else if (req.headers['x-api-key']) provided = req.headers['x-api-key'];
    const a = Buffer.from(provided);
    const b = Buffer.from(cfg.apiKey);
    return a.length === b.length && crypto.timingSafeEqual(a, b);
  }

  async function createEndpoint(req, res) {
    const body = await readJson(req, 1 << 20);
    try {
      await validateUrl(body.url || '', cfg.allowPrivate);
    } catch (e) {
      return sendError(res, 400, 'bad_request', e.message);
    }
    if (body.secret != null && String(body.secret).length < 8) {
      return sendError(res, 400, 'bad_request', 'secret must be at least 8 characters');
    }
    if (body.rate_limit_per_min != null && body.rate_limit_per_min <= 0) {
      return sendError(res, 400, 'bad_request', 'rate_limit_per_min must be positive');
    }
    const secret = body.secret ?? generateSecret();
    const row = await store.createEndpoint(
      body.url, secret, body.description ?? null, body.rate_limit_per_min ?? null);
    return sendJson(res, 201, endpointView(row, secret));
  }

  async function createEvent(req, res) {
    const body = await readJson(req, cfg.maxPayloadBytes);
    const eventType = String(body.type || '').trim();
    if (!eventType || eventType.length > 128) {
      return sendError(res, 400, 'bad_request', 'type must be 1..128 characters');
    }
    if (!('payload' in body)) {
      return sendError(res, 400, 'bad_request', 'payload is required');
    }
    const idem = (req.headers['idempotency-key'] || '').trim()
      || String(body.idempotency_key || '').trim() || null;

    let endpointIds = Array.isArray(body.endpoint_ids) ? body.endpoint_ids : [];
    if (endpointIds.length) {
      const seen = new Set();
      const resolved = [];
      for (const eid of endpointIds) {
        if (seen.has(eid)) continue;
        seen.add(eid);
        const ep = await store.getEndpoint(eid);
        if (!ep) return sendError(res, 400, 'bad_request', `unknown endpoint ${eid}`);
        if (!ep.active) return sendError(res, 400, 'bad_request', `endpoint ${eid} is inactive`);
        resolved.push(eid);
      }
      endpointIds = resolved;
    } else {
      endpointIds = (await store.listEndpoints()).filter((e) => e.active).map((e) => e.id);
    }
    if (!endpointIds.length) {
      return sendError(res, 400, 'bad_request',
        'no target endpoints: register an endpoint first (POST /endpoints)');
    }

    const { event, deliveries, replay } = await store.createEventWithDeliveries(
      eventType, body.payload, idem, endpointIds);
    const view = eventView(event, deliveries.map((d) => deliveryView(d)));
    if (replay) {
      return sendJson(res, 200, view, { 'Idempotency-Replayed': 'true' });
    }
    return sendJson(res, 201, view);
  }

  async function eventSse(req, res, eventId) {
    const ev = await store.getEvent(eventId);
    if (!ev) return sendError(res, 404, 'not_found', 'event not found');
    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
    });
    const interval = Math.max(50, cfg.pollIntervalMs);
    const sent = new Set();
    while (!res.writableEnded && !res.destroyed) {
      const attempts = await store.attemptsForEvent(eventId);
      for (const a of attempts) {
        if (!sent.has(a.id)) {
          sent.add(a.id);
          res.write(`event: attempt\ndata: ${JSON.stringify(a)}\n\n`);
        }
      }
      const deliveries = await store.deliveriesForEvent(eventId);
      if (deliveries.length && deliveries.every((d) => isTerminal(d.status))) {
        const summary = deliveries.map((d) => ({
          delivery_id: d.id, endpoint_id: d.endpoint_id,
          status: d.status, attempt_count: d.attempt_count,
        }));
        res.write(`event: done\ndata: ${JSON.stringify(summary)}\n\n`);
        res.end();
        return;
      }
      await sleep(interval);
    }
  }

  return async function handler(req, res) {
    try {
      const url = new URL(req.url, 'http://internal');
      const path = url.pathname;
      const method = req.method;
      const seg = path.split('/').filter(Boolean);

      if (method === 'GET' && path === '/health') {
        return sendJson(res, 200, { status: 'ok' });
      }
      if (method === 'GET' && path === '/metrics') {
        res.writeHead(200, { 'Content-Type': 'text/plain; version=0.0.4' });
        return res.end(metrics.render());
      }
      if (method === 'GET' && path === '/') {
        return sendJson(res, 200, {
          name: 'hookrelay', implementation: 'node',
          endpoints: ['/events', '/endpoints', '/dlq', '/health', '/metrics'],
        });
      }
      if (!authorized(req)) {
        return sendError(res, 401, 'unauthorized', 'missing or invalid API key');
      }

      if (seg.length === 1 && seg[0] === 'endpoints' && method === 'POST') {
        return await createEndpoint(req, res);
      }
      if (seg.length === 1 && seg[0] === 'endpoints' && method === 'GET') {
        const rows = await store.listEndpoints();
        return sendJson(res, 200, rows.map((r) => endpointView(r)));
      }
      if (seg.length === 2 && seg[0] === 'endpoints') {
        const id = seg[1];
        if (method === 'GET') {
          const row = await store.getEndpoint(id);
          if (!row) return sendError(res, 404, 'not_found', 'endpoint not found');
          return sendJson(res, 200, endpointView(row));
        }
        if (method === 'DELETE') {
          const row = await store.updateEndpoint(id, false, null);
          if (!row) return sendError(res, 404, 'not_found', 'endpoint not found');
          return sendJson(res, 200, endpointView(row));
        }
        if (method === 'PATCH') {
          const body = await readJson(req, 1 << 20);
          if (!('active' in body) && !('url' in body)) {
            return sendError(res, 400, 'bad_request', 'nothing to update: send active and/or url');
          }
          if (body.url != null) {
            try {
              await validateUrl(body.url, cfg.allowPrivate);
            } catch (e) {
              return sendError(res, 400, 'bad_request', e.message);
            }
          }
          const row = await store.updateEndpoint(id, body.active ?? null, body.url ?? null);
          if (!row) return sendError(res, 404, 'not_found', 'endpoint not found');
          return sendJson(res, 200, endpointView(row));
        }
      }

      if (seg.length === 1 && seg[0] === 'events' && method === 'POST') {
        return await createEvent(req, res);
      }
      if (seg.length === 1 && seg[0] === 'events' && method === 'GET') {
        const { limit, offset } = pageParams(url);
        const rows = await store.listEvents(limit, offset);
        return sendJson(res, 200, rows.map((r) => eventView(r)));
      }
      if (seg.length === 2 && seg[0] === 'events' && method === 'GET') {
        const ev = await store.getEvent(seg[1]);
        if (!ev) return sendError(res, 404, 'not_found', 'event not found');
        const deliveries = await store.deliveriesForEvent(seg[1]);
        const attempts = await store.attemptsForEvent(seg[1]);
        const byDelivery = new Map();
        for (const a of attempts) {
          if (!byDelivery.has(a.delivery_id)) byDelivery.set(a.delivery_id, []);
          byDelivery.get(a.delivery_id).push(a);
        }
        const views = deliveries.map((d) => deliveryView(d, byDelivery.get(d.id)));
        return sendJson(res, 200, eventView(ev, views));
      }
      if (seg.length === 3 && seg[0] === 'events' && seg[2] === 'attempts' && method === 'GET') {
        return await eventSse(req, res, seg[1]);
      }

      if (seg.length === 1 && seg[0] === 'dlq' && method === 'GET') {
        const includeReplayed = ['1', 'true', 'yes'].includes(
          (url.searchParams.get('include_replayed') || '').toLowerCase());
        const { limit } = pageParams(url);
        const rows = await store.listDlq(includeReplayed, limit);
        return sendJson(res, 200, rows);
      }
      if (seg.length === 3 && seg[0] === 'dlq' && seg[2] === 'replay' && method === 'POST') {
        const { outcome, deliveryId } = await store.replayDlq(seg[1]);
        if (outcome === OK) {
          return sendJson(res, 200, {
            dlq_id: seg[1], delivery_id: deliveryId, status: STATUS_PENDING,
          });
        }
        if (outcome === ALREADY_REPLAYED) {
          return sendError(res, 409, 'conflict', 'DLQ entry already replayed');
        }
        return sendError(res, 404, 'not_found', 'DLQ entry not found');
      }
      if (seg.length === 2 && seg[0] === 'dlq' && method === 'DELETE') {
        const outcome = await store.purgeDlq(seg[1]);
        if (outcome === OK) {
          res.writeHead(204);
          return res.end();
        }
        if (outcome === ALREADY_REPLAYED) {
          return sendError(res, 409, 'conflict', 'DLQ entry already replayed');
        }
        return sendError(res, 404, 'not_found', 'DLQ entry not found');
      }

      return sendError(res, 404, 'not_found', 'not found');
    } catch (e) {
      if (e instanceof HttpError) {
        if (!res.headersSent) sendError(res, e.status, e.code, e.message);
        return;
      }
      console.error('internal error:', e);
      if (!res.headersSent) sendError(res, 500, 'internal', 'internal error');
      else if (!res.writableEnded) res.end();
    }
  };
}
