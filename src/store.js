// All SQL lives here (pg, runtime queries). Mirrors the Rust/Go/Python
// store: idempotent fan-out, SKIP LOCKED claim, attempt journal, DLQ tx.
import fs from 'node:fs';
import path from 'node:path';

export const NOT_FOUND = 'not_found';
export const ALREADY_REPLAYED = 'already_replayed';
export const OK = 'ok';

const ENDPOINT_COLS = 'id,url,secret,description,active,rate_limit_per_min,created_at,updated_at';
const EVENT_COLS = 'id,event_type,payload,idempotency_key,created_at';
const DELIVERY_COLS = 'id,event_id,endpoint_id,status,attempt_count,next_attempt_at,last_error,created_at,updated_at';
const ATTEMPT_COLS = 'id,delivery_id,attempt_number,status,response_code,response_excerpt,error,latency_ms,attempted_at';

export async function applyMigrations(pool, migrationsDir) {
  await pool.query(
    'CREATE TABLE IF NOT EXISTS hookrelay_migrations (name TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())');
  const { rows } = await pool.query('SELECT name FROM hookrelay_migrations');
  const applied = new Set(rows.map((r) => r.name));
  const files = fs.readdirSync(migrationsDir).filter((f) => f.endsWith('.sql')).sort();
  for (const name of files) {
    if (applied.has(name)) continue;
    const sqlText = fs.readFileSync(path.join(migrationsDir, name), 'utf8');
    await pool.query(sqlText);
    await pool.query('INSERT INTO hookrelay_migrations (name) VALUES ($1)', [name]);
  }
}

export class Store {
  constructor(pool) {
    this.pool = pool;
  }

  async _tx(fn) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (e) {
      await client.query('ROLLBACK').catch(() => {});
      throw e;
    } finally {
      client.release();
    }
  }

  // endpoints
  async createEndpoint(url, secret, description, rateLimitPerMin) {
    const { rows } = await this.pool.query(
      `INSERT INTO endpoints (url,secret,description,rate_limit_per_min) VALUES ($1,$2,$3,$4) RETURNING ${ENDPOINT_COLS}`,
      [url, secret, description, rateLimitPerMin]);
    return rows[0];
  }

  async listEndpoints() {
    const { rows } = await this.pool.query(`SELECT ${ENDPOINT_COLS} FROM endpoints ORDER BY created_at`);
    return rows;
  }

  async getEndpoint(id) {
    const { rows } = await this.pool.query(`SELECT ${ENDPOINT_COLS} FROM endpoints WHERE id=$1`, [id]);
    return rows[0] || null;
  }

  async updateEndpoint(id, active = null, url = null) {
    const { rows } = await this.pool.query(
      `UPDATE endpoints SET active=COALESCE($2,active), url=COALESCE($3,url), updated_at=now() WHERE id=$1 RETURNING ${ENDPOINT_COLS}`,
      [id, active, url]);
    return rows[0] || null;
  }

  // events
  async createEventWithDeliveries(eventType, payload, idemKey, endpointIds) {
    return this._tx(async (client) => {
      let { rows } = await client.query(
        `INSERT INTO events (event_type,payload,idempotency_key) VALUES ($1,$2,$3)
         ON CONFLICT (idempotency_key) DO NOTHING RETURNING ${EVENT_COLS}`,
        [eventType, JSON.stringify(payload), idemKey]);
      let ev = rows[0];
      let replay = false;
      if (!ev) {
        replay = true;
        ({ rows } = await client.query(`SELECT ${EVENT_COLS} FROM events WHERE idempotency_key=$1`, [idemKey]));
        ev = rows[0];
      } else {
        for (const eid of endpointIds) {
          await client.query('INSERT INTO deliveries (event_id,endpoint_id) VALUES ($1,$2)', [ev.id, eid]);
        }
      }
      const deliveries = await this.deliveriesForEvent(ev.id, client);
      return { event: ev, deliveries, replay };
    });
  }

  async getEvent(id) {
    const { rows } = await this.pool.query(`SELECT ${EVENT_COLS} FROM events WHERE id=$1`, [id]);
    return rows[0] || null;
  }

  async listEvents(limit, offset) {
    const { rows } = await this.pool.query(
      `SELECT ${EVENT_COLS} FROM events ORDER BY created_at DESC LIMIT $1 OFFSET $2`, [limit, offset]);
    return rows;
  }

  async deliveriesForEvent(eventId, client = this.pool) {
    const { rows } = await client.query(
      `SELECT ${DELIVERY_COLS} FROM deliveries WHERE event_id=$1 ORDER BY created_at`, [eventId]);
    return rows;
  }

  async attemptsForEvent(eventId) {
    const { rows } = await this.pool.query(
      `SELECT ${ATTEMPT_COLS} FROM attempts WHERE event_id=$1 ORDER BY attempted_at, attempt_number`, [eventId]);
    return rows;
  }

  // worker
  async claimDeliveries(limit) {
    const { rows } = await this.pool.query(`
      WITH claimed AS (
        SELECT id,event_id,endpoint_id FROM deliveries
        WHERE (status IN ('pending','retry_scheduled') AND next_attempt_at <= now())
           OR (status='in_flight' AND updated_at < now() - interval '5 minutes')
        ORDER BY next_attempt_at, created_at LIMIT $1 FOR UPDATE SKIP LOCKED
      )
      UPDATE deliveries d SET status='in_flight', updated_at=now()
      FROM claimed c, events e, endpoints ep
      WHERE d.id=c.id AND e.id=c.event_id AND ep.id=c.endpoint_id
      RETURNING d.id,d.event_id,d.endpoint_id,d.status,d.attempt_count,d.next_attempt_at,
                d.last_error,d.created_at,d.updated_at,
                e.event_type,e.payload,e.idempotency_key,
                ep.url AS endpoint_url,ep.secret AS endpoint_secret,
                ep.active AS endpoint_active,ep.rate_limit_per_min`, [limit]);
    return rows;
  }

  async _recordAttempt(client, o, status) {
    await client.query(
      `INSERT INTO attempts (delivery_id,event_id,endpoint_id,attempt_number,status,
        response_code,response_excerpt,error,latency_ms) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
      [o.delivery_id, o.event_id, o.endpoint_id, o.attempt_number, status,
       o.response_code ?? null, o.response_excerpt ?? null, o.error ?? null, o.latency_ms]);
  }

  async recordSuccess(o) {
    await this._tx(async (client) => {
      await this._recordAttempt(client, o, 'success');
      await client.query(
        "UPDATE deliveries SET status='delivered', attempt_count=$2, last_error=NULL, updated_at=now() WHERE id=$1",
        [o.delivery_id, o.attempt_number]);
    });
  }

  async recordFailure(o, { retryAt = null, dlqReason = null } = {}) {
    if ((retryAt === null) === (dlqReason === null)) {
      throw new Error('exactly one of retryAt/dlqReason must be set');
    }
    await this._tx(async (client) => {
      await this._recordAttempt(client, o, 'failed');
      if (retryAt) {
        await client.query(
          "UPDATE deliveries SET status='retry_scheduled', attempt_count=$2, next_attempt_at=$3, last_error=$4, updated_at=now() WHERE id=$1",
          [o.delivery_id, o.attempt_number, retryAt, o.error ?? null]);
      } else {
        await client.query(
          `INSERT INTO dlq (delivery_id,event_id,endpoint_id,reason) VALUES ($1,$2,$3,$4)
           ON CONFLICT (delivery_id) WHERE replayed_at IS NULL DO NOTHING`,
          [o.delivery_id, o.event_id, o.endpoint_id, dlqReason]);
        await client.query(
          "UPDATE deliveries SET status='dlq', attempt_count=$2, last_error=$3, updated_at=now() WHERE id=$1",
          [o.delivery_id, o.attempt_number, o.error ?? null]);
      }
    });
  }

  async reschedule(deliveryId, when) {
    await this.pool.query(
      "UPDATE deliveries SET status='retry_scheduled', next_attempt_at=$2, updated_at=now() WHERE id=$1",
      [deliveryId, when]);
  }

  async cancelDelivery(deliveryId, reason) {
    await this.pool.query(
      "UPDATE deliveries SET status='cancelled', last_error=$2, updated_at=now() WHERE id=$1",
      [deliveryId, reason]);
  }

  // dlq
  async listDlq(includeReplayed, limit) {
    const { rows } = await this.pool.query(`
      SELECT d.id,d.delivery_id,d.event_id,d.endpoint_id,d.reason,d.created_at,d.replayed_at,
             e.event_type,ep.url AS endpoint_url
      FROM dlq d JOIN events e ON e.id=d.event_id JOIN endpoints ep ON ep.id=d.endpoint_id
      WHERE ($1 OR d.replayed_at IS NULL) ORDER BY d.created_at DESC LIMIT $2`,
      [includeReplayed, limit]);
    return rows;
  }

  async replayDlq(id) {
    return this._tx(async (client) => {
      const { rows } = await client.query(
        'SELECT delivery_id,replayed_at FROM dlq WHERE id=$1 FOR UPDATE', [id]);
      if (!rows[0]) return { outcome: NOT_FOUND, deliveryId: null };
      if (rows[0].replayed_at) return { outcome: ALREADY_REPLAYED, deliveryId: rows[0].delivery_id };
      await client.query('UPDATE dlq SET replayed_at=now() WHERE id=$1', [id]);
      await client.query(
        "UPDATE deliveries SET status='pending', attempt_count=0, next_attempt_at=now(), last_error=NULL, updated_at=now() WHERE id=$1",
        [rows[0].delivery_id]);
      return { outcome: OK, deliveryId: rows[0].delivery_id };
    });
  }

  async purgeDlq(id) {
    return this._tx(async (client) => {
      const { rows } = await client.query(
        'SELECT delivery_id,replayed_at FROM dlq WHERE id=$1 FOR UPDATE', [id]);
      if (!rows[0]) return NOT_FOUND;
      if (rows[0].replayed_at) return ALREADY_REPLAYED;
      await client.query('DELETE FROM dlq WHERE id=$1', [id]);
      await client.query(
        "UPDATE deliveries SET status='cancelled', last_error='purged from DLQ', updated_at=now() WHERE id=$1",
        [rows[0].delivery_id]);
      return OK;
    });
  }
}
