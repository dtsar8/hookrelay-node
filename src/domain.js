// Pure domain logic: delivery state machine, retry policy, response
// classification, HMAC signing, SSRF validation. No DB/HTTP I/O here
// (except DNS resolution in validateUrl), so everything is unit-testable.
//
// [SDLC: Design] Same decisions as the Rust reference implementation:
// 6-interval schedule = 7 attempts total; permanent 4xx -> DLQ.
import crypto from 'node:crypto';
import dns from 'node:dns/promises';
import net from 'node:net';

export const STATUS_PENDING = 'pending';
export const STATUS_IN_FLIGHT = 'in_flight';
export const STATUS_RETRY_SCHEDULED = 'retry_scheduled';
export const STATUS_DELIVERED = 'delivered';
export const STATUS_DLQ = 'dlq';
export const STATUS_CANCELLED = 'cancelled';
export const OUTCOME_SUCCESS = 'success';
export const OUTCOME_FAILED = 'failed';

// Backoff between attempts (seconds): 5s -> 5m -> 30m -> 2h -> 5h -> 10h.
export const DEFAULT_RETRY_DELAYS = [5, 300, 1800, 7200, 18000, 36000];

/** Delay (seconds) before next try after 1-based attempt failed, or null. */
export function retryDelay(schedule, attemptNumber) {
  const idx = attemptNumber - 1;
  return idx >= 0 && idx < schedule.length ? schedule[idx] : null;
}

/** Apply jitter clamped to [0.8, 1.2] (thundering-herd guard). */
export function jittered(delay, factor) {
  const f = Math.max(0.8, Math.min(1.2, factor));
  return delay * f;
}

export function randomJitterFactor() {
  return 0.8 + Math.random() * 0.4;
}

export function isSuccess(code) {
  return code >= 200 && code < 300;
}

/** Retryable: 408, 429, 5xx. Other 4xx/3xx are permanent. */
export function isRetryableStatus(code) {
  return code === 408 || code === 429 || (code >= 500 && code < 600);
}

export function isTerminal(status) {
  return status === STATUS_DELIVERED || status === STATUS_DLQ || status === STATUS_CANCELLED;
}

/** Hex HMAC-SHA256(secret, "{timestamp}.{body}") — Svix-style. */
export function sign(secret, timestamp, body) {
  const mac = crypto.createHmac('sha256', secret);
  mac.update(`${timestamp}.`);
  mac.update(body);
  return mac.digest('hex');
}

export function verify(secret, timestamp, body, signatureHex) {
  const expected = sign(secret, timestamp, body);
  const a = Buffer.from(expected);
  const b = Buffer.from(String(signatureHex));
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

export function generateSecret() {
  return crypto.randomBytes(32).toString('hex');
}

function ipv4Blocked(octets) {
  const [a, b] = octets;
  return (
    a === 10 || a === 127 || a === 0 || // private/loopback/unspecified
    (a === 172 && b >= 16 && b <= 31) || // private
    (a === 192 && b === 168) || // private
    (a === 169 && b === 254) || // link-local (cloud metadata)
    (a === 100 && b >= 64 && b <= 127) || // CGNAT shared space
    a >= 224 // multicast/reserved
  );
}

function parseHextets(host) {
  // Expand :: and dotted-quad tail; returns 8 hextets or null.
  let h = host.toLowerCase();
  if (h.includes('.')) {
    const lastColon = h.lastIndexOf(':');
    const v4 = h.slice(lastColon + 1).split('.').map(Number);
    if (v4.length !== 4 || v4.some((n) => Number.isNaN(n))) return null;
    const hi = ((v4[0] << 8) | v4[1]).toString(16);
    const lo = ((v4[2] << 8) | v4[3]).toString(16);
    h = `${h.slice(0, lastColon + 1)}${hi}:${lo}`;
  }
  const halves = h.split('::');
  if (halves.length > 2) return null;
  const left = halves[0] ? halves[0].split(':') : [];
  const right = halves.length === 2 ? (halves[1] ? halves[1].split(':') : []) : [];
  const missing = 8 - left.length - right.length;
  if (halves.length === 1 && left.length !== 8) return null;
  if (missing < 0) return null;
  const parts = [...left, ...Array(missing).fill('0'), ...right];
  const nums = parts.map((p) => parseInt(p, 16));
  return nums.some((n) => Number.isNaN(n) || n < 0 || n > 0xffff) ? null : nums;
}

function ipv6Blocked(host) {
  const nums = parseHextets(host);
  if (!nums) return false;
  const [first] = nums;
  const isMapped = nums.slice(0, 5).every((n) => n === 0) && nums[5] === 0xffff;
  if (isMapped) {
    return ipv4Blocked([nums[6] >> 8, nums[6] & 0xff, nums[7] >> 8, nums[7] & 0xff]);
  }
  const allZero = nums.every((n) => n === 0);
  const isLoopback = nums.slice(0, 7).every((n) => n === 0) && nums[7] === 1;
  return (
    allZero || isLoopback ||
    (first & 0xffc0) === 0xfe80 || // link-local fe80::/10
    (first & 0xfe00) === 0xfc00 || // unique-local fc00::/7
    (first & 0xff00) === 0xff00 // multicast ff00::/8
  );
}

/** Synchronous check: localhost names + literal IPs. */
export function hostBlocked(host) {
  const h = String(host).replace(/\.$/, '').toLowerCase();
  if (h === 'localhost' || h.endsWith('.localhost') || h.endsWith('.local') || h.endsWith('.internal')) {
    return true;
  }
  const kind = net.isIP(h);
  if (kind === 4) return ipv4Blocked(h.split('.').map(Number));
  if (kind === 6) return ipv6Blocked(h);
  return false;
}

/**
 * Parse + SSRF-check an endpoint URL. Throws Error with a message.
 * [SDLC: Verification] Known residual risk: DNS-rebinding TOCTOU.
 */
export async function validateUrl(raw, allowPrivate) {
  let parsed;
  try {
    parsed = new URL(raw);
  } catch (e) {
    throw new Error(`invalid URL: ${e.message}`);
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new Error(`unsupported scheme ${JSON.stringify(parsed.protocol)} (http/https only)`);
  }
  if (parsed.username || parsed.password) {
    throw new Error('credentials in URL are not allowed');
  }
  const host = parsed.hostname;
  if (!host) throw new Error('URL has no host');
  if (allowPrivate) return parsed;
  if (hostBlocked(host)) {
    throw new Error(`host ${JSON.stringify(host)} is not a public address (SSRF protection; set ALLOW_PRIVATE_ENDPOINTS=1 for local dev)`);
  }
  if (net.isIP(host)) return parsed;
  const port = parsed.port ? Number(parsed.port) : parsed.protocol === 'https:' ? 443 : 80;
  let addrs;
  try {
    addrs = await dns.lookup(host, { all: true });
  } catch (e) {
    throw new Error(`cannot resolve host ${JSON.stringify(host)}: ${e.message}`);
  }
  for (const { address } of addrs) {
    if (hostBlocked(address)) {
      throw new Error(`host ${JSON.stringify(host)} resolves to a non-public address ${address} (SSRF protection)`);
    }
  }
  void port;
  return parsed;
}
