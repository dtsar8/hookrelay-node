import assert from 'node:assert/strict';
import { test } from 'node:test';

import {
  DEFAULT_RETRY_DELAYS, hostBlocked, isRetryableStatus, isSuccess,
  jittered, retryDelay, sign, verify,
} from '../src/domain.js';

test('schedule matches spec (6 intervals = 7 attempts)', () => {
  assert.deepEqual(DEFAULT_RETRY_DELAYS, [5, 300, 1800, 7200, 18000, 36000]);
  for (let n = 1; n <= 6; n++) assert.notEqual(retryDelay(DEFAULT_RETRY_DELAYS, n), null);
  assert.equal(retryDelay(DEFAULT_RETRY_DELAYS, 7), null);
});

test('jitter stays in bounds', () => {
  assert.equal(jittered(100, 1.0), 100);
  assert.equal(jittered(100, 0.8), 80);
  assert.equal(jittered(100, 1.2), 120);
  assert.equal(jittered(100, 0.0), 80); // clamped
  assert.equal(jittered(100, 99.0), 120); // clamped
});

test('classification', () => {
  for (const c of [200, 204, 299]) assert.equal(isSuccess(c), true);
  for (const c of [408, 429, 500, 503]) assert.equal(isRetryableStatus(c), true);
  for (const c of [200, 301, 400, 401, 404, 422]) assert.equal(isRetryableStatus(c), false);
});

test('hmac vector (shared with Rust/Go/Python)', () => {
  const body = Buffer.from('{"a":1}');
  const sig = sign('secret', '1700000000', body);
  assert.equal(sig, '49f24e537407743fa4a0242bb63b94b9a47ee99cbbe071ccd8a22550ae411686');
  assert.equal(verify('secret', '1700000000', body, sig), true);
  assert.equal(verify('wrong', '1700000000', body, sig), false);
  assert.equal(verify('secret', '1700000001', body, sig), false);
});

test('blocked hosts', () => {
  for (const h of [
    '127.0.0.1', '10.0.0.5', '172.16.0.1', '192.168.1.1', '169.254.169.254',
    '0.0.0.0', 'localhost', 'api.localhost', 'service.internal',
    '::1', 'fe80::1', 'fd00::1', '::ffff:10.0.0.1',
  ]) {
    assert.equal(hostBlocked(h), true, h);
  }
  for (const h of ['example.com', 'hooks.example.com', '93.184.216.34']) {
    assert.equal(hostBlocked(h), false, h);
  }
});
