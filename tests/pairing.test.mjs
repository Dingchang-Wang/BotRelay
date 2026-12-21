import test from 'node:test';
import assert from 'node:assert/strict';
import { Pairing, PAIRING_TTL_MS } from '../lib/pairing.mjs';

test('pairing is single-use, expires and limits guesses across code rotations', () => {
  let now = 0;
  const p = new Pairing(() => now);
  assert.ok(p.issue());
  for (let i = 0; i < 5; i++) assert.equal(p.verify('u', '000000'), false);
  assert.equal(p.verify('u', p.snapshot().pairingCode), false);
  assert.ok(p.issue());
  const code = p.snapshot().pairingCode;
  assert.equal(p.verify('u', code), false);
  assert.equal(p.verify('owner', code), true);
  assert.equal(p.verify('owner', code), false);
  assert.ok(p.issue());
  assert.equal(p.issue(), false);
  const expired = p.snapshot().pairingCode;
  now = PAIRING_TTL_MS;
  assert.equal(p.verify('owner', expired), false);
  assert.equal(p.snapshot().pairingCode, '');
  assert.ok(p.issue());
  for (let i = 0; i < 10; i++) assert.equal(p.verify('bad-' + i, '000000'), false);
  assert.equal(p.snapshot().pairingCode, '');
  assert.ok(p.issue());
  assert.ok(p.verify('u', p.snapshot().pairingCode));
});
