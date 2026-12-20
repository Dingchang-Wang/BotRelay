import test from 'node:test';
import assert from 'node:assert/strict';
import {
  maskId, maskUrl, redact, formatError, splitText, clipText, splitList, clampInt, quoteArg,
} from '../lib/util.mjs';
import {
  chatKeyOf, chatIdOf, chatTypeOf, checkGroupOwnership, textOf, msgTypeOf,
  receiptText, parseAskReply, normalizeAllowedUsers, isAllowedSender,
  normalizeSettings, gatewayUrlProblem, SETTING_DEFAULTS, senderOf,
} from '../main.mjs';

test('util: redaction hides secrets and urls', () => {
  assert.equal(maskId('abcdefghijklmnop'), 'abcd…nop');
  assert.equal(maskUrl('https://hooks.orca.dev/abc/secret'), 'https://hooks.orca.dev/…');
  const r = redact('failed https://hooks.orca.dev/abc?k=1 with sk-abcdefghijklmno');
  assert.ok(!r.includes('hooks.orca.dev/abc'));
  assert.ok(!r.includes('sk-abcdefghijklmno'));
  assert.ok(!redact('my secret=mysecretvalue').includes('mysecretvalue'));
  assert.ok(!redact('token: abcdefghijklmnopqrstuvwxyz123456').includes('abcdefghijklmnopqrstuvwxyz123456'));
  const e = formatError(new Error('boom https://x.y/z'));
  assert.ok(e.includes('boom'));
  assert.ok(!e.includes('x.y/z'));
});

test('util: splitText segments long text with markers', () => {
  const long = Array.from({ length: 2000 }, (_, i) => `line ${i}`).join('\n');
  const segs = splitText(long, { maxLen: 1000, maxSegments: 5 });
  assert.equal(segs.length, 5);
  for (const s of segs) assert.ok(s.length <= 1000);
  assert.ok(segs[0].includes('(1/5)'));
  assert.ok(segs[4].includes('(5/5)'));
  assert.ok(segs[4].includes('已截断'));
  assert.deepEqual(splitText('   '), []);
  assert.deepEqual(splitText('hi'), ['hi']);
});

test('util: clipText / splitList / clampInt / quoteArg', () => {
  assert.equal(clipText('abcdef', 4), 'abc…');
  assert.equal(clipText('abc', 4), 'abc');
  assert.deepEqual(splitList('a, b\nc；d e'), ['a', 'b', 'c', 'd', 'e']);
  assert.equal(clampInt('5', 1, 3, 1), 3);
  assert.equal(clampInt('x', 1, 3, 2), 2);
  assert.equal(quoteArg('C:/a/b.mjs'), 'C:/a/b.mjs');
  assert.equal(quoteArg('C:/a b/b.mjs'), '"C:/a b/b.mjs"');
});

test('pure: chatKey / ownership / sender', () => {
  assert.equal(chatKeyOf({ chattype: 'single', from: { userid: 'u1' } }), 'single:u1');
  assert.equal(chatKeyOf({ chattype: 'group', chatid: 'g1' }), 'group:g1');
  assert.equal(chatKeyOf({ chatid: 'g1' }), 'group:g1');
  assert.equal(chatKeyOf({}), null);
  assert.equal(chatIdOf('group:g1'), 'g1');
  assert.equal(chatTypeOf('group:g1'), 'group');
  assert.equal(chatTypeOf('single:u1'), 'single');
  assert.equal(checkGroupOwnership({ chatKey: 'group:g', body: { aibotid: 'b' }, botId: 'b' }), 'ok');
  assert.equal(checkGroupOwnership({ chatKey: 'group:g', body: { aibotid: 'x' }, botId: 'b' }), 'mismatch');
  assert.equal(checkGroupOwnership({ chatKey: 'group:g', body: {}, botId: 'b' }), 'missing');
  assert.equal(checkGroupOwnership({ chatKey: 'single:u', body: {}, botId: 'b' }), 'ok');
  assert.deepEqual(senderOf({ from: { userid: 'u', name: 'N' } }), { id: 'u', name: 'N' });
  assert.equal(textOf({ text: { content: 'hi' } }), 'hi');
  assert.equal(msgTypeOf({ msgtype: 'text' }), 'text');
  assert.equal(receiptText(0), '已收到，正在处理…');
  assert.ok(receiptText(2).includes('2'));
});

test('pure: ask reply parsing & allowlist', () => {
  assert.deepEqual(parseAskReply('2', ['A', 'B']), { answer: 'B', optionIndex: 1 });
  assert.deepEqual(parseAskReply('B', ['A', 'B']), { answer: 'B', optionIndex: 1 });
  assert.deepEqual(parseAskReply('自定义', ['A', 'B']), { answer: '自定义' });
  assert.deepEqual(parseAskReply('9', ['A']), { answer: '9' });
  assert.deepEqual(normalizeAllowedUsers([' a ', 'a', '', 'b']), ['a', 'b']);
  assert.equal(isAllowedSender({ ownerUserId: '' }, 'u1'), false);
  assert.equal(isAllowedSender({ ownerUserId: 'u1', allowedUsers: [] }, 'u1'), true);
  assert.equal(isAllowedSender({ ownerUserId: 'u1', allowedUsers: ['u2'] }, 'u2'), true);
  assert.equal(isAllowedSender({ ownerUserId: 'u1', allowedUsers: [] }, 'u2'), false);
});

test('pure: settings normalization', () => {
  assert.equal(gatewayUrlProblem('wss://x'), null);
  assert.ok(gatewayUrlProblem('http://x'));
  const s = normalizeSettings({ gatewayUrl: 'bad', callbackPort: 99999, queueConcurrency: 9, pushProgress: false, askTimeoutSec: 10 });
  assert.equal(s.gatewayUrl, '');
  assert.equal(s.callbackPort, 65535);
  assert.equal(s.queueConcurrency, 9);
  assert.equal(normalizeSettings({ askTimeoutSec: 86400 }).askTimeoutSec, 86400);
  assert.equal(s.pushProgress, false);
  assert.equal(s.askTimeoutSec, 30);
  assert.equal(s.autoConnect, true);
  assert.equal(SETTING_DEFAULTS.pushProgress, true);
});

test('UTF-8 message segments preserve Chinese, blank lines and emoji within byte limits', () => {
  const original = '中文🌐\n\n'.repeat(1500);
  const parts = splitText(original);
  assert.ok(parts.length > 1);
  assert.ok(parts.every((p) => Buffer.byteLength(p) <= 4000 && !p.includes('\uFFFD')));
  assert.equal(parts.map((p) => p.replace(/\n\(\d+\/\d+\)$/, '')).join(''), original);
});
