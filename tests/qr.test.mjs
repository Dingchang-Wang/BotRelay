import test from 'node:test';
import assert from 'node:assert/strict';
import {
  generateUrl, queryUrl, platCode, parseGenerateResponse, parseQueryResponse,
  requestQrCode, pollQrCode, QR_SOURCE,
} from '../lib/qr.mjs';

test('qr: generateUrl / platCode', () => {
  assert.equal(platCode('darwin'), 1);
  assert.equal(platCode('win32'), 2);
  assert.equal(platCode('linux'), 3);
  assert.equal(platCode('aix'), 0);
  const url = generateUrl('win32');
  assert.ok(url.includes('source=' + QR_SOURCE));
  assert.ok(url.includes('plat=2'));
  assert.ok(queryUrl('a b').endsWith('scode=a%20b'));
});

test('qr: parseGenerateResponse', () => {
  const ok = parseGenerateResponse({ data: { scode: 's1', auth_url: 'https://work.weixin.qq.com/x' } });
  assert.deepEqual(ok, { ok: true, scode: 's1', authUrl: 'https://work.weixin.qq.com/x' });
  const bad = parseGenerateResponse({ data: { scode: 's1' } });
  assert.equal(bad.ok, false);
  for (const auth_url of ['file:///not-web', 'http://work.weixin.qq.com', 'https://secret@work.weixin.qq.com/', 'invalid']) {
    assert.equal(parseGenerateResponse({ data: { scode: 's1', auth_url } }).ok, false);
  }
});

test('qr: parseQueryResponse statuses', () => {
  assert.equal(parseQueryResponse({ data: { status: 'init' } }).kind, 'init');
  assert.equal(parseQueryResponse({ data: { status: 'continue' } }).kind, 'pending');
  assert.equal(parseQueryResponse({ data: { status: 'scanned' } }).kind, 'pending');
  assert.equal(parseQueryResponse({ data: { status: 'expire' } }).kind, 'expired');
  assert.equal(parseQueryResponse({ data: { status: 'cancel' } }).kind, 'cancel');
  assert.equal(parseQueryResponse({ data: { status: 'fail' } }).kind, 'fail');
  const ok = parseQueryResponse({ data: { status: 'success', bot_info: { botid: 'b1', secret: 's1' } } });
  assert.deepEqual(ok, { status: 'success', kind: 'success', botId: 'b1', secret: 's1' });
  assert.equal(parseQueryResponse({ data: { status: 'success', bot_info: {} } }).kind, 'error');
  assert.equal(parseQueryResponse({ data: {} }).kind, 'error');
});

test('qr: requestQrCode / pollQrCode use fetch', async () => {
  const calls = [];
  const fetchImpl = async (url) => {
    calls.push(url);
    if (url.includes('/generate')) return { ok: true, status: 200, text: async () => JSON.stringify({ data: { scode: 's', auth_url: 'https://a' } }) };
    return { ok: true, status: 200, text: async () => JSON.stringify({ data: { status: 'success', bot_info: { botid: 'b', secret: 'k' } } }) };
  };
  const gen = await requestQrCode({ fetchImpl, platform: 'linux' });
  assert.equal(gen.ok, true);
  assert.ok(calls[0].includes('plat=3'));
  const poll = await pollQrCode('s', { fetchImpl });
  assert.equal(poll.kind, 'success');
  assert.equal(poll.botId, 'b');
});

test('qr: http error surfaces', async () => {
  const fetchImpl = async () => ({ ok: false, status: 500, text: async () => 'oops' });
  await assert.rejects(() => requestQrCode({ fetchImpl }), /HTTP 500/);
});
