import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {
  decryptFile, sniffFileType, sanitizeFileName, mediaPartsOf, saveInboundAttachments, filenameFromDisposition,
} from '../lib/media.mjs';
import { buildAskCard, buildResultCard, buildStopCard } from '../lib/cards.mjs';

function encryptPayload(buf, key) {
  const mod = buf.length % 32;
  const pad = mod === 0 ? 32 : 32 - mod;
  const padded = Buffer.concat([buf, Buffer.alloc(pad, pad)]);
  const cipher = crypto.createCipheriv('aes-256-cbc', key, key.subarray(0, 16));
  cipher.setAutoPadding(false);
  return Buffer.concat([cipher.update(padded), cipher.final()]);
}

test('media: AES decrypt roundtrip + filename + sniff', () => {
  const key = crypto.randomBytes(32);
  const aesKey = key.toString('base64');
  const plain = Buffer.from('你好，企业微信附件 hello');
  const enc = encryptPayload(plain, key);
  assert.deepEqual(decryptFile(enc, aesKey), plain);
  assert.throws(() => decryptFile(enc, 'bad'), /invalid aesKey/);

  assert.equal(filenameFromDisposition('attachment; filename*=UTF-8\'\'%E6%B5%8B%E8%AF%95.pdf'), '测试.pdf');
  assert.equal(filenameFromDisposition('attachment; filename="report.txt"'), 'report.txt');
  assert.equal(sanitizeFileName('../../a<b>:c?.txt'), 'a b c .txt');
  const png = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 1, 2]);
  assert.deepEqual(sniffFileType(png), { mime: 'image/png', ext: 'png' });
  assert.equal(sniffFileType(Buffer.from('hello')), null);
});

test('media: parse message parts', () => {
  assert.equal(mediaPartsOf({ msgtype: 'text', text: { content: 'hi' } }), null);
  const img = mediaPartsOf({ msgtype: 'image', image: { url: 'https://x', aeskey: 'k' } });
  assert.equal(img.kind, 'image');
  assert.equal(img.items[0].url, 'https://x');
  const file = mediaPartsOf({ msgtype: 'file', file: { url: 'https://x', aeskey: 'k', filename: 'a.pdf' } });
  assert.equal(file.items[0].name, 'a.pdf');
  assert.equal(mediaPartsOf({ msgtype: 'voice', voice: { content: '语音转文字' } }).text, '语音转文字');
  const mixed = mediaPartsOf({ msgtype: 'mixed', mixed: { msg_item: [
    { msgtype: 'text', text: { content: '看这个' } },
    { msgtype: 'image', image: { url: 'https://y', aeskey: 'k2' } },
  ] } });
  assert.equal(mixed.text, '看这个');
  assert.equal(mixed.items.length, 1);
  assert.equal(mediaPartsOf({ msgtype: 'location' }).kind, 'unsupported');
});

test('media: saveInboundAttachments writes files and prompt lines', async () => {
  const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'wecom-media-test-'));
  try {
    const png = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 9, 9]);
    const res = await saveInboundAttachments(
      [{ kind: 'image', url: 'https://media/1', aeskey: '', name: '' }],
      tmp,
      { downloadImpl: async () => ({ buffer: png, filename: 'pic' }) },
    );
    assert.equal(res.files.length, 1);
    assert.equal(res.files[0].type, 'image');
    assert.ok(res.files[0].path.endsWith('.png'));
    assert.ok(res.promptLines[0].includes('[image:'));
    assert.deepEqual(await fs.readFile(res.files[0].path), png);

    const bad = await saveInboundAttachments(
      [{ kind: 'file', url: 'https://media/2', aeskey: '', name: 'x.pdf' }],
      path.join(tmp, 'b'),
      { downloadImpl: async () => { throw new Error('too_large'); } },
    );
    assert.equal(bad.files.length, 0);
    assert.ok(bad.notice.includes('size limit'));
  } finally {
    await fs.rm(tmp, { recursive: true, force: true });
  }
});

test('cards: structures', () => {
  const ask = buildAskCard({ taskId: 'ask_1', question: '选哪个？', options: ['A', 'B'] });
  assert.equal(ask.card_type, 'button_interaction');
  assert.deepEqual(ask.button_list.map((b) => b.key), ['opt_0', 'opt_1']);
  assert.ok(ask.main_title.desc.includes('选哪个'));
  const stop = buildStopCard({ taskId: 'stop_1', name: 'Bot' });
  assert.equal(stop.button_list[0].text, '停止');
  assert.equal(buildResultCard({ taskId: 't', title: '已回复', desc: 'A', color: 3 }).card_type, 'text_notice');
});
