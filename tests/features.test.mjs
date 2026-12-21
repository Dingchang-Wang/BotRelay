import test from 'node:test';
import assert from 'node:assert/strict';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import crypto from 'node:crypto';
import { Bridge, K } from '../main.mjs';
import { makeFakeOrca, FakeSocket, waitFor, pairOwner } from './helpers.mjs';
import { makeSteps } from '../lib/provision.mjs';
import { buildAskCard } from '../lib/cards.mjs';

function encryptPayload(buf, key) {
  const mod = buf.length % 32;
  const pad = mod === 0 ? 32 : 32 - mod;
  const padded = Buffer.concat([buf, Buffer.alloc(pad, pad)]);
  const cipher = crypto.createCipheriv('aes-256-cbc', key, key.subarray(0, 16));
  cipher.setAutoPadding(false);
  return Buffer.concat([cipher.update(padded), cipher.final()]);
}

async function setup({ paused = false, paired = true, captureIdOnly = false } = {}) {
  const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'wecom-feat-test-'));
  process.env.ORCA_WECOM_CONNECTOR_HOME = tmp;
  const orca = makeFakeOrca();
  const handoffs = [];
  const mediaGets = [];
  const png = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 7, 8, 9]);
  const mediaKey = crypto.randomBytes(32);
  const encryptedPng = encryptPayload(png, mediaKey);
  const fetchImpl = async (url, init = {}) => {
    const method = String(init.method ?? 'GET').toUpperCase();
    if (method === 'GET') {
      mediaGets.push(url);
      return {
        ok: true, status: 200,
        headers: { get: (name) => (String(name).toLowerCase() === 'content-disposition' ? 'attachment; filename="photo.png"' : null) },
        arrayBuffer: async () => encryptedPng.buffer.slice(encryptedPng.byteOffset, encryptedPng.byteOffset + encryptedPng.byteLength),
      };
    }
    throw new Error('unexpected network call');
  };
  const bridge = new Bridge({
    orca,
    SocketImpl: FakeSocket,
    cliPath: 'orca',
    fetchImpl,
    cliApi: {
      listBots: async () => [{ id: 'b1', name: 'Coder', agent: 'claude', paused }],
      listBotTools: async () => ({ own: [], inherited: [] }),
      addBotTool: async () => ({}),
      sendHandoff: async (_cli, bot, request_id) => {
        const body = captureIdOnly ? { request_id } : (await bridge.onReadRequest({ request_id })).extra;
        handoffs.push({ bot, body });
      },
    },
    qr: { requestQrCode: async () => ({ ok: true, scode: 's', authUrl: 'https://x' }), pollQrCode: async () => ({ kind: 'init' }) },
    provisionImpl: async (input) => {
      const steps = makeSteps().map((s) => ({ ...s, state: 'done', detail: '' }));
      input.onStep?.(steps);
      return { toolName: 'botrelay', steps };
    },
  });
  await bridge.start();
  const manual = await bridge.handle('wecom.bind.manual', { orcaBotId: 'b1', botId: 'wb-feat', secret: 'sec-feat' });
  if (!manual.ok) throw new Error(manual.error);
  const rt = bridge.conns.get(manual.id);
  await waitFor(() => rt.conn?.online);
  if (paired) await pairOwner(bridge, rt);
  const sock = FakeSocket.instances.at(-1);
  sock.sent.length = 0;
  return {
    bridge, orca, rt, sock, tmp, handoffs, mediaGets, png, mediaKey,
    async cleanup() {
      await bridge.stop();
      delete process.env.ORCA_WECOM_CONNECTOR_HOME;
      await fs.rm(tmp, { recursive: true, force: true });
    },
  };
}

test('bridge: inbound image attachment decrypts and reaches bot', async () => {
  const ctx = await setup();
  try {
    const { bridge, rt, handoffs, png, mediaKey } = ctx;
    await bridge.onCallback(rt, 'message', {
      msgid: 'img-1', chattype: 'single', from: { userid: 'u1', name: 'Alice' }, msgtype: 'image',
      image: { url: 'https://media.example/enc', aeskey: mediaKey.toString('base64') },
    }, { req_id: 'cb-img' });
    await waitFor(() => handoffs.length === 1);
    const body = handoffs[0].body;
    assert.equal(body.attachments.length, 1);
    assert.equal(body.attachments[0].type, 'image');
    assert.equal(path.relative(bridge.attachmentsRoot, body.attachments[0].path).split(path.sep)[0], rt.meta.id);
    assert.equal(body.attachments[0].mime, 'image/png');
    assert.equal(body.attachments[0].name, 'photo.png');
    assert.equal(body.text, '请查看这条消息中的附件。');
    assert.deepEqual(await fs.readFile(body.attachments[0].path), png);
    const item = rt.queue.byRequestId(body.request_id);
    await bridge.onComplete({ request_id: item.request_id, answer: '收到图片' });
    assert.equal(rt.queue.items.length, 0);
  } finally {
    await ctx.cleanup();
  }
});

test('bridge: outbound files, long reply as reply.md, stream timeout fallback', async () => {
  const ctx = await setup();
  try {
    const { bridge, rt, sock, handoffs, tmp } = ctx;
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-out', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: '给我文件' },
    }, { req_id: 'cb-out' });
    await waitFor(() => handoffs.length === 1);
    const req1 = handoffs[0].body.request_id;
    const filePath = path.join(handoffs[0].body.outbox, 'report.png');
    await fs.writeFile(filePath, ctx.png);
    // Reject paths outside the allowlist.
    const outsidePath = path.join(tmp, 'outside.txt');
    await fs.writeFile(outsidePath, 'secret');
    const rejected = await bridge.onComplete({ request_id: req1, answer: 'x', files: [outsidePath] });
    assert.equal(rejected.ok, false);
    assert.ok(rejected.error.includes('outbox'));
    const res = await bridge.onComplete({ request_id: req1, answer: '文件如下', files: [filePath] });
    assert.equal(res.ok, true);
    assert.ok(sock.sent.some((f) => f.cmd === 'aibot_send_msg' && f.body.msgtype === 'image' && f.body.image.media_id === 'media-1'));
    const finalFrame = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').at(-1);
    assert.equal(finalFrame.body.stream.finish, true);
    assert.equal(finalFrame.body.stream.content, '文件如下');

    // Complete streams within the 20 KB byte limit without truncating CJK text.
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-mid', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: 'mid' },
    }, { req_id: 'cb-mid' });
    await waitFor(() => handoffs.length === 2);
    const reqMid = handoffs[1].body.request_id;
    const midAnswer = '中'.repeat(5500); // 16500 bytes < 19000，15000 chars > 3800
    const midRes = await bridge.onComplete({ request_id: reqMid, answer: midAnswer });
    assert.equal(midRes.ok, true);
    const midFinal = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').at(-1);
    assert.equal(midFinal.body.stream.content, midAnswer);
    assert.ok(!midFinal.body.stream.content.includes('…'));

    // Over 19000 bytes of CJK text: reply.md plus summary.
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-long', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: 'long' },
    }, { req_id: 'cb-long' });
    await waitFor(() => handoffs.length === 3);
    const req2 = handoffs[2].body.request_id;
    const longAnswer = '长内容'.repeat(4000); // 12000 characters, 36000 bytes > 19000.
    const longRes = await bridge.onComplete({ request_id: req2, answer: longAnswer });
    assert.equal(longRes.ok, true);
    assert.ok(sock.sent.some((f) => f.cmd === 'aibot_send_msg' && f.body.msgtype === 'file' && f.body.file.media_id === 'media-1'));
    const longFinal = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').at(-1);
    assert.ok(longFinal.body.stream.content.includes('reply.md'));

    // After the stream deadline, use a proactive Markdown message.
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-old', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: 'slow' },
    }, { req_id: 'cb-old' });
    await waitFor(() => handoffs.length === 4);
    const req3 = handoffs[3].body.request_id;
    const item3 = rt.queue.byRequestId(req3);
    item3.stream.startedAt -= 9 * 60 * 1000;
    const oldRes = await bridge.onComplete({ request_id: req3, answer: '迟到答案' });
    assert.equal(oldRes.ok, true);
    assert.ok(sock.sent.some((f) => f.cmd === 'aibot_send_msg' && f.body.msgtype === 'markdown' && f.body.markdown.content === '迟到答案'));
  } finally {
    await ctx.cleanup();
  }
});

test('bridge: ask card event, stop card auth and stop, context lines, pairing, paused, diagnostics', async () => {
  const ctx = await setup();
  try {
    const { bridge, rt, sock, handoffs } = ctx;
    // Owner u1 has completed private pairing.
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-ask', chattype: 'single', from: { userid: 'u1', name: 'Alice' }, msgtype: 'text', text: { content: 'ask' },
    }, { req_id: 'cb-ask' });
    await waitFor(() => handoffs.length === 1);
    const req1 = handoffs[0].body.request_id;
    const askP = bridge.onAsk({ request_id: req1, question: '选哪个？', options: ['A', 'B'] });
    await waitFor(() => rt.pendingAsks.size === 1);
    const cardMsg = sock.sent.filter((f) => f.cmd === 'aibot_send_msg' && f.body.msgtype === 'template_card').at(-1);
    const taskId = cardMsg.body.template_card.task_id;
    // An unauthorized user clicks a button.
    await bridge.onCallback(rt, 'event', {
      from: { userid: 'u2' }, chattype: 'single',
      event: { eventtype: 'template_card_event', template_card_event: { event_key: 'opt_0', task_id: taskId } },
    }, { req_id: 'ev-bad' });
    assert.equal(rt.pendingAsks.size, 1);
    const badUpdate = sock.sent.filter((f) => f.cmd === 'aibot_respond_update_msg').at(-1);
    assert.equal(badUpdate.body.template_card.main_title.title, '无权限');
    assert.deepEqual(badUpdate.body.userids, ['u2']);
    // The owner selects B.
    await bridge.onCallback(rt, 'event', {
      from: { userid: 'u1' }, chattype: 'single',
      event: { eventtype: 'template_card_event', template_card_event: { event_key: 'opt_1', task_id: taskId } },
    }, { req_id: 'ev-ok' });
    const askRes = await askP;
    assert.equal(askRes.ok, true);
    assert.equal(askRes.extra.answer, 'B');
    const okUpdate = sock.sent.filter((f) => f.cmd === 'aibot_respond_update_msg').at(-1);
    assert.equal(okUpdate.body.template_card.main_title.title, '已回复');
    await bridge.onComplete({ request_id: req1, answer: 'done ask' });

    // Stop card.
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-stop', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: 'work' },
    }, { req_id: 'cb-stop' });
    await waitFor(() => handoffs.length === 2);
    const req2 = handoffs[1].body.request_id;
    const stopFrame = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg' && f.body.template_card).at(-1);
    const stopTask = stopFrame.body.template_card.task_id;
    assert.match(stopTask, /^stop_[0-9a-f]+$/);
    assert.ok(!JSON.stringify(stopFrame).includes(req2));
    // Unauthorized stop.
    await bridge.onCallback(rt, 'event', {
      from: { userid: 'u2' }, chattype: 'single',
      event: { eventtype: 'template_card_event', template_card_event: { event_key: 'stop', task_id: stopTask } },
    }, { req_id: 'ev-stop-bad' });
    assert.equal(rt.queue.items.length, 1);
    // Authorized stop.
    await bridge.onCallback(rt, 'event', {
      from: { userid: 'u1' }, chattype: 'single',
      event: { eventtype: 'template_card_event', template_card_event: { event_key: 'stop', task_id: stopTask } },
    }, { req_id: 'ev-stop-ok' });
    assert.equal(rt.queue.items.length, 0);
    const stoppedUpdate = sock.sent.filter((f) => f.cmd === 'aibot_respond_update_msg').at(-1);
    assert.equal(stoppedUpdate.body.template_card.main_title.title, '已停止接收');
    const late = await bridge.onComplete({ request_id: req2, answer: 'late' });
    assert.equal(late.ok, true);
    assert.equal(late.extra.duplicate, true);

    // Pass only messages explicitly quoted by the user.
    await bridge.onCallback(rt, 'message', {
      msgid: 'g-ctx', chattype: 'group', chatid: 'g1', aibotid: rt.meta.botId,
      from: { userid: 'u2', name: 'Bob' }, msgtype: 'text', text: { content: '背景信息' },
    }, { req_id: 'cb-g1' });
    await bridge.onCallback(rt, 'message', {
      quote: { msgtype: 'text', text: { content: '引用原文' } },
      msgid: 'g-ok', chattype: 'group', chatid: 'g1', aibotid: rt.meta.botId,
      from: { userid: 'u1', name: 'Alice' }, msgtype: 'text', text: { content: '@Coder 帮我看看' },
    }, { req_id: 'cb-g2' });
    await waitFor(() => handoffs.length === 3);
    const groupBody = handoffs[2].body;
    assert.equal(groupBody.context.length, 1);
    assert.deepEqual(groupBody.context[0], { kind: 'quote', text: '引用原文' });
    assert.ok(!JSON.stringify(groupBody).includes('背景信息'));
    await bridge.onComplete({ request_id: groupBody.request_id, answer: 'ok group' });

    // Re-pair owner as u2.
    assert.equal((await bridge.updateConnection({ id: rt.meta.id, regeneratePairing: true })).ok, false);
    assert.ok((await bridge.updateConnection({ id: rt.meta.id, resetOwner: true })).ok);
    const code = rt.pairing.snapshot().pairingCode;
    await bridge.onCallback(rt, 'message', {
      msgid: 'pair-1', chattype: 'single', from: { userid: 'u2', name: 'Bob' }, msgtype: 'text', text: { content: `pair ${code}` },
    }, { req_id: 'cb-pair' });
    assert.equal(rt.meta.ownerUserId, 'u2');
    assert.equal(rt.pairing.snapshot().pairingCode, '');
    const pairReply = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').at(-1);
    assert.ok(pairReply.body.stream.content.includes('所有者'));

    // Diagnostics exclude names, message contents, credentials, and logs.
    const diag = await bridge.handle('wecom.diagnostics');
    assert.ok(diag.json.includes('"plugin": "BotRelay"'));
    assert.ok(diag.json.includes('"apiErrors"'));
    assert.ok(!diag.json.includes('Coder'));
    assert.ok(!diag.json.includes('Alice'));
    assert.ok(!diag.json.includes('Bob'));
    assert.ok(!diag.json.includes('sec-feat'));
    assert.ok(!diag.json.includes('secret'));
    assert.ok(!diag.json.includes('背景信息'));
    assert.ok(!diag.json.includes('"logs"'));
    assert.ok(!diag.json.includes('wh1'));
    assert.ok(!diag.json.includes('"a1"'));
  } finally {
    await ctx.cleanup();
  }

  // Paused Bot.
  const paused = await setup({ paused: true });
  try {
    const { bridge, rt, sock, handoffs } = paused;
    await bridge.onCallback(rt, 'message', {
      msgid: 'p1', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: 'hi' },
    }, { req_id: 'cb-p' });
    assert.equal(handoffs.length, 0);
    const frame = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').at(-1);
    assert.ok(frame.body.stream.content.includes('暂停'));
  } finally {
    await paused.cleanup();
  }
});

test('bridge: attachment cleanup, pending ask not timed out, manual bind failure cleanup', async () => {
  const ctx = await setup();
  try {
    const { bridge, rt, handoffs, orca } = ctx;
    // Delete old attachment directories, retain recent ones, and enforce size limits.
    const oldDir = path.join(bridge.attachmentsRoot, 'c_test', 'old-dir');
    const newDir = path.join(bridge.attachmentsRoot, 'c_test', 'new-dir');
    await fs.mkdir(oldDir, { recursive: true });
    await fs.mkdir(newDir, { recursive: true });
    await fs.writeFile(path.join(oldDir, 'a.bin'), Buffer.alloc(1000));
    await fs.writeFile(path.join(newDir, 'b.bin'), Buffer.alloc(1000));
    const oldTime = new Date(Date.now() - 10 * 24 * 3600 * 1000);
    await fs.utimes(oldDir, oldTime, oldTime);
    let cleaned = await bridge.cleanupAttachments({ now: Date.now(), ttlMs: 7 * 24 * 3600 * 1000, maxBytes: 1024 * 1024 });
    assert.equal(cleaned.removed, 1);
    await assert.rejects(() => fs.stat(oldDir));
    await fs.stat(newDir);
    // Storage limit.
    const bigDir = path.join(bridge.attachmentsRoot, 'c_test', 'big');
    await fs.mkdir(bigDir, { recursive: true });
    await fs.writeFile(path.join(bigDir, 'c.bin'), Buffer.alloc(2000));
    await fs.utimes(path.join(bridge.attachmentsRoot, 'c_test'), new Date(), new Date());
    await fs.utimes(newDir, new Date(Date.now() - 1000), new Date(Date.now() - 1000));
    cleaned = await bridge.cleanupAttachments({ now: Date.now(), ttlMs: 7 * 24 * 3600 * 1000, maxBytes: 2500 });
    assert.ok(cleaned.removed >= 1);
    assert.ok(cleaned.remainingBytes <= 2500);

    // Active questions do not expire early due to requestTimeoutSec.
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-pending', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: 'ask later' },
    }, { req_id: 'cb-pending' });
    await waitFor(() => handoffs.length === 1);
    const reqId = handoffs[0].body.request_id;
    const item = rt.queue.byRequestId(reqId);
    item.dispatched_at = Date.now() - 10 * 60 * 1000;
    const askP = bridge.onAsk({ request_id: reqId, question: '还在吗？', options: ['是', '否'] });
    await waitFor(() => rt.pendingAsks.size === 1);
    await bridge.sweep();
    assert.ok(rt.queue.byRequestId(reqId), 'pending ask request should not be timed out');
    const askMsg = ctx.sock.sent.filter((f) => f.cmd === 'aibot_send_msg' && f.body.msgtype === 'template_card').at(-1);
    assert.ok(askMsg);
    // Complete a question with a text reply.
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-ans', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: '1' },
    }, { req_id: 'cb-ans' });
    const askRes = await askP;
    assert.equal(askRes.extra.answer, '是');
    await bridge.onComplete({ request_id: reqId, answer: 'ok' });

    // Manual binding failure must leave existing connections intact.
    const origSet = orca.secrets.set;
    orca.secrets.set = async () => { throw new Error('secret store down'); };
    try {
      const res = await bridge.handle('wecom.bind.manual', { orcaBotId: 'b1', botId: 'wb-fail', secret: 's' });
      assert.equal(res.ok, false);
      assert.equal(bridge.conns.size, 1);
    } finally {
      orca.secrets.set = origSet;
    }
  } finally {
    await ctx.cleanup();
  }
});


test('bridge: outbox cleanup removes expired files and keeps active files', async () => {
  const ctx = await setup();
  try {
    const oldPath = path.join(ctx.bridge.outboxRoot, 'old.bin');
    const activePath = path.join(ctx.bridge.outboxRoot, 'active.bin');
    await fs.mkdir(ctx.bridge.outboxRoot, { recursive: true });
    await fs.writeFile(oldPath, Buffer.alloc(16));
    await fs.writeFile(activePath, Buffer.alloc(16));
    const old = new Date(Date.now() - 10 * 24 * 3600 * 1000);
    await fs.utimes(oldPath, old, old);
    ctx.bridge.activeOutboundPaths.add(activePath);
    const result = await ctx.bridge.cleanupAttachments();
    assert.ok(result.removed >= 1);
    await assert.rejects(() => fs.stat(oldPath));
    await fs.stat(activePath);
  } finally {
    await ctx.cleanup();
  }
});

test('bridge: removing a connection fences queued persistence writes', async () => {
  const ctx = await setup();
  try {
    const id = ctx.rt.meta.id;
    const queueKey = K.QUEUE_PREFIX + id;
    const originalSet = ctx.orca.storage.set;
    let entered = false;
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    ctx.orca.storage.set = async (key, value) => {
      if (key === queueKey && !entered) {
        entered = true;
        await gate;
      }
      return originalSet(key, value);
    };

    ctx.rt.queue.enqueue({
      text: 'pending',
      chatKey: 'single:user-1',
      chatType: 'single',
      senderId: 'user-1',
      msgid: 'remove-race',
    });
    await waitFor(() => entered);
    const removing = ctx.bridge.removeConnection(id);
    release();
    await removing;
    assert.equal(ctx.bridge.conns.has(id), false);
    assert.equal(ctx.orca._storage.has(queueKey), false);
  } finally {
    await ctx.cleanup();
  }
});

test('bridge: removing a connection wins over stale metadata persistence', async () => {
  const ctx = await setup();
  try {
    const id = ctx.rt.meta.id;
    const originalSet = ctx.orca.storage.set;
    let entered = false;
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    ctx.orca.storage.set = async (key, value) => {
      if (key === K.CONNECTIONS && !entered) {
        entered = true;
        await gate;
      }
      return originalSet(key, value);
    };

    const callback = ctx.bridge.onCallback(ctx.rt, 'message', {
      msgid: 'metadata-remove-race',
      chattype: 'single',
      from: { userid: 'new-user', name: 'New User' },
      msgtype: 'text',
      text: { content: 'hello' },
    }, { req_id: 'metadata-remove-race-callback' });
    await waitFor(() => entered);
    const removing = ctx.bridge.removeConnection(id);
    release();
    await Promise.all([callback, removing]);
    const saved = ctx.orca._storage.get(K.CONNECTIONS) || [];
    assert.equal(saved.some((item) => item.id === id), false);
  } finally {
    await ctx.cleanup();
  }
});

async function receive(ctx, id, text = 'hello', userid = 'u1', other = {}) {
  return ctx.bridge.onCallback(ctx.rt, 'message', {
    msgid: id, chattype: 'single', from: { userid }, msgtype: 'text', text: { content: text }, ...other,
  }, { req_id: 'cb-' + id });
}

async function click(ctx, taskId, eventKey, userid = 'u1', place = {}) {
  return ctx.bridge.onCallback(ctx.rt, 'event', {
    from: { userid }, ...place,
    event: { eventtype: 'template_card_event', task_id: taskId, event_key: eventKey },
  }, { req_id: 'evt-' + taskId + '-' + userid });
}

test('unbound connections admit only private pairing, reject wrong bots and never persist a code', async (t) => {
  const ctx = await setup({ paired: false });
  t.after(ctx.cleanup);
  const { rt, orca, bridge, handoffs } = ctx;
  const code = rt.pairing.snapshot().pairingCode;
  assert.match(code, /^\d{6}$/);
  await receive(ctx, 'first', 'claim', 'other');
  await receive(ctx, 'g', 'claim', 'other', { chattype: 'group', chatid: 'g1' });
  await receive(ctx, 'wrong', 'pair ' + code, 'other', { aibotid: 'wrong-bot' });
  await receive(ctx, 'no-actor', 'claim', '', { chattype: 'group', chatid: 'g1' });
  await receive(ctx, 'self', 'claim', rt.meta.botId);
  assert.equal(rt.meta.ownerUserId, '');
  assert.equal(rt.meta.seenPeople.length, 1);
  assert.equal(handoffs.length, 0);
  await Promise.all([receive(ctx, 'a', 'pair ' + code), receive(ctx, 'b', 'pair ' + code, 'u2')]);
  assert.equal(rt.meta.ownerUserId, 'u1');
  assert.equal(rt.pairing.snapshot().pairingCode, '');
  assert.equal('pairingCode' in orca._storage.get(K.CONNECTIONS)[0], false);
  await receive(ctx, 'replay', 'pair ' + code, 'u2');
  assert.equal(rt.meta.ownerUserId, 'u1');
  assert.equal(handoffs.length, 0);
  assert.equal((await bridge.updateConnection({ id: rt.meta.id, ownerUserId: 'u2' })).ok, true);
  assert.equal(rt.meta.ownerUserId, 'u1');
});

test('group grants allow replies to the sender’s own question and leave stop and DM rights unchanged', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt, handoffs, sock } = ctx;
  const place = { chattype: 'group', chatid: 'team', aibotid: rt.meta.botId };
  await bridge.updateConnection({ id: rt.meta.id, allowedGroups: 'team' });
  await receive(ctx, 'group', '@Bot team question', 'new', place);
  await waitFor(() => handoffs.length);
  const request_id = handoffs[0].body.request_id;
  const task = [...rt.stopCards.keys()][0];
  await click(ctx, task, 'stop', 'new', place);
  assert.deepEqual(sock.sent.at(-1).body.userids, ['new']);
  await click(ctx, task, 'opt_1', 'u1', place);
  await click(ctx, task, 'stop', 'u1', { ...place, chatid: 'another' });
  await click(ctx, 'stop_' + request_id, 'stop', 'u1', place);
  assert.ok(rt.queue.byRequestId(request_id));
  const ask = bridge.onAsk({ request_id, question: '选项', options: ['继续', '不继续'] });
  await waitFor(() => rt.pendingAsks.size === 1);
  const askTask = [...rt.asksByTask.keys()][0];
  await click(ctx, askTask, 'opt_0', 'u1', place);
  assert.deepEqual(sock.sent.at(-1).body.userids, ['u1']);
  assert.equal(rt.pendingAsks.size, 1);
  await receive(ctx, 'granted', '@Bot 2', 'new', { ...place, quote: { msgtype: 'text', text: { content: '选项' } } });
  assert.equal((await ask).extra.answer, '不继续');
  await bridge.onComplete({ request_id, answer: 'ok' });
  await receive(ctx, 'not-dm', 'again', 'new');
  assert.equal(handoffs.length, 1);
});

test('an early choice wins once, without waiting for an ACK, and long choices use numbered text', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt, handoffs, sock } = ctx;
  await receive(ctx, 'early');
  await waitFor(() => handoffs.length);
  const request_id = handoffs[0].body.request_id;
  let release;
  rt.conn.sendTemplateCard = () => new Promise((resolve) => { release = resolve; });
  const first = bridge.onAsk({ request_id, question: '选一个', options: ['2', '1'] });
  const second = await bridge.onAsk({ request_id, question: '重复提问' });
  assert.equal(second.status, 409);
  const task = [...rt.asksByTask.keys()][0];
  await click(ctx, task, 'opt_0');
  assert.deepEqual((await first).extra, { answer: '2', optionIndex: 0 });
  release({ ok: true });
  assert.equal(rt.asksByTask.size, 0);
  const choices = ['这是第一个很长很长的选项', '这是第二个很长很长的选项'];
  const next = bridge.onAsk({ request_id, question: '继续？', options: choices });
  await waitFor(() => sock.sent.some((f) => f.body?.markdown?.content?.includes(choices[1])));
  const ask = rt.pendingAsks.get('single:u1');
  ask.askedAt -= 200000;
  await receive(ctx, 'answer', '2');
  assert.equal((await next).extra.answer, choices[1]);
  assert.ok(rt.queue.byRequestId(request_id).waitedMs >= 200000);
});

test('quoted image and following text preserve FIFO, quoted keys and source URLs stay local', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt, handoffs, mediaKey } = ctx;
  const original = bridge.fetchImpl;
  let release;
  const slow = new Promise((resolve) => { release = resolve; });
  bridge.fetchImpl = async (url, opts) => {
    if (opts.method === 'GET') await slow;
    return original(url, opts);
  };
  const quote = { msgtype: 'image', image: { url: 'https://media.example/enc', aeskey: mediaKey.toString('base64') } };
  const first = receive(ctx, 'quoted', '请看这张图', 'u1', { quote });
  const next = receive(ctx, 'after', '下一条');
  await waitFor(() => ctx.sock.sent.some((f) => f.body.stream?.content.includes('读取附件')));
  const receipt = ctx.sock.sent.find((f) => f.body.stream?.content.includes('读取附件'));
  assert.equal(receipt.body.stream.finish, false);
  assert.equal(handoffs.length, 0);
  release();
  await Promise.all([first, next]);
  await waitFor(() => handoffs.length === 1);
  const payload = handoffs[0].body;
  assert.equal(payload.attachments[0].quoted, true);
  const card = ctx.sock.sent.find((f) => f.body.template_card && f.headers.req_id === 'cb-quoted');
  assert.equal(card.body.stream.id, receipt.body.stream.id);
  assert.ok(!JSON.stringify(payload).includes(quote.image.url));
  assert.ok(!JSON.stringify(payload).includes(quote.image.aeskey));
  await bridge.onComplete({ request_id: payload.request_id, answer: 'ok' });
  await waitFor(() => handoffs.length === 2);
  assert.equal(handoffs[1].body.text, '下一条');
  const file = await bridge.onSendFile({ request_id: handoffs[1].body.request_id, path: payload.attachments[0].path });
  assert.equal(file.ok, false);
});

async function restart(ctx, t) {
  const { bridge: old, orca, rt } = ctx;
  await old.stop();
  const bridge = new Bridge({
    orca, SocketImpl: FakeSocket, cliApi: old.cliApi, fetchImpl: old.fetchImpl,
  });
  t.after(async () => {
    await bridge.stop();
    delete process.env.ORCA_WECOM_CONNECTOR_HOME;
    await fs.rm(ctx.tmp, { recursive: true, force: true });
  });
  await bridge.start();
  const restored = bridge.conns.get(rt.meta.id);
  await waitFor(() => restored?.conn?.online);
  return { bridge, rt: restored, sock: FakeSocket.instances.at(-1) };
}

test('restart accepts the original MCP callback without a second handoff', async (t) => {
  const ctx = await setup();
  await receive(ctx, 'in-flight');
  await waitFor(() => ctx.rt.queue.items[0]?.state === 'dispatched');
  const request_id = ctx.handoffs[0].body.request_id;
  const restored = await restart(ctx, t);
  assert.equal(restored.rt.queue.byRequestId(request_id).state, 'dispatched');
  assert.equal(restored.rt.meta.pairedOwner, true);
  const result = await restored.bridge.onComplete({ request_id, answer: '原任务的答复' });
  assert.ok(result.ok);
  assert.equal(ctx.handoffs.length, 1);
  assert.equal(restored.rt.queue.items.length, 0);
  assert.ok(restored.sock.sent.some((f) => JSON.stringify(f.body).includes('原任务的答复')));
});

test('recovered offline oversized result survives per-key storage limits and removes its pending file', async (t) => {
  const ctx = await setup();
  const { bridge, rt, handoffs, orca } = ctx;
  const set = orca.storage.set;
  orca.storage.set = async (k, v) => {
    if (Buffer.byteLength(JSON.stringify(v)) > 256 * 1024) throw new Error('storage limit exceeded');
    return set(k, v);
  };
  await receive(ctx, 'big');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  await rt.queue.items[0].stream.ack;
  bridge.disconnect(rt.meta.id);
  const request_id = handoffs[0].body.request_id;
  const result = await bridge.onComplete({ request_id, answer: '完整答复'.repeat(25000) });
  assert.ok(result.extra.queued);
  const queued = orca._storage.get(K.QUEUE_PREFIX + rt.meta.id);
  assert.match(queued.file, /^pending-.*\.json$/);
  const file = path.join(bridge.pendingRoot, queued.file);
  await fs.stat(file);
  const restored = await restart(ctx, t);
  await waitFor(() => restored.rt.queue.items.length === 0);
  await restored.rt.queue.lastSave;
  assert.equal(handoffs.length, 1);
  assert.equal(restored.sock.sent.filter((f) => f.cmd === 'aibot_upload_media_init').length, 1);
  assert.ok(restored.sock.sent.some((f) => JSON.stringify(f.body).includes('reply.md')));
  await assert.rejects(fs.stat(file));
  assert.deepEqual(orca._storage.get(K.QUEUE_PREFIX + rt.meta.id), []);
});

test('retry only sends unconfirmed files and text after the connection returns', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt, handoffs, sock } = ctx;
  await receive(ctx, 'retry');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  const item = rt.queue.items[0];
  await item.stream.ack;
  item.stream.supported = false;
  const file = path.join(bridge.outboxRoot, item.request_id, 'report.txt');
  await fs.writeFile(file, 'test');
  const original = rt.conn.sendMarkdown.bind(rt.conn);
  rt.conn.sendMarkdown = async (id, text) => text.includes('(2/3)') ? { ok: false, errcode: -2 } : original(id, text);
  const request_id = handoffs[0].body.request_id;
  const response = { request_id, answer: '报告'.repeat(1500), files: [file] };
  assert.ok((await bridge.onComplete(response)).extra.queued);
  assert.equal(item.delivery.nextFile, 1);
  assert.equal(item.delivery.segment, 1);
  assert.ok((await bridge.onComplete(response)).extra.duplicate);
  assert.equal(sock.sent.filter((f) => f.cmd === 'aibot_upload_media_init').length, 1);
  bridge.disconnect(rt.meta.id);
  await bridge.connect(rt.meta.id);
  await waitFor(() => rt.queue.items.length === 0);
  const resumed = FakeSocket.instances.at(-1).sent;
  assert.equal(resumed.filter((f) => f.cmd === 'aibot_upload_media_init').length, 0);
  const parts = resumed.filter((f) => f.body?.markdown).map((f) => f.body.markdown.content);
  assert.equal(parts.length, 2);
  assert.ok(parts[0].includes('(2/3)'));
  assert.ok(parts[1].includes('(3/3)'));
  assert.equal(handoffs.length, 1);
});

test('a cancelled QR poll cannot create a late connection and a partial write rolls credentials back', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, orca } = ctx;
  let done;
  bridge.qr.pollQrCode = () => new Promise((resolve) => { done = resolve; });
  const { scode } = await bridge.startQr({ orcaBotId: 'b1' });
  const pending = bridge.tickQr(scode);
  bridge.cancelQr(scode);
  done({ kind: 'success', botId: 'unused', secret: 'unused' });
  await pending;
  assert.equal(bridge.conns.size, 1);
  const set = orca.storage.set;
  orca.storage.set = (key, v) => {
    if (key === K.CONNECTIONS) throw new Error('storage down');
    return set(key, v);
  };
  const failed = await bridge.bindManual({ orcaBotId: 'b1', botId: 'new', secret: 'other' });
  assert.equal(failed.ok, false);
  assert.equal(bridge.conns.size, 1);
  assert.equal(orca._secrets.size, 1);
});

test('CLI sends only a request ID and reads full context and an isolated outbox over loopback', async (t) => {
  const ctx = await setup({ captureIdOnly: true });
  t.after(ctx.cleanup);
  const { bridge, rt, handoffs } = ctx;
  const text = '完整长消息'.repeat(1800);
  await bridge.appendHistoryFor(rt, 'single:u1', { user: '私聊内容', assistant: '上轮回答' });
  await receive(ctx, 'private-call', text, 'u1', { quote: { msgtype: 'text', text: { content: '引用段落' } } });
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  const { request_id } = handoffs[0].body;
  assert.deepEqual(handoffs[0].body, { request_id });
  async function read(id) {
    const response = await fetch(bridge.callback.url + '/callback/request', {
      method: 'POST', headers: { authorization: 'Bearer ' + bridge.callback.token },
      body: JSON.stringify({ request_id: id }),
    });
    return response.json();
  }
  const request = await read(request_id);
  assert.equal(request.text, text);
  assert.equal(request.history[1].text, '上轮回答');
  assert.equal(request.context[0].text, '引用段落');
  assert.equal(request.outbox, path.join(bridge.outboxRoot, request_id));
  const other = path.join(bridge.outboxRoot, 'other.txt');
  await fs.writeFile(other, 'outside this task');
  assert.equal((await bridge.onSendFile({ request_id, path: other })).ok, false);
  const file = path.join(request.outbox, 'result.txt');
  await fs.writeFile(file, 'ok');
  const old = new Date(Date.now() - 10 * 24 * 3600 * 1000);
  await fs.utimes(file, old, old);
  await bridge.cleanupAttachments();
  assert.equal(await fs.readFile(file, 'utf8'), 'ok');
  assert.ok((await bridge.onSendFile({ request_id, path: file })).ok);
  assert.equal((await read('other')).ok, false);
  await bridge.onComplete({ request_id, answer: '已经完成' });
  assert.equal((await read(request_id)).ok, false);
  await bridge.cleanupAttachments();
  await assert.rejects(() => fs.stat(file), { code: 'ENOENT' });
});

test('live stdio ask reattaches to a replacement worker and the original card returns one answer', { timeout: 12000 }, async (t) => {
  const { spawn } = await import('node:child_process');
  const { createInterface } = await import('node:readline');
  const ctx = await setup({ captureIdOnly: true });
  await receive(ctx, 'ask-with-restart');
  await waitFor(() => ctx.rt.queue.items[0]?.state === 'dispatched');
  const request_id = ctx.handoffs[0].body.request_id;
  const child = spawn(process.execPath, [ctx.bridge.mcpPath], {
    stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true, env: { ...process.env, ORCA_WECOM_CONNECTOR_HOME: ctx.tmp },
  });
  t.after(() => { child.stdin.end(); child.kill(); });
  const responses = [];
  createInterface({ input: child.stdout }).on('line', (line) => { responses.push(JSON.parse(line)); });
  const call = (id, name, args) => {
    child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method: 'tools/call',
      params: { name, arguments: { request_id, ...args } },
    }) + '\n');
  };
  call(1, 'wecom_read_request', {});
  await waitFor(() => responses.length === 1);
  assert.equal(JSON.parse(responses[0].result.content[0].text).text, 'hello');
  call(2, 'wecom_ask', { question: '继续？', options: ['继续', '返回'] });
  await waitFor(() => ctx.sock.sent.some((f) => f.body?.template_card?.task_id.startsWith('ask_')));
  const task = [...ctx.rt.asksByTask.keys()][0];
  const restored = await restart(ctx, t);
  assert.ok(restored.rt.asksByTask.has(task));
  await click(restored, task, 'opt_1');
  await waitFor(() => responses.length === 2, { timeoutMs: 5000 });
  const answer = JSON.parse(responses[1].result.content[0].text);
  assert.equal(answer.answer, '返回');
  assert.equal(answer.optionIndex, 1);
  assert.ok(!restored.sock.sent.some((f) => f.cmd === 'aibot_send_msg' && f.body?.template_card));
  call(3, 'wecom_complete', { answer: '任务结束' });
  await waitFor(() => responses.length === 3);
  assert.equal(responses[2].result.isError, false);
  assert.equal(restored.rt.queue.items.length, 0);
  assert.equal(ctx.handoffs.length, 1);
});

test('stop while waiting for receipt skips stale card fallback and reports uncertain host status', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt, sock } = ctx;
  let finish;
  rt.conn.respondStreamWithCard = () => new Promise(resolve => { finish = resolve; });
  await receive(ctx, 'stop-race');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  await click(ctx, rt.queue.items[0].stream.stopTaskId, 'stop');
  finish({ ok: false });
  await waitFor(() => sock.sent.some((f) => f.body.markdown?.content.includes('后台任务可能仍在执行')));
  assert.equal(sock.sent.some((f) => f.cmd === 'aibot_send_msg' && f.body.template_card), false);
  assert.equal(sock.sent.find((f) => f.cmd === 'aibot_respond_update_msg').body.template_card.main_title.title, '已停止接收');
  assert.equal(rt.queue.items.length, 0);
});

test('group mention before pair burns the code, private verification preserves legacy invitations', async (t) => {
  const ctx = await setup({ paired: false });
  t.after(ctx.cleanup);
  const { bridge, rt, handoffs } = ctx;
  const old = rt.pairing.snapshot().pairingCode;
  await receive(ctx, 'accident', '@Coder pair ' + old, 'u1', { chattype: 'group', chatid: 'g' });
  assert.notEqual(rt.pairing.snapshot().pairingCode, old);
  await receive(ctx, 'stolen', 'pair ' + old, 'u2');
  assert.equal(rt.meta.ownerUserId, '');
  rt.meta.ownerUserId = 'u1';
  rt.meta.allowedUsers = ['u3'];
  rt.meta.allowedGroups = ['g'];
  await receive(ctx, 'other', 'pair ' + rt.pairing.snapshot().pairingCode, 'u2');
  assert.equal(rt.meta.pairedOwner, false);
  await pairOwner(bridge, rt, 'u1');
  assert.equal(rt.meta.pairedOwner, true);
  assert.deepEqual(rt.meta.allowedUsers, ['u3']);
  assert.deepEqual(rt.meta.allowedGroups, ['g']);
  assert.equal(handoffs.length, 0);
});

test('a failed refusal ACK allows the next attempt and each conversation has its own cooldown', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { rt, handoffs } = ctx;
  let notices = 0;
  rt.conn.respond = async () => ({ ok: ++notices > 1 });
  for (const id of ['g1', 'g1', 'g1', 'g2']) {
    await receive(ctx, crypto.randomUUID(), '@Coder hi', 'visitor', { chattype: 'group', chatid: id });
  }
  assert.equal(notices, 3);
  assert.equal(handoffs.length, 0);
});

test('request cannot send from another outbox', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, handoffs } = ctx;
  await receive(ctx, 'legacy-file');
  await waitFor(() => handoffs.length === 1);
  const { request_id } = handoffs[0].body;
  const dir = path.join(bridge.outboxRoot, 'req_' + crypto.randomUUID());
  await fs.mkdir(dir, { recursive: true });
  const file = path.join(dir, 'other.txt');
  await fs.writeFile(file, 'other');
  assert.equal((await bridge.onSendFile({ request_id, path: file })).ok, false);
  assert.equal((await bridge.onComplete({ request_id, answer: 'file', files: [file] })).status, 400);
});

async function vote(ctx, taskId, ids, userid = 'u1', key = 'choices', place = {}) {
  const req_id = crypto.randomUUID();
  return ctx.bridge.onCallback(ctx.rt, 'event', {
    from: { userid }, chattype: 'single', ...place, msgid: req_id,
    event: { eventtype: 'template_card_event', template_card_event: {
      task_id: taskId, event_key: 'submit',
      ...(ids && { selected_items: [{ question_key: key, option_ids: ids }] }),
    } },
  }, { req_id });
}

test('wecom_ask handles multi-select, long lists, missing selections and a file reply', async (t) => {
  const ctx = await setup({ captureIdOnly: true });
  t.after(ctx.cleanup);
  const { bridge, rt, handoffs } = ctx;
  await receive(ctx, 'mcp-multi');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  const { request_id } = handoffs[0].body;
  const options = Array.from({ length: 26 }, (_, i) => '选项' + (i + 1));
  const ask = (opts) => bridge.onAsk({ request_id, question: '怎么选？', options: opts, multi_select: true });
  const pending = ask(options.slice(0, 20));
  const taskId = rt.pendingAsks.get('single:u1').taskId;
  await vote(ctx, taskId, null);
  assert.ok(rt.pendingAsks.get('single:u1'));
  await vote(ctx, taskId, ['opt_19', 'opt_2']);
  assert.deepEqual((await pending).extra, { answer: '选项20、选项3', answers: ['选项20', '选项3'], optionIndices: [19, 2] });
  const long = ask(options);
  await receive(ctx, 'invalid-indices', '1,40');
  assert.ok(rt.pendingAsks.get('single:u1'));
  await receive(ctx, 'valid', '2、15，26');
  assert.deepEqual((await long).extra.optionIndices, [1, 14, 25]);
  const file = bridge.onAsk({ request_id, question: '请发图片' });
  await receive(ctx, 'imageReply', '', 'u1', {
    msgtype: 'image', image: { url: 'https://media.example/img', aeskey: ctx.mediaKey.toString('base64') },
  });
  const { attachments } = (await file).extra;
  assert.equal(attachments[0].type, 'image');
  assert.deepEqual(await fs.readFile(attachments[0].path), ctx.png);
  assert.equal(handoffs.length, 1);
});

test('full 20480-byte stream and failed attachment fallback keep all text beyond five segments', async (t) => {
  const ctx = await setup({ captureIdOnly: true });
  t.after(ctx.cleanup);
  const { bridge, sock, rt, handoffs } = ctx;
  const answer = 'x'.repeat(20480);
  await receive(ctx, 'limit');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  assert.ok((await bridge.onComplete({ request_id: handoffs[0].body.request_id, answer })).ok);
  assert.ok(sock.sent.some((f) => f.body.stream?.content === answer && f.body.stream.finish));
  rt.conn.uploadMedia = async () => { throw new Error('mock failure'); };
  await receive(ctx, 'long');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  const content = '多字节中文🍊'.repeat(3550) + '正文最后一行';
  assert.ok((await bridge.onComplete({ request_id: handoffs[1].body.request_id, answer: content })).ok);
  const segments = sock.sent.filter((f) => f.body.markdown).map((f) => f.body.markdown.content);
  assert.ok(segments.length > 5);
  assert.equal(segments.map((s) => s.replace(/\n\(\d+\/\d+\)$/, '')).join(''), content);
  assert.equal(rt.queue.items.length, 0);
});

test('group follow-ups keep other senders’ messages separate and recheck access on card clicks', async (t) => {
  const ctx = await setup({ captureIdOnly: true });
  t.after(ctx.cleanup);
  const { bridge, rt, handoffs } = ctx;
  const id = rt.meta.id, place = { chattype: 'group', chatid: 'team' };
  await bridge.updateConnection({ id, allowedGroups: 'team', allowedUsers: ['u3'] });
  await receive(ctx, 'asker', '@Bot test', 'u2', place);
  await waitFor(() => handoffs.length === 1);
  const { request_id } = handoffs[0].body;
  const ask = bridge.onAsk({ request_id, question: '选项', options: ['a', 'b'] });
  const task = [...rt.asksByTask.keys()][0];
  await receive(ctx, 'other', '@Bot other question', 'u3', place);
  assert.equal(rt.queue.items[1]?.sender_id, 'u3');
  await click(ctx, task, 'opt_0', 'u3', place);
  await click(ctx, task, 'opt_0', 'u2', { ...place, chatid: 'elsewhere', msgid: 'other-place' });
  await bridge.updateConnection({ id, allowedGroups: [] });
  await click(ctx, task, 'opt_0', 'u2', { ...place, msgid: 'revoked' });
  assert.equal(rt.pendingAsks.size, 1);
  await bridge.updateConnection({ id, allowedGroups: ['team'] });
  await click(ctx, task, 'opt_1', 'u2', place);
  assert.equal((await ask).extra.answer, 'b');
  const multi = bridge.onAsk({ request_id, question: '选多个', options: ['a', 'b'], multi_select: true });
  await vote(ctx, [...rt.asksByTask.keys()][0], ['opt_0', 'opt_1'], 'u2', 'choices', place);
  assert.deepEqual((await multi).extra.answers, ['a', 'b']);
  await bridge.onComplete({ request_id, answer: 'done' });
  await waitFor(() => handoffs.length === 2);
  assert.equal(handoffs[1].body.request_id, rt.queue.items[0].request_id);
});

test('partial delivery persists skipped file numbers, sends valid files once and never reveals blocked paths', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt, orca, tmp } = ctx;
  await receive(ctx, 'files');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  const { request_id } = rt.queue.items[0];
  const root = path.join(bridge.outboxRoot, request_id);
  await fs.mkdir(root, { recursive: true });
  const files = ['a.txt','empty.txt','b.txt','missing.txt','changed.txt'].map((f) => path.join(root, f));
  await Promise.all(files.slice(0, 3).map((file, i) => fs.writeFile(file, i === 1 ? '' : 'file')));
  await fs.writeFile(files[4], 'version 1');
  files.push(path.join(tmp, 'private-name.txt'));
  bridge.disconnect(rt.meta.id);
  const result = await bridge.onComplete({ request_id, answer: '完整正文', files });
  assert.ok(result.extra.queued);
  const saved = orca._storage.get(K.QUEUE_PREFIX + rt.meta.id)[0].delivery;
  assert.equal(saved.skipped.length, 3);
  assert.doesNotMatch(JSON.stringify(saved), /private-name/);
  await fs.writeFile(files[4], 'changed version 2');
  await bridge.connect(rt.meta.id);
  await waitFor(() => !rt.queue.items.length);
  const frames = FakeSocket.instances.at(-1).sent;
  assert.equal(frames.filter((f) => f.cmd === 'aibot_upload_media_init').length, 2);
  const txt = JSON.stringify(frames);
  assert.match(txt, /完整正文/);
  for (const i of [2, 4, 5, 6]) assert.ok(txt.includes('附件 ' + i + '（'));
  assert.doesNotMatch(txt, /private-name/);
});

test('manual check requires an active socket, available Bot, local MCP without sending a real task', async (t) => {
  const ctx = await setup({ captureIdOnly: true });
  t.after(ctx.cleanup);
  const { bridge, rt, handoffs } = ctx;
  const id = rt.meta.id;
  const check = () => bridge.handle('wecom.conn.test', { id });
  const flags = (r) => r.checks.map((c) => c.ok);
  const tool = { name: 'wecom-connector', detail: 'node ' + bridge.mcpPath };
  bridge.cliApi.listBotTools = async () => ({ own: [tool] });
  const [r, second] = await Promise.all([check(), check()]);
  assert.deepEqual(flags(r), [true, true, true]);
  assert.deepEqual(second, r);
  assert.equal(handoffs.length, 0);
  bridge.disconnect(id);
  const offline = await check();
  assert.equal(offline.ok, false);
  assert.deepEqual(flags(offline), [false, true, true]);
  await bridge.connect(id);
  await waitFor(() => rt.conn.online);
  tool.remote = true;
  assert.deepEqual(flags(await check()), [true, true, false]);
  tool.remote = false;
  const token = bridge.callback.token;
  bridge.callback.token = 'stale';
  assert.deepEqual(flags(await check()), [true, true, false]);
  bridge.callback.token = token;
  bridge.cliApi.listBots = async () => [{ id: 'b1', paused: true }];
  assert.deepEqual(flags(await check()), [true, false, true]);
  bridge.cliApi.listBots = async () => [];
  assert.match((await check()).error, /找不到/);
  assert.equal(handoffs.length, 0);
});

test('updating a Secret validates before saving, rolls back on failure and preserves local configuration and tasks', async (t) => {
  const ctx = await setup({ captureIdOnly: true });
  t.after(ctx.cleanup);
  const { bridge, rt, orca, handoffs } = ctx;
  const id = rt.meta.id;
  const key = K.SECRET_PREFIX + id;
  const rotate = (secret) => bridge.handle('wecom.conn.secret', { id, secret });
  await bridge.updateConnection({ id, allowedUsers: ['u2'], allowedGroups: ['g1'] });
  await receive(ctx, 'active');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  const item = rt.queue.items[0];
  const meta = structuredClone(rt.meta);
  bridge.SocketImpl = class extends FakeSocket {
    send(data) {
      const f = JSON.parse(data);
      if (f.cmd === 'aibot_subscribe' && f.body.secret === 'bad-candidate') {
        queueMicrotask(() => this.push({ headers: f.headers, errcode: 401, errmsg: f.body.secret }));
        return true;
      }
      return super.send(data);
    }
  };
  assert.equal((await rotate('  ')).ok, false);
  const invalid = rotate('bad-candidate');
  assert.equal((await rotate('competing')).ok, false);
  assert.equal(bridge.disconnect(id).ok, false);
  assert.equal((await bridge.removeConnection(id)).ok, false);
  assert.match((await invalid).error, /验证失败/);
  await waitFor(() => rt.conn?.online);
  assert.equal(rt.conn.secret, 'sec-feat');
  assert.equal(orca._secrets.get(key), 'sec-feat');
  const save = orca.secrets.set;
  orca.secrets.set = async () => { throw Error('no storage'); };
  assert.equal((await rotate('unsaved-candidate')).ok, false);
  await waitFor(() => rt.conn?.online);
  assert.equal(rt.conn.secret, 'sec-feat');
  assert.equal(orca._secrets.get(key), 'sec-feat');
  orca.secrets.set = save;
  const result = await rotate(' updated-candidate ');
  assert.equal(result.ok, true);
  assert.equal(rt.conn.online, true);
  assert.equal(rt.conn.secret, 'updated-candidate');
  assert.equal(orca._secrets.get(key), 'updated-candidate');
  assert.deepEqual(rt.meta, meta);
  assert.equal(rt.queue.items[0], item);
  assert.equal(handoffs.length, 1);
  assert.doesNotMatch(JSON.stringify([result, bridge.diagnostics(), await bridge.snapshot(),
    bridge.log.recent(50), [...orca._storage.values()]]), /-candidate/);
  bridge.disconnect(id);
  assert.equal((await rotate('offline-candidate')).ok, true);
  assert.equal(rt.conn, null);
  await bridge.connect(id);
  await waitFor(() => rt.conn.online);
  assert.equal(rt.conn.secret, 'offline-candidate');
  assert.equal((await bridge.onComplete({ request_id: item.request_id, answer: 'ok' })).ok, true);
});

test('receipt text follows actual dispatch slots across simultaneous chats', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt, sock, handoffs } = ctx;
  await bridge.updateConnection({ id: rt.meta.id, allowedUsers: ['u2', 'u3', 'u4'] });
  const send = async (id, user) => {
    await receive(ctx, id, '新任务', user);
    return sock.sent.find((f) => f.headers?.req_id === 'cb-' + id && f.body?.stream)?.body.stream.content;
  };
  assert.equal(await send('one', 'u1'), '已收到，正在处理…');
  assert.match(await send('again', 'u1'), /本会话前面还有 1 条/);
  assert.equal(await send('two', 'u2'), '已收到，正在处理…');
  assert.equal(await send('three', 'u3'), '已收到，正在处理…');
  assert.match(await send('four', 'u4'), /其他会话/);
  await waitFor(() => handoffs.length === 3);
  assert.equal(rt.queue.pendingCount, 2);
  await bridge.onComplete({ request_id: rt.queue.items.find((it) => it.sender_id === 'u2').request_id, answer: 'ok' });
  await waitFor(() => handoffs.length === 4);
  assert.equal(handoffs[3].body.sender_id, 'u4');
});

test('only a group question’s sender can attach a quoted file to its follow-up', async (t) => {
  const ctx = await setup({ captureIdOnly: true });
  t.after(ctx.cleanup);
  const { rt, bridge, handoffs, mediaKey } = ctx;
  const place = { chattype: 'group', chatid: 'team' };
  await bridge.updateConnection({ id: rt.meta.id, allowedGroups: ['team'] });
  await receive(ctx, 'quoted-owner', '@Bot 看图', 'u2', place);
  await waitFor(() => handoffs.length === 1);
  const request_id = handoffs[0].body.request_id;
  const answer = bridge.onAsk({ request_id, question: '请提供图片' });
  const quote = { msgtype: 'image', image: { url: 'https://media.example/enc', aeskey: mediaKey.toString('base64') } };
  await receive(ctx, 'someone-else', '@Bot 另一张图片', 'u3', { ...place, quote });
  assert.equal(rt.pendingAsks.size, 1);
  assert.equal(rt.queue.items[0].attachments.length, 0);
  assert.equal(rt.queue.items[1].attachments.length, 1);
  await receive(ctx, 'quoted-answer', '@Bot 这张', 'u2', { ...place, quote });
  assert.equal(rt.pendingAsks.size, 0);
  const { extra } = await answer;
  assert.equal(extra.answer, '这张');
  assert.equal(extra.attachments[0].type, 'image');
  assert.notEqual(extra.attachments[0].path, rt.queue.items[1].attachments[0].path);
});

test('a missing in-scope attachment still delivers the reply and a brief notice', async (t) => {
  const ctx = await setup({ captureIdOnly: true });
  t.after(ctx.cleanup);
  const { rt, bridge, sock } = ctx;
  await receive(ctx, 'missing');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  const { request_id } = rt.queue.items[0];
  const file = path.join(bridge.outboxRoot, request_id, 'missing.txt');
  const r = await bridge.onComplete({ request_id, answer: '全部正文', files: [file] });
  assert.ok(r.ok);
  assert.equal(rt.queue.items.length, 0);
  const text = sock.sent.find((f) => f.body?.stream?.finish).body.stream.content;
  assert.match(text, /^全部正文/);
  assert.match(text, /附件 1（文件不存在或无法读取）/);
  assert.doesNotMatch(text, /missing.txt/);
});

test('a stalled Secret check can time out or shut down without saving or leaving a retry socket', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { rt, bridge, orca } = ctx;
  const id = rt.meta.id;
  const old = rt.conn;
  bridge.SocketImpl = class extends FakeSocket {
    send(data) {
      if (JSON.parse(data).cmd === 'aibot_subscribe') return true;
      return super.send(data);
    }
  };
  const timer = bridge.timers.setTimeout;
  let expire;
  bridge.timers.setTimeout = (cb, ms) => {
    if (ms === 12000) { expire = cb; return null; }
    return timer(cb, ms);
  };
  const first = bridge.updateSecret({ id, secret: 'timeout-secret' });
  const trial = FakeSocket.instances.at(-1);
  expire();
  assert.equal((await first).ok, false);
  assert.ok(trial.closed);
  assert.equal(rt.conn, old);
  await waitFor(() => old.online);
  const second = bridge.updateSecret({ id, secret: 'interrupted-secret' });
  const interrupted = FakeSocket.instances.at(-1);
  await bridge.stop();
  assert.equal((await second).ok, false);
  assert.ok(interrupted.closed);
  assert.equal(rt.conn, null);
  assert.equal(orca._secrets.get(K.SECRET_PREFIX + id), 'sec-feat');
});

test('upgrade preserves pairing, invitations and Bot secret without reading legacy Webhook credentials', async (t) => {
  const ctx = await setup({ captureIdOnly: true });
  const { orca, bridge, rt } = ctx;
  await bridge.updateConnection({ id: rt.meta.id, allowedUsers: ['u2'], allowedGroups: ['project'] });
  const [saved] = orca._storage.get(K.CONNECTIONS);
  Object.assign(saved, { automationId: 'old', hookId: 'old', hasWebhook: true, nativePrompts: true,
    approvalUsers: ['u2'], toolName: 'wecom-connector' });
  const reads = [];
  const get = orca.secrets.get;
  orca.secrets.get = async (key) => { reads.push(key); return get(key); };
  const upgraded = await restart(ctx, t);
  assert.deepEqual(reads, [K.SECRET_PREFIX + rt.meta.id]);
  assert.equal(upgraded.rt.meta.ownerUserId, 'u1');
  assert.deepEqual(upgraded.rt.meta.allowedGroups, ['project']);
  assert.deepEqual(upgraded.rt.meta.allowedUsers, ['u2']);
  assert.equal(upgraded.rt.meta.nativePrompts, undefined);
  await receive(upgraded, 'legacychoice', '审批 ab12de34 1');
  assert.equal(ctx.handoffs.length, 0);
  await receive(upgraded, 'after-upgrade', 'hello', 'u2');
  await waitFor(() => ctx.handoffs.length === 1);
  const { request_id } = ctx.handoffs[0].body;
  assert.equal(ctx.handoffs[0].bot, rt.meta.orcaBotId);
  assert.equal((await upgraded.bridge.onReadRequest({ request_id })).extra.text, 'hello');
  await upgraded.bridge.onComplete({ request_id, answer: 'ok' });
});

test('uncertain CLI outcome waits for one MCP result and never re-dispatches the same request', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt } = ctx;
  let calls = 0;
  bridge.cliApi.sendHandoff = async () => {
    calls++;
    throw Object.assign(new Error('receipt missing'), { uncertain: true });
  };
  await receive(ctx, 'late-result');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  await bridge.sweep();
  await bridge.drain(rt);
  assert.equal(calls, 1);
  const {request_id} = rt.queue.items[0];
  assert.ok((await bridge.onComplete({request_id, answer:'done'})).ok);
  assert.equal((await bridge.onComplete({request_id, answer:'dup'})).extra.duplicate, true);
  assert.equal(rt.queue.items.length, 0);
});

test('Bot denial releases the chat and silent requests expire without background CLI polling', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt } = ctx;
  let calls = 0;
  bridge.cliApi.sendHandoff = async () => { if (++calls === 1) throw new Error('paused'); };
  await receive(ctx, 'denied');
  await receive(ctx, 'queued');
  await waitFor(() => calls === 2 && rt.queue.items[0]?.state === 'dispatched');
  const item = rt.queue.items[0];
  item.dispatched_at = Date.now() - bridge.settings.requestTimeoutSec * 1000 - 2000;
  await bridge.sweep();
  assert.equal(rt.queue.items.length, 0);
  assert.equal(calls, 2);
});

test('concurrent inbound chats share a single bot status check after cache expiry', async (t) => {
  const ctx = await setup({ captureIdOnly: true });
  t.after(ctx.cleanup);
  const { bridge, rt } = ctx;
  bridge.botsCache.at = 0;
  let reads = 0;
  bridge.cliApi.listBots = async () => {
    reads++;
    await new Promise((r) => setTimeout(r, 25));
    return [{id: 'b1', name:'Coder', paused:false}];
  };
  await Promise.all(['g1','g2','g3'].map((chatid) =>
    receive(ctx, chatid, 'hello', 'u1', { chattype: 'group', chatid })));
  await waitFor(() => rt.queue.inflightCount === 3);
  assert.equal(reads, 1);
});
