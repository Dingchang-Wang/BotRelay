import test from 'node:test';
import assert from 'node:assert/strict';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import crypto from 'node:crypto';
import { Bridge, K } from '../main.mjs';
import { makeFakeOrca, FakeSocket, waitFor, pairOwner } from './helpers.mjs';
import { AUTO_PROMPT, makeSteps } from '../lib/provision.mjs';
import { buildAskCard } from '../lib/cards.mjs';

function encryptPayload(buf, key) {
  const mod = buf.length % 32;
  const pad = mod === 0 ? 32 : 32 - mod;
  const padded = Buffer.concat([buf, Buffer.alloc(pad, pad)]);
  const cipher = crypto.createCipheriv('aes-256-cbc', key, key.subarray(0, 16));
  cipher.setAutoPadding(false);
  return Buffer.concat([cipher.update(padded), cipher.final()]);
}

async function setup({ paused = false, paired = true, localRequest = false } = {}) {
  const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'wecom-feat-test-'));
  process.env.ORCA_WECOM_CONNECTOR_HOME = tmp;
  const orca = makeFakeOrca();
  const fetchCalls = [];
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
    fetchCalls.push({ url, body: JSON.parse(init.body) });
    return { ok: true, status: 200, text: async () => 'ok' };
  };
  const cancelRunCalls = [];
  const bridge = new Bridge({
    orca,
    SocketImpl: FakeSocket,
    rpcCall: async () => ({}),
    cliPath: 'orca',
    fetchImpl,
    cancelRunImpl: async (rt, requestId) => { cancelRunCalls.push({ rt, requestId }); return true; },
    cliApi: {
      listBots: async () => [{ id: 'b1', name: 'Coder', agent: 'claude', paused }],
      listBotTools: async () => ({ own: [], inherited: [] }),
      addBotTool: async () => ({}),
      removeBotTool: async () => ({}),
      listAutomations: async () => [],
      createWebhookAutomation: async () => ({ id: 'a1' }),
      removeAutomation: async () => ({}),
      listWebhooks: async () => [],
    },
    qr: { requestQrCode: async () => ({ ok: true, scode: 's', authUrl: 'https://x' }), pollQrCode: async () => ({ kind: 'init' }) },
    provisionImpl: async (input) => {
      const steps = makeSteps().map((s) => ({ ...s, state: 'done', detail: '' }));
      input.onStep?.(steps);
      return { localRequest, automationId: 'a' + (input.inUse.length + 1), hookId: 'wh1', webhookUrl: 'https://hooks.example/secret', toolName: 'wecom-connector', steps };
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
    bridge, orca, rt, sock, tmp, fetchCalls, mediaGets, png, mediaKey, cancelRunCalls,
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
    const { bridge, rt, fetchCalls, png, mediaKey } = ctx;
    await bridge.onCallback(rt, 'message', {
      msgid: 'img-1', chattype: 'single', from: { userid: 'u1', name: 'Alice' }, msgtype: 'image',
      image: { url: 'https://media.example/enc', aeskey: mediaKey.toString('base64') },
    }, { req_id: 'cb-img' });
    await waitFor(() => fetchCalls.length === 1);
    const body = fetchCalls[0].body;
    assert.equal(body.attachments.length, 1);
    assert.equal(body.attachments[0].type, 'image');
    assert.equal(path.relative(bridge.attachmentsRoot, body.attachments[0].path).split(path.sep)[0], rt.meta.id);
    assert.equal(body.attachments[0].mime, 'image/png');
    assert.equal(body.attachments[0].name, 'photo.png');
    assert.ok(body.text.includes('[image:'));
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
    const { bridge, rt, sock, fetchCalls, tmp } = ctx;
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-out', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: '给我文件' },
    }, { req_id: 'cb-out' });
    await waitFor(() => fetchCalls.length === 1);
    const req1 = fetchCalls[0].body.request_id;
    await fs.mkdir(ctx.bridge.outboxRoot, { recursive: true });
    const filePath = path.join(ctx.bridge.outboxRoot, 'report.png');
    await fs.writeFile(filePath, ctx.png);
    // 白名单外路径应被拒绝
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

    // 3800–16000 字区间：流式按 20KB 字节上限完整发送，不再截断
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-mid', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: 'mid' },
    }, { req_id: 'cb-mid' });
    await waitFor(() => fetchCalls.length === 2);
    const reqMid = fetchCalls[1].body.request_id;
    const midAnswer = '中'.repeat(5500); // 16500 bytes < 19000，15000 chars > 3800
    const midRes = await bridge.onComplete({ request_id: reqMid, answer: midAnswer });
    assert.equal(midRes.ok, true);
    const midFinal = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').at(-1);
    assert.equal(midFinal.body.stream.content, midAnswer);
    assert.ok(!midFinal.body.stream.content.includes('…'));

    // 超过 19000 字节（CJK）→ reply.md 附件 + 摘要
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-long', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: 'long' },
    }, { req_id: 'cb-long' });
    await waitFor(() => fetchCalls.length === 3);
    const req2 = fetchCalls[2].body.request_id;
    const longAnswer = '长内容'.repeat(4000); // 12000 字，36000 字节 > 19000
    const longRes = await bridge.onComplete({ request_id: req2, answer: longAnswer });
    assert.equal(longRes.ok, true);
    assert.ok(sock.sent.some((f) => f.cmd === 'aibot_send_msg' && f.body.msgtype === 'file' && f.body.file.media_id === 'media-1'));
    const longFinal = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').at(-1);
    assert.ok(longFinal.body.stream.content.includes('reply.md'));

    // 超过流式安全时限 → 主动推送 markdown，不再 finish 流式
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-old', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: 'slow' },
    }, { req_id: 'cb-old' });
    await waitFor(() => fetchCalls.length === 4);
    const req3 = fetchCalls[3].body.request_id;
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
    const { bridge, rt, sock, fetchCalls } = ctx;
    // 已经私聊配对的所有者 u1
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-ask', chattype: 'single', from: { userid: 'u1', name: 'Alice' }, msgtype: 'text', text: { content: 'ask' },
    }, { req_id: 'cb-ask' });
    await waitFor(() => fetchCalls.length === 1);
    const req1 = fetchCalls[0].body.request_id;
    const askP = bridge.onAsk({ request_id: req1, question: '选哪个？', options: ['A', 'B'] });
    await waitFor(() => rt.pendingAsks.size === 1);
    const cardMsg = sock.sent.filter((f) => f.cmd === 'aibot_send_msg' && f.body.msgtype === 'template_card').at(-1);
    const taskId = cardMsg.body.template_card.task_id;
    // 未授权用户点击按钮
    await bridge.onCallback(rt, 'event', {
      from: { userid: 'u2' }, chattype: 'single',
      event: { eventtype: 'template_card_event', template_card_event: { event_key: 'opt_0', task_id: taskId } },
    }, { req_id: 'ev-bad' });
    assert.equal(rt.pendingAsks.size, 1);
    const badUpdate = sock.sent.filter((f) => f.cmd === 'aibot_respond_update_msg').at(-1);
    assert.equal(badUpdate.body.template_card.main_title.title, '无权限');
    assert.deepEqual(badUpdate.body.userids, ['u2']);
    // 所有者点击 B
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

    // Stop 卡片
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-stop', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: 'work' },
    }, { req_id: 'cb-stop' });
    await waitFor(() => fetchCalls.length === 2);
    const req2 = fetchCalls[1].body.request_id;
    const stopFrame = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg' && f.body.template_card).at(-1);
    const stopTask = stopFrame.body.template_card.task_id;
    assert.match(stopTask, /^stop_[0-9a-f]+$/);
    assert.ok(!JSON.stringify(stopFrame).includes(req2));
    // 非授权停止
    await bridge.onCallback(rt, 'event', {
      from: { userid: 'u2' }, chattype: 'single',
      event: { eventtype: 'template_card_event', template_card_event: { event_key: 'stop', task_id: stopTask } },
    }, { req_id: 'ev-stop-bad' });
    assert.equal(rt.queue.items.length, 1);
    // 授权停止
    await bridge.onCallback(rt, 'event', {
      from: { userid: 'u1' }, chattype: 'single',
      event: { eventtype: 'template_card_event', template_card_event: { event_key: 'stop', task_id: stopTask } },
    }, { req_id: 'ev-stop-ok' });
    assert.equal(rt.queue.items.length, 0);
    const stoppedUpdate = sock.sent.filter((f) => f.cmd === 'aibot_respond_update_msg').at(-1);
    assert.equal(stoppedUpdate.body.template_card.main_title.title, '已停止');
    assert.ok(ctx.cancelRunCalls.some((c) => c.requestId === req2));
    const late = await bridge.onComplete({ request_id: req2, answer: 'late' });
    assert.equal(late.ok, true);
    assert.equal(late.extra.duplicate, true);

    // 仅传递用户主动引用的消息
    await bridge.onCallback(rt, 'message', {
      msgid: 'g-ctx', chattype: 'group', chatid: 'g1', aibotid: rt.meta.botId,
      from: { userid: 'u2', name: 'Bob' }, msgtype: 'text', text: { content: '背景信息' },
    }, { req_id: 'cb-g1' });
    await bridge.onCallback(rt, 'message', {
      quote: { msgtype: 'text', text: { content: '引用原文' } },
      msgid: 'g-ok', chattype: 'group', chatid: 'g1', aibotid: rt.meta.botId,
      from: { userid: 'u1', name: 'Alice' }, msgtype: 'text', text: { content: '@Coder 帮我看看' },
    }, { req_id: 'cb-g2' });
    await waitFor(() => fetchCalls.length === 3);
    const groupBody = fetchCalls[2].body;
    assert.equal(groupBody.context.length, 1);
    assert.deepEqual(groupBody.context[0], { kind: 'quote', text: '引用原文' });
    assert.ok(!JSON.stringify(groupBody).includes('背景信息'));
    await bridge.onComplete({ request_id: groupBody.request_id, answer: 'ok group' });

    // 配对码重新绑定 owner 为 u2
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

    // 诊断脱敏：不含名字、消息内容、secret、webhook、日志
    const diag = await bridge.handle('wecom.diagnostics');
    assert.ok(diag.json.includes('"plugin": "wecom-connector"'));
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

  // Bot 暂停
  const paused = await setup({ paused: true });
  try {
    const { bridge, rt, sock, fetchCalls } = paused;
    await bridge.onCallback(rt, 'message', {
      msgid: 'p1', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: 'hi' },
    }, { req_id: 'cb-p' });
    assert.equal(fetchCalls.length, 0);
    const frame = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').at(-1);
    assert.ok(frame.body.stream.content.includes('暂停'));
  } finally {
    await paused.cleanup();
  }
});

test('bridge: attachment cleanup, pending ask not timed out, manual bind failure cleanup', async () => {
  const ctx = await setup();
  try {
    const { bridge, rt, fetchCalls, orca } = ctx;
    // 附件清理：旧目录被删，新目录保留；超容量删最旧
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
    // 容量上限
    const bigDir = path.join(bridge.attachmentsRoot, 'c_test', 'big');
    await fs.mkdir(bigDir, { recursive: true });
    await fs.writeFile(path.join(bigDir, 'c.bin'), Buffer.alloc(2000));
    await fs.utimes(path.join(bridge.attachmentsRoot, 'c_test'), new Date(), new Date());
    await fs.utimes(newDir, new Date(Date.now() - 1000), new Date(Date.now() - 1000));
    cleaned = await bridge.cleanupAttachments({ now: Date.now(), ttlMs: 7 * 24 * 3600 * 1000, maxBytes: 2500 });
    assert.ok(cleaned.removed >= 1);
    assert.ok(cleaned.remainingBytes <= 2500);

    // 等待提问的请求不被 requestTimeoutSec 提前超时
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-pending', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: 'ask later' },
    }, { req_id: 'cb-pending' });
    await waitFor(() => fetchCalls.length === 1);
    const reqId = fetchCalls[0].body.request_id;
    const item = rt.queue.byRequestId(reqId);
    item.dispatched_at = Date.now() - 10 * 60 * 1000;
    const askP = bridge.onAsk({ request_id: reqId, question: '还在吗？', options: ['是', '否'] });
    await waitFor(() => rt.pendingAsks.size === 1);
    await bridge.sweep();
    assert.ok(rt.queue.byRequestId(reqId), 'pending ask request should not be timed out');
    const askMsg = ctx.sock.sent.filter((f) => f.cmd === 'aibot_send_msg' && f.body.msgtype === 'template_card').at(-1);
    assert.ok(askMsg);
    // 直接通过文本回复结束提问
    await bridge.onCallback(rt, 'message', {
      msgid: 'm-ans', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: '1' },
    }, { req_id: 'cb-ans' });
    const askRes = await askP;
    assert.equal(askRes.extra.answer, '是');
    await bridge.onComplete({ request_id: reqId, answer: 'ok' });

    // 手动绑定保存失败：清理新建自动化
    const removed = [];
    bridge.cliApi.removeAutomation = async (_cli, id) => { removed.push(id); };
    const origSet = orca.secrets.set;
    orca.secrets.set = async () => { throw new Error('secret store down'); };
    try {
      const res = await bridge.handle('wecom.bind.manual', { orcaBotId: 'b1', botId: 'wb-fail', secret: 's' });
      assert.equal(res.ok, false);
      assert.deepEqual(removed, ['a2']);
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
  const { rt, orca, bridge, fetchCalls } = ctx;
  const code = rt.pairing.snapshot().pairingCode;
  assert.match(code, /^\d{6}$/);
  await receive(ctx, 'first', 'claim', 'other');
  await receive(ctx, 'g', 'claim', 'other', { chattype: 'group', chatid: 'g1' });
  await receive(ctx, 'wrong', 'pair ' + code, 'other', { aibotid: 'wrong-bot' });
  await receive(ctx, 'no-actor', 'claim', '', { chattype: 'group', chatid: 'g1' });
  await receive(ctx, 'self', 'claim', rt.meta.botId);
  assert.equal(rt.meta.ownerUserId, '');
  assert.equal(rt.meta.seenPeople.length, 1);
  assert.equal(fetchCalls.length, 0);
  await Promise.all([receive(ctx, 'a', 'pair ' + code), receive(ctx, 'b', 'pair ' + code, 'u2')]);
  assert.equal(rt.meta.ownerUserId, 'u1');
  assert.equal(rt.pairing.snapshot().pairingCode, '');
  assert.equal('pairingCode' in orca._storage.get(K.CONNECTIONS)[0], false);
  await receive(ctx, 'replay', 'pair ' + code, 'u2');
  assert.equal(rt.meta.ownerUserId, 'u1');
  assert.equal(fetchCalls.length, 0);
  assert.equal((await bridge.updateConnection({ id: rt.meta.id, ownerUserId: 'u2' })).ok, true);
  assert.equal(rt.meta.ownerUserId, 'u1');
});

test('group grants allow replies to the sender’s own question and leave stop and DM rights unchanged', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt, fetchCalls, sock } = ctx;
  const place = { chattype: 'group', chatid: 'team', aibotid: rt.meta.botId };
  await bridge.updateConnection({ id: rt.meta.id, allowedGroups: 'team' });
  await receive(ctx, 'group', '@Bot team question', 'new', place);
  await waitFor(() => fetchCalls.length);
  const request_id = fetchCalls[0].body.request_id;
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
  assert.equal(fetchCalls.length, 1);
});

test('an early choice wins once, without waiting for an ACK, and long choices use numbered text', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt, fetchCalls, sock } = ctx;
  await receive(ctx, 'early');
  await waitFor(() => fetchCalls.length);
  const request_id = fetchCalls[0].body.request_id;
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
  const { bridge, rt, fetchCalls, mediaKey } = ctx;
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
  assert.equal(fetchCalls.length, 0);
  release();
  await Promise.all([first, next]);
  await waitFor(() => fetchCalls.length === 1);
  const payload = fetchCalls[0].body;
  assert.equal(payload.attachments[0].quoted, true);
  const card = ctx.sock.sent.find((f) => f.body.template_card && f.headers.req_id === 'cb-quoted');
  assert.equal(card.body.stream.id, receipt.body.stream.id);
  assert.ok(!JSON.stringify(payload).includes(quote.image.url));
  assert.ok(!JSON.stringify(payload).includes(quote.image.aeskey));
  await bridge.onComplete({ request_id: payload.request_id, answer: 'ok' });
  await waitFor(() => fetchCalls.length === 2);
  assert.equal(fetchCalls[1].body.text, '下一条');
  const file = await bridge.onSendFile({ request_id: fetchCalls[1].body.request_id, path: payload.attachments[0].path });
  assert.equal(file.ok, false);
});

async function restart(ctx, t) {
  const { bridge: old, orca, rt } = ctx;
  await old.stop();
  const bridge = new Bridge({
    orca, SocketImpl: FakeSocket, cliApi: old.cliApi, fetchImpl: old.fetchImpl, rpcCall: old.rpcCall,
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

test('restart accepts the original MCP callback without a second webhook dispatch', async (t) => {
  const ctx = await setup();
  await receive(ctx, 'in-flight');
  await waitFor(() => ctx.rt.queue.items[0]?.state === 'dispatched');
  const request_id = ctx.fetchCalls[0].body.request_id;
  const restored = await restart(ctx, t);
  assert.equal(restored.rt.queue.byRequestId(request_id).state, 'dispatched');
  assert.equal(restored.rt.meta.pairedOwner, true);
  const result = await restored.bridge.onComplete({ request_id, answer: '原任务的答复' });
  assert.ok(result.ok);
  assert.equal(ctx.fetchCalls.length, 1);
  assert.equal(restored.rt.queue.items.length, 0);
  assert.ok(restored.sock.sent.some((f) => JSON.stringify(f.body).includes('原任务的答复')));
});

test('recovered offline oversized result survives per-key storage limits and removes its pending file', async (t) => {
  const ctx = await setup();
  const { bridge, rt, fetchCalls, orca } = ctx;
  const set = orca.storage.set;
  orca.storage.set = async (k, v) => {
    if (Buffer.byteLength(JSON.stringify(v)) > 256 * 1024) throw new Error('storage limit exceeded');
    return set(k, v);
  };
  await receive(ctx, 'big');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  await rt.queue.items[0].stream.ack;
  bridge.disconnect(rt.meta.id);
  const request_id = fetchCalls[0].body.request_id;
  const result = await bridge.onComplete({ request_id, answer: '完整答复'.repeat(25000) });
  assert.ok(result.extra.queued);
  const queued = orca._storage.get(K.QUEUE_PREFIX + rt.meta.id);
  assert.match(queued.file, /^pending-.*\.json$/);
  const file = path.join(bridge.pendingRoot, queued.file);
  await fs.stat(file);
  const restored = await restart(ctx, t);
  await waitFor(() => restored.rt.queue.items.length === 0);
  await restored.rt.queue.lastSave;
  assert.equal(fetchCalls.length, 1);
  assert.equal(restored.sock.sent.filter((f) => f.cmd === 'aibot_upload_media_init').length, 1);
  assert.ok(restored.sock.sent.some((f) => JSON.stringify(f.body).includes('reply.md')));
  await assert.rejects(fs.stat(file));
  assert.deepEqual(orca._storage.get(K.QUEUE_PREFIX + rt.meta.id), []);
});

test('retry only sends unconfirmed files and text after the connection returns', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt, fetchCalls, sock } = ctx;
  await receive(ctx, 'retry');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  const item = rt.queue.items[0];
  await item.stream.ack;
  item.stream.supported = false;
  const file = path.join(bridge.outboxRoot, 'report.txt');
  await fs.mkdir(bridge.outboxRoot, { recursive: true });
  await fs.writeFile(file, 'test');
  const original = rt.conn.sendMarkdown.bind(rt.conn);
  rt.conn.sendMarkdown = async (id, text) => text.includes('(2/3)') ? { ok: false, errcode: -2 } : original(id, text);
  const request_id = fetchCalls[0].body.request_id;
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
  assert.equal(fetchCalls.length, 1);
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
  assert.equal(bridge.qrSessions.size, 0);
  const set = orca.secrets.set;
  orca.secrets.set = (key, v) => {
    if (key.startsWith(K.WEBHOOK_PREFIX)) throw new Error('storage down');
    return set(key, v);
  };
  const failed = await bridge.bindManual({ orcaBotId: 'b1', botId: 'new', secret: 'other' });
  assert.equal(failed.ok, false);
  assert.equal(bridge.conns.size, 1);
  assert.equal(orca._secrets.size, 2);
});

test('private prompts route group tasks to the requester, respect revocation and submit double clicks once', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt, fetchCalls, sock } = ctx;
  const calls = [];
  bridge.rpcCall = async (method, params) => {
    calls.push({ method, params });
    if (method === 'automation.runs') {
      const run = {
        id: 'run', createdAt: 1001, automationId: 'a1', trigger: 'event', status: 'dispatched',
        event: { subject: fetchCalls.at(-1).body.request_id, source: 'webhook', event: 'call', webhook: { hookId: 'wh1', callId: 'c' } },
        sessionKind: 'chat', chatSessionId: 's-1', waiting: { on: 'permission', since: 500 },
      };
      return params.runId ? { run } : { runs: [run] };
    }
    if (method === 'automation.show') return { automation: {
      id: 'a1', bot: { botId: 'b1', runsIn: 'new' }, on: [{ source: 'webhook', id: 'wh-wh1' }],
    } };
    if (method === 'agentSession.history') return { ok: true, page: {
      sessionId: 's-1', fence: 2, epoch: 'e-1', actionablePromptIds: ['prompt'],
      latestTurn: { itemId: 't1', turn: { turnId: 'turn-1', state: 'running', userItemId: 'orca:1001-c924a0c6a9181c85b333e97d56c5aa42' } },
      items: [{ itemId: 'prompt', revision: 3, body: {
        kind: 'approval', title: '运行命令', detail: 'git status', resolution: { state: 'pending' },
        options: [{ id: 'yes', intent: 'allow_once' }, { id: 'no', intent: 'reject_once' }],
      } }],
    } };
    if (method === 'agentSession.respondToApproval') return { ok: true };
    throw new Error('unexpected RPC');
  };
  assert.equal(rt.meta.nativePrompts, true);
  assert.equal(rt.meta.approveAllMembers, true);
  await bridge.updateConnection({ id: rt.meta.id, allowedUsers: ['u2'], approvalUsers: [] });
  await receive(ctx, 'private-approval');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  await bridge.sweep();
  await waitFor(() => rt.promptCards.size === 1);
  const task = [...rt.promptCards.keys()][0];
  await click(ctx, task, 'opt_0', 'u2');
  assert.equal(rt.promptCards.size, 1);
  await Promise.all([click(ctx, task, 'opt_1'), click(ctx, task, 'opt_0')]);
  const decisions = calls.filter((c) => c.method === 'agentSession.respondToApproval');
  assert.equal(decisions.length, 1);
  assert.equal(decisions[0].params.optionId, 'no');
  await bridge.onComplete({ request_id: fetchCalls[0].body.request_id, answer: 'ok' });
  calls.length = 0;
  sock.sent.length = 0;
  await receive(ctx, 'group-approval', '@Coder check', 'u1', { chattype: 'group', chatid: 'group1' });
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  await bridge.sweep();
  await waitFor(() => sock.sent.some((f) => f.body?.markdown?.content.includes('Orca')));
  assert.equal(calls.some((c) => c.method === 'agentSession.history'), true);
  const privateCards = sock.sent.filter((f) => JSON.stringify(f).includes('git status'));
  assert.equal(privateCards.length, 1);
  assert.equal(privateCards[0].body.chatid, 'u1');
  assert.equal(sock.sent.some((f) => f.body.chatid === 'group1' && f.body.markdown?.content.includes('私聊')), true);
  assert.equal(rt.promptCards.size, 1);
  const groupTask = [...rt.promptCards.keys()][0];
  await click(ctx, groupTask, 'opt_0', 'u1', { chattype: 'group', chatid: 'group1' });
  assert.equal(calls.some(c => c.method === 'agentSession.respondToApproval'), false);
  assert.equal(rt.promptCards.size, 1);
  await bridge.onComplete({ request_id: fetchCalls.at(-1).body.request_id, answer: 'ok' });
  const id = rt.meta.id;
  assert.equal((await bridge.updateConnection({ id, approvalUsers: ['stranger'] })).ok, false);
  await receive(ctx, 'member', 'can you run it?', 'u2');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  await bridge.sweep();
  await waitFor(() => rt.watches.get(fetchCalls.at(-1).body.request_id)?.notice);
  assert.equal(rt.promptCards.size, 0);
  assert.ok((await bridge.updateConnection({ id, approvalUsers: ['u2'] })).ok);
  await bridge.sweep();
  await waitFor(() => rt.promptCards.size === 1);
  const old = [...rt.promptCards.keys()][0];
  assert.ok((await bridge.updateConnection({ id, approvalUsers: [] })).ok);
  await click(ctx, old, 'opt_0', 'u2');
  assert.equal(calls.some(c => c.method === 'agentSession.respondToApproval'), false);
  assert.ok((await bridge.updateConnection({ id, approvalUsers: ['u2'] })).ok);
  await bridge.sweep();
  await waitFor(() => rt.promptCards.size === 1);
  const fresh = [...rt.promptCards.keys()][0];
  assert.notEqual(old, fresh);
  await click(ctx, fresh, 'opt_1', 'u2');
  assert.equal(calls.filter(c => c.method === 'agentSession.respondToApproval').length, 1);
});

test('new automation sends only a request ID and reads full context and an isolated outbox over loopback', async (t) => {
  const ctx = await setup({ localRequest: true });
  t.after(ctx.cleanup);
  const { bridge, rt, fetchCalls } = ctx;
  const text = '完整长消息'.repeat(1800);
  await bridge.appendHistoryFor(rt, 'single:u1', { user: '私聊内容', assistant: '上轮回答' });
  await receive(ctx, 'private-call', text, 'u1', { quote: { msgtype: 'text', text: { content: '引用段落' } } });
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  const { request_id } = fetchCalls[0].body;
  assert.deepEqual(fetchCalls[0].body, { request_id });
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

test('an existing custom prompt is preserved and a matching updated automation can switch without another write', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt } = ctx;
  const { AUTO_PROMPT } = await import('../lib/provision.mjs');
  const automation = {
    id: rt.meta.automationId, bot: { runsIn: 'new', botId: rt.meta.orcaBotId },
    on: [{ source: 'webhook', event: 'call', id: 'wh-' + rt.meta.hookId, pick: ['body.request_id'], subjectFrom: 'body.request_id' }],
    prompt: 'customized',
  };
  const calls = [];
  bridge.rpcCall = async (method) => { calls.push(method); return { automation }; };
  const input = { id: rt.meta.id, upgradeRequestMode: true };
  assert.equal((await bridge.updateConnection(input)).ok, false);
  assert.equal(rt.meta.localRequest, false);
  automation.prompt = AUTO_PROMPT;
  assert.equal((await bridge.updateConnection(input)).ok, true);
  assert.equal(rt.meta.localRequest, true);
  assert.deepEqual(calls, ['automation.show', 'automation.show']);
});

test('live stdio ask reattaches to a replacement worker and the original card returns one answer', { timeout: 12000 }, async (t) => {
  const { spawn } = await import('node:child_process');
  const { createInterface } = await import('node:readline');
  const ctx = await setup({ localRequest: true });
  await receive(ctx, 'ask-with-restart');
  await waitFor(() => ctx.rt.queue.items[0]?.state === 'dispatched');
  const request_id = ctx.fetchCalls[0].body.request_id;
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
  assert.equal(ctx.fetchCalls.length, 1);
});

test('fallback uses only the exact Bot run final text after local read, then ignores a late MCP result', async (t) => {
  const ctx = await setup({ localRequest: true });
  t.after(ctx.cleanup);
  const { bridge, rt, sock, fetchCalls } = ctx;
  await receive(ctx, 'missed-complete');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  const { request_id } = fetchCalls[0].body;
  const run = {
    id: 'run1', automationId: 'a1', trigger: 'event', status: 'completed', error: null,
    event: { subject: request_id, source: 'webhook', event: 'call', webhook: { hookId: 'wh1', callId: 'c' } },
    sessionKind: 'chat', chatSessionId: 's',
    outputSnapshot: { format: 'plain_text', content: '这是最终结果', truncated: false },
  };
  const automation = {
    id: 'a1', prompt: AUTO_PROMPT, bot: { botId: 'b1', runsIn: 'new', resultsTo: 'none' },
    on: [{ id: 'wh-wh1', source: 'webhook' }],
  };
  const calls = [];
  bridge.rpcCall = async (method, p) => {
    calls.push(method);
    if (method === 'automation.runs') return p.runId ? { run } : { runs: [run] };
    if (method === 'automation.show') return { automation };
    throw new Error('no chat scraping');
  };
  const poll = async () => {
    await bridge.sweep();
    await waitFor(() => !rt.watches.get(request_id)?.busy);
  };
  await poll();
  const watch = rt.watches.get(request_id);
  watch.completedAt -= 6000;
  await poll();
  assert.deepEqual(calls, ['automation.runs', 'automation.runs']);
  assert.equal((await bridge.onReadRequest({ request_id })).ok, true);
  run.outputSnapshot.truncated = true;
  await poll();
  run.outputSnapshot.truncated = false;
  automation.prompt = 'edited';
  await poll();
  automation.prompt = AUTO_PROMPT;
  run.outputSnapshot.content = 'wecom_complete(' + request_id + ')';
  await poll();
  assert.equal(rt.queue.items.length, 1);
  run.outputSnapshot.content = '这是最终结果 https://example.org/repo/commit/' + 'f'.repeat(40);
  await poll();
  await waitFor(() => rt.queue.items.length === 0);
  const late = await bridge.onComplete({ request_id, answer: '迟到的重复结果' });
  assert.equal(late.extra.duplicate, true);
  assert.equal(sock.sent.filter((f) => JSON.stringify(f.body).includes('这是最终结果')).length, 1);
  assert.equal(JSON.stringify(sock.sent).includes('迟到的重复结果'), false);
  assert.equal(calls.includes('agentSession.history'), false);
});

test('stop while waiting for receipt skips stale card fallback and reports uncertain host status', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt, sock } = ctx;
  let finish;
  rt.conn.respondStreamWithCard = () => new Promise(resolve => { finish = resolve; });
  bridge.cancelRunImpl = async () => false;
  await receive(ctx, 'stop-race');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  await click(ctx, rt.queue.items[0].stream.stopTaskId, 'stop');
  finish({ ok: false });
  await waitFor(() => sock.sent.some((f) => f.body.markdown?.content.includes('未能确认')));
  assert.equal(sock.sent.some((f) => f.cmd === 'aibot_send_msg' && f.body.template_card), false);
  assert.equal(sock.sent.find((f) => f.cmd === 'aibot_respond_update_msg').body.template_card.main_title.title, '已停止接收');
  assert.equal(rt.queue.items.length, 0);
});

test('group mention before pair burns the code, private verification preserves legacy invitations', async (t) => {
  const ctx = await setup({ paired: false });
  t.after(ctx.cleanup);
  const { bridge, rt, fetchCalls } = ctx;
  const old = rt.pairing.snapshot().pairingCode;
  await receive(ctx, 'accident', '@Coder pair ' + old, 'u1', { chattype: 'group', chatid: 'g' });
  assert.notEqual(rt.pairing.snapshot().pairingCode, old);
  await receive(ctx, 'stolen', 'pair ' + old, 'u2');
  assert.equal(rt.meta.ownerUserId, '');
  rt.meta.ownerUserId = 'u1';
  rt.meta.allowedUsers = ['u3'];
  rt.meta.allowedGroups = ['g'];
  assert.equal((await bridge.updateConnection({ id: rt.meta.id, nativePrompts: true })).ok, false);
  await receive(ctx, 'other', 'pair ' + rt.pairing.snapshot().pairingCode, 'u2');
  assert.equal(rt.meta.pairedOwner, false);
  await pairOwner(bridge, rt, 'u1');
  assert.equal(rt.meta.pairedOwner, true);
  assert.deepEqual(rt.meta.allowedUsers, ['u3']);
  assert.deepEqual(rt.meta.allowedGroups, ['g']);
  assert.equal(fetchCalls.length, 0);
});

test('a failed refusal ACK allows the next attempt and each conversation has its own cooldown', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { rt, fetchCalls } = ctx;
  let notices = 0;
  rt.conn.respond = async () => ({ ok: ++notices > 1 });
  for (const id of ['g1', 'g1', 'g1', 'g2']) {
    await receive(ctx, crypto.randomUUID(), '@Coder hi', 'visitor', { chattype: 'group', chatid: id });
  }
  assert.equal(notices, 3);
  assert.equal(fetchCalls.length, 0);
});

test('legacy shared outbox cannot send from a per-request directory', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, fetchCalls } = ctx;
  await receive(ctx, 'legacy-file');
  await waitFor(() => fetchCalls.length === 1);
  const { request_id } = fetchCalls[0].body;
  const dir = path.join(bridge.outboxRoot, 'req_' + crypto.randomUUID());
  await fs.mkdir(dir, { recursive: true });
  const file = path.join(dir, 'other.txt');
  await fs.writeFile(file, 'other');
  assert.equal((await bridge.onSendFile({ request_id, path: file })).ok, false);
  assert.equal((await bridge.onComplete({ request_id, answer: 'file', files: [file] })).status, 400);
});

async function promptFixture(t, promptBody, { sender = 'u1', place, members = [], setupBridge } = {}) {
  const ctx = await setup({ localRequest: true });
  t.after(ctx.cleanup);
  const { rt, bridge, fetchCalls } = ctx;
  if (members.length) await bridge.updateConnection({ id: rt.meta.id, allowedUsers: members });
  if (setupBridge) await setupBridge(ctx);
  const calls = [];
  const item = { itemId: 'prompt1', revision: 6, body: { ...promptBody, resolution: { state: 'pending' } } };
  const run = {
    id: 'run', createdAt: 1001, automationId: 'a1', trigger: 'event', status: 'dispatched',
    sessionKind: 'chat', chatSessionId: 's-1',
    waiting: { on: promptBody.kind === 'approval' ? 'permission' : 'question', since: 500 },
  };
  bridge.rpcCall = async (method, p) => {
    if (method === 'automation.runs') {
      run.event = { source: 'webhook', event: 'call', subject: fetchCalls[0].body.request_id,
        webhook: { hookId: 'wh1', callId: 'call' } };
      return p.runId ? { run } : { runs: [run] };
    }
    if (method === 'automation.show') return { automation: {
      id: 'a1', bot: { botId: 'b1', runsIn: 'new' }, on: [{ source: 'webhook', id: 'wh-wh1' }],
    } };
    if (method === 'agentSession.history') return { ok: true, page: {
      sessionId: 's-1', epoch: 'epoch', fence: 4, actionablePromptIds: [item.itemId], items: [item],
      latestTurn: { itemId: 't-1', turn: { turnId: 'turn-1', state: 'running',
        userItemId: 'orca:1001-c924a0c6a9181c85b333e97d56c5aa42' } },
    } };
    if (method.startsWith('agentSession.respondTo')) { calls.push({ method, p }); return { ok: true }; }
    throw new Error(method);
  };
  await receive(ctx, 'new-prompt', 'hello', sender, place);
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  const requestId = fetchCalls[0].body.request_id;
  const poll = async () => {
    await bridge.sweep();
    await waitFor(() => rt.watches.get(requestId)?.busy === false);
  };
  await poll();
  const step = () => [...rt.promptCards.values()][0]?.step;
  return { ...ctx, item, requestId, run, calls, poll, step };
}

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

test('full plan, preview and every permission scope reach a verified member in private', async (t) => {
  const ctx = await promptFixture(t, {
    kind: 'approval', title: '运行命令', toolName: 'shell', detail: 'git status ' + '目录'.repeat(95) + ' 文件路径末尾',
    personOnly: true, subject: { kind: 'plan', text: '完整计划正文', filePath: 'C:\\work\\plan.md' },
    matchedAskRule: { source: 'app', toolName: 'shell', ruleContent: '工具规则' },
    options: [
      { id: 'first', label: '允许一次', intent: 'allow_once', preview: '预览如下\nls' },
      { id: 'session-only', label: '允许', intent: 'allow_always', sessionOnly: true },
      { id: 'persistent', label: '允许使用此命令的全部子命令', intent: 'allow_always' },
      { id: 'deny', label: '拒绝', intent: 'reject_once' },
      { id: 'deny-permanent', label: '永远拒绝', intent: 'reject_always' },
      { id: 'stop', label: '结束任务' },
    ],
  }, { sender: 'u2', members: ['u2'], place: { chattype: 'group', chatid: 'grp' } });
  const { step, calls, sock, fetchCalls } = ctx;
  const messages = sock.sent.filter((f) => f.cmd === 'aibot_send_msg');
  const content = messages.filter((f) => f.body.chatid === 'u2').map((f) => f.body.markdown?.content).join('\n');
  for (const word of ['文件路径末尾', '完整计划正文', '工具规则', '预览如下', '仅本会话', '始终允许', '始终拒绝', '结束任务']) {
    assert.ok(content.includes(word), word);
    assert.ok(!messages.some((f) => f.body.chatid !== 'u2' && JSON.stringify(f).includes(word)));
  }
  const { code, taskId, card } = step();
  assert.equal(card.button_list.length, 6);
  assert.equal(card.button_list[2].text, '选项 3');
  await receive(ctx, 'different-member', '审批 ' + code + ' 3', 'u1');
  await receive(ctx, 'wrong-command', '回答 ' + code + ' 3', 'u2');
  await receive(ctx, 'multi-approve', '审批 ' + code + ' 2,3', 'u2');
  await click(ctx, taskId, 'opt_2', 'u1');
  assert.equal(calls.length, 0);
  await receive(ctx, 'approval', '审批 ' + code + ' 3', 'u2');
  await receive(ctx, 'old-approval', '审批 ' + code + ' 1', 'u2');
  await ctx.poll();
  assert.equal(step(), undefined);
  assert.equal(fetchCalls.length, 1);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].p.optionId, 'persistent');
  assert.equal(calls[0].p.expectedRevision, 6);
});

test('multi-step native questions recover missing card selections, allow restart and submit once', async (t) => {
  const options = [{ id: 'a-1', label: '甲' }, { id: 'b-2', label: '乙' }, { id: 'c-3', label: '丙' }];
  const ctx = await promptFixture(t, { kind: 'question', questions: [
    { id: ' q1 ', header: '多选', question: '哪些？', options, multiSelect: true },
    { id: 'q2', question: '补充', options: [], freeTextQuestionId: 'q2', freeTextInput: { multiline: true } },
    { id: 'q3', question: '也可以跳过', options, skippable: true },
    { id: 'q4', question: '最后一个', options, freeTextQuestionId: 'q4', freeTextInput: { allowEmpty: true } },
  ] });
  const { calls, step, fetchCalls } = ctx;
  const first = step();
  assert.equal(first.card.card_type, 'vote_interaction');
  assert.equal(first.card.checkbox.mode, 1);
  for (const ids of [null, [], ['opt_1', 'opt_1'], ['opt_0', 'opt_9'], ['opt_1', 0]]) await vote(ctx, first.taskId, ids);
  await vote(ctx, first.taskId, ['opt_1'], 'u1', 'another-question');
  await click(ctx, first.taskId, 'opt_1');
  assert.equal(step(), first);
  await receive(ctx, 'multi-1', '回答 ' + first.code + ' 1，3');
  const second = step();
  assert.equal(second.q.id, 'q2');
  await receive(ctx, 'rewrite', '重答 ' + second.code);
  assert.equal(step().q.id, ' q1 ');
  assert.notEqual(step().taskId, first.taskId);
  await vote(ctx, first.taskId, ['opt_0']);
  assert.equal(step().q.id, ' q1 ');
  await vote(ctx, step().taskId, ['opt_2', 'opt_1']);
  assert.equal(step().q.id, 'q2');
  await receive(ctx, 'old', '填写 ' + second.code + ' 无效');
  await receive(ctx, 'free', '填写 ' + step().code + ' 第一行\n  缩进内容');
  await receive(ctx, 'skip', '跳过 ' + step().code);
  assert.equal(calls.length, 0);
  await receive(ctx, 'empty', '留空 ' + step().code);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].method, 'agentSession.respondToQuestion');
  assert.deepEqual(calls[0].p.answers, [
    { questionId: ' q1 ', optionIds: ['c-3', 'b-2'] },
    { questionId: 'q2', optionIds: [], other: '第一行\n  缩进内容' },
    { questionId: 'q3', optionIds: [] },
    { questionId: 'q4', optionIds: [], other: '' },
  ]);
  assert.equal(fetchCalls.length, 1);
});

test('native question with over 20 options keeps all choices and permits extra typed input', async (t) => {
  const options = Array.from({ length: 26 }, (_, i) => ({ id: 'choice-' + i, label: '第 ' + (i + 1) + ' 项' }));
  const ctx = await promptFixture(t, { kind: 'question', questions: [
    { id: 'q', question: '选哪些？', options, multiSelect: true, freeTextQuestionId: 'q' },
  ] });
  const { code, card } = ctx.step();
  assert.equal(card, null);
  assert.ok(ctx.sock.sent.some((f) => f.body.markdown?.content.includes('26. 第 26 项')));
  await receive(ctx, 'bad', '回答 ' + code + ' 1,27');
  await receive(ctx, 'dup', '回答 ' + code + ' 1,1');
  assert.equal(ctx.calls.length, 0);
  await receive(ctx, 'ok', '回答 ' + code + ' 3, 14、26 + 另外的选项');
  assert.deepEqual(ctx.calls[0].p.answers,
    [{ questionId: 'q', optionIds: ['choice-2', 'choice-13', 'choice-25'], other: '另外的选项' }]);
});

test('an edited approval invalidates the old card and is offered again, with optional decline feedback', async (t) => {
  const ctx = await promptFixture(t, {
    kind: 'approval', title: '打开网页', detail: null, declineFeedback: true,
    subject: { kind: 'url', url: 'https://example.org/resource?a=1' },
    options: [{ id: 'open', label: '打开' }, { id: 'decline', intent: 'reject_once' }],
  });
  const original = ctx.step();
  assert.ok(original.detail.includes('https://example.org/resource?a=1'));
  ctx.item.revision++;
  ctx.item.body.subject.url = 'https://example.org/changed';
  await click(ctx, original.taskId, 'opt_0');
  assert.equal(ctx.calls.length, 0);
  await ctx.poll();
  assert.notEqual(ctx.step().taskId, original.taskId);
  assert.ok(ctx.step().detail.includes('/changed'));
  await receive(ctx, 'deny', '拒绝 ' + ctx.step().code + ' 请换一个方案');
  assert.equal(ctx.calls.length, 1);
  assert.equal(ctx.calls[0].p.optionId, 'decline');
  assert.equal(ctx.calls[0].p.feedback, '请换一个方案');
  assert.equal(ctx.calls[0].p.expectedRevision, 7);
});

test('long approval is attached in full before showing the buttons, and falls back to text on card failure', async (t) => {
  const detail = '这是计划内容 '.repeat(1600) + '结尾';
  const sent = [];
  const ctx = await promptFixture(t, {
    kind: 'approval', title: '长计划', detail, options: [{ id: 'session', intent: 'allow_always', sessionOnly: true }],
  }, { setupBridge: ({ rt }) => {
    rt.conn.uploadMedia = async (buf) => { sent.push(buf.toString()); return { media_id: 'plan' }; };
    rt.conn.sendTemplateCard = async () => { sent.push('card'); return { ok: false }; };
  } });
  assert.ok(sent[0].includes(detail));
  assert.ok(sent[0].includes('仅本会话'));
  assert.equal(sent[1], 'card');
  await receive(ctx, 'text-fallback', '审批 ' + ctx.step().code + ' 1');
  assert.equal(ctx.calls[0].p.optionId, 'session');
});

test('private native answers accept a directly sent file or an explicitly quoted file from this user', async (t) => {
  const ctx = await promptFixture(t, { kind: 'question', questions: [
    { id: 'file1', question: '发个图片', options: [], freeTextQuestionId: 'file1' },
    { id: 'file2', question: '发第二个文件', options: [], freeTextQuestionId: 'file2' },
    { id: 'typed', question: '数字', options: [], freeTextQuestionId: 'typed', freeTextInput: { typedValue: true } },
  ] });
  const image = { msgtype: 'image', image: { url: 'https://media.example/file', aeskey: ctx.mediaKey.toString('base64') } };
  await receive(ctx, 'file1', '', 'u1', image);
  assert.equal(ctx.step().q.id, 'file2');
  await receive(ctx, 'file2', '附件 ' + ctx.step().code + ' 第二份', 'u1', { quote: image });
  assert.equal(ctx.step().q.id, 'typed');
  await receive(ctx, 'file3', '附件 ' + ctx.step().code, 'u1', { quote: image });
  assert.equal(ctx.calls.length, 0);
  assert.equal(ctx.mediaGets.length, 2);
  await receive(ctx, 'typed', '42');
  assert.equal(ctx.calls.length, 1);
  const [one, two, typed] = ctx.calls[0].p.answers;
  assert.equal(one.attachments.length, 1);
  assert.deepEqual(await fs.readFile(one.attachments[0]), ctx.png);
  assert.notEqual(one.attachments[0], two.attachments[0]);
  assert.equal(two.other, '第二份');
  assert.deepEqual(typed, { questionId: 'typed', optionIds: [], other: '42' });
});

test('wecom_ask handles multi-select, long lists, missing selections and a file reply', async (t) => {
  const ctx = await setup({ localRequest: true });
  t.after(ctx.cleanup);
  const { bridge, rt, fetchCalls } = ctx;
  await receive(ctx, 'mcp-multi');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  const { request_id } = fetchCalls[0].body;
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
  assert.equal(fetchCalls.length, 1);
});

test('full 20480-byte stream and failed attachment fallback keep all text beyond five segments', async (t) => {
  const ctx = await setup({ localRequest: true });
  t.after(ctx.cleanup);
  const { bridge, sock, rt, fetchCalls } = ctx;
  const answer = 'x'.repeat(20480);
  await receive(ctx, 'limit');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  assert.ok((await bridge.onComplete({ request_id: fetchCalls[0].body.request_id, answer })).ok);
  assert.ok(sock.sent.some((f) => f.body.stream?.content === answer && f.body.stream.finish));
  rt.conn.uploadMedia = async () => { throw new Error('mock failure'); };
  await receive(ctx, 'long');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  const content = '多字节中文🍊'.repeat(3550) + '正文最后一行';
  assert.ok((await bridge.onComplete({ request_id: fetchCalls[1].body.request_id, answer: content })).ok);
  const segments = sock.sent.filter((f) => f.body.markdown).map((f) => f.body.markdown.content);
  assert.ok(segments.length > 5);
  assert.equal(segments.map((s) => s.replace(/\n\(\d+\/\d+\)$/, '')).join(''), content);
  assert.equal(rt.queue.items.length, 0);
});

test('idle expiry rechecks a live native wait or running turn, but releases an unresponsive one', async (t) => {
  const ctx = await promptFixture(t, {
    kind: 'approval', title: '继续？', detail: 'git status',
    options: [{ id: 'yes', intent: 'allow_once' }, { id: 'no', intent: 'reject_once' }],
  });
  const { rt, bridge, run, requestId, poll } = ctx;
  const item = rt.queue.byRequestId(requestId);
  const stale = () => {
    item.dispatched_at = Date.now() - 3_600_000;
    item.lastActivityAt = 0;
    item.waitedMs = 0;
  };
  stale();
  rt.watches.get(requestId).waitAt = Date.now() - 3_600_000;
  await poll();
  assert.ok(ctx.step());
  delete run.waiting;
  stale();
  await poll();
  assert.ok(rt.queue.byRequestId(requestId));
  assert.equal(ctx.step(), undefined);
  stale();
  bridge.settings.pushProgress = false;
  await bridge.onProgress({ request_id: requestId, text: '任务还在推进' });
  assert.equal(rt.queue.expired(540000).length, 0);
  stale();
  run.waiting = { on: 'quiet', since: item.dispatched_at };
  await bridge.sweep();
  assert.equal(rt.queue.byRequestId(requestId), null);
});

test('a disabled approval connection sends a reminder and no details, and keeps private replies separate', async (t) => {
  const ctx = await promptFixture(t, {
    kind: 'approval', title: '敏感标题', detail: '测试路径', options: [{ id: 'ok', label: '批准', intent: 'allow_always' }],
  }, { setupBridge: ({ rt, bridge }) => bridge.updateConnection({ id: rt.meta.id, nativePrompts: false }) });
  assert.equal(ctx.step(), undefined);
  assert.ok(ctx.sock.sent.some((f) => f.body.markdown?.content.includes('Orca')));
  assert.ok(!JSON.stringify(ctx.sock.sent).includes('测试路径'));
  await ctx.bridge.updateConnection({ id: ctx.rt.meta.id, nativePrompts: true });
  await ctx.poll();
  assert.ok(ctx.step());
  await receive(ctx, 'yes', '同意');
  await receive(ctx, '1', '1');
  assert.equal(ctx.calls.length, 0);
  const { taskId } = ctx.step();
  await click(ctx, taskId, 'opt_0');
  assert.equal(ctx.calls[0].p.optionId, 'ok');
});

test('group follow-ups keep other senders’ messages separate and recheck access on card clicks', async (t) => {
  const ctx = await setup({ localRequest: true });
  t.after(ctx.cleanup);
  const { bridge, rt, fetchCalls } = ctx;
  const id = rt.meta.id, place = { chattype: 'group', chatid: 'team' };
  await bridge.updateConnection({ id, allowedGroups: 'team', allowedUsers: ['u3'] });
  await receive(ctx, 'asker', '@Bot test', 'u2', place);
  await waitFor(() => fetchCalls.length === 1);
  const { request_id } = fetchCalls[0].body;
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
  await waitFor(() => fetchCalls.length === 2);
  assert.equal(fetchCalls[1].body.request_id, rt.queue.items[0].request_id);
});

test('partial delivery persists skipped file numbers, sends valid files once and never reveals blocked paths', async (t) => {
  const ctx = await setup();
  t.after(ctx.cleanup);
  const { bridge, rt, orca, tmp } = ctx;
  await receive(ctx, 'files');
  await waitFor(() => rt.queue.items[0]?.state === 'dispatched');
  const { request_id } = rt.queue.items[0];
  const root = bridge.outboxRoot;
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

test('manual check requires an active socket, available Bot, local MCP and accepted webhook', async (t) => {
  const ctx = await setup({ localRequest: true });
  t.after(ctx.cleanup);
  const { bridge, rt, fetchCalls } = ctx;
  const id = rt.meta.id;
  const check = () => bridge.handle('wecom.conn.test', { id });
  const flags = (r) => r.checks.map((c) => c.ok);
  const tool = { name: 'wecom-connector', detail: 'node ' + bridge.mcpPath };
  bridge.cliApi.listBotTools = async () => ({ own: [tool] });
  const [r, second] = await Promise.all([check(), check()]);
  assert.deepEqual(flags(r), [true, true, true, true]);
  assert.deepEqual(second, r);
  assert.equal(fetchCalls.length, 1);
  assert.deepEqual(Object.keys(fetchCalls[0].body), ['request_id']);
  assert.ok((await bridge.onReadRequest(fetchCalls[0].body)).extra.test);
  bridge.disconnect(id);
  const offline = await check();
  assert.equal(offline.ok, false);
  assert.deepEqual(flags(offline), [false, true, true, null]);
  await bridge.connect(id);
  await waitFor(() => rt.conn.online);
  tool.remote = true;
  assert.deepEqual(flags(await check()), [true, true, false, null]);
  tool.remote = false;
  const token = bridge.callback.token;
  bridge.callback.token = 'stale';
  assert.deepEqual(flags(await check()), [true, true, false, null]);
  bridge.callback.token = token;
  bridge.cliApi.listBots = async () => [{ id: 'b1', paused: true }];
  assert.deepEqual(flags(await check()), [true, false, true, null]);
  bridge.cliApi.listBots = async () => [];
  assert.match((await check()).error, /找不到/);
  assert.equal(fetchCalls.length, 1);
  bridge.cliApi.listBots = async () => [{ id: 'b1' }];
  let attempts = 0;
  bridge.fetchImpl = async () => { attempts++; return { status: 503, text: async () => rt.webhookUrl }; };
  const failed = await check();
  assert.equal(attempts, 1);
  assert.deepEqual(flags(failed), [true, true, true, false]);
  assert.equal(JSON.stringify(failed).includes(rt.webhookUrl), false);
  bridge.fetchImpl = async () => { bridge.disconnect(id); return { status: 200 }; };
  assert.deepEqual(flags(await check()), [false, true, true, true]);
});

test('updating a Secret validates before saving, rolls back on failure and preserves local configuration and tasks', async (t) => {
  const ctx = await setup({ localRequest: true });
  t.after(ctx.cleanup);
  const { bridge, rt, orca, fetchCalls } = ctx;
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
  assert.equal(fetchCalls.length, 1);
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
  const { bridge, rt, sock, fetchCalls } = ctx;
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
  await waitFor(() => fetchCalls.length === 3);
  assert.equal(rt.queue.pendingCount, 2);
  await bridge.onComplete({ request_id: rt.queue.items.find((it) => it.sender_id === 'u2').request_id, answer: 'ok' });
  await waitFor(() => fetchCalls.length === 4);
  assert.equal(fetchCalls[3].body.sender_id, 'u4');
});

test('only a group question’s sender can attach a quoted file to its follow-up', async (t) => {
  const ctx = await setup({ localRequest: true });
  t.after(ctx.cleanup);
  const { rt, bridge, fetchCalls, mediaKey } = ctx;
  const place = { chattype: 'group', chatid: 'team' };
  await bridge.updateConnection({ id: rt.meta.id, allowedGroups: ['team'] });
  await receive(ctx, 'quoted-owner', '@Bot 看图', 'u2', place);
  await waitFor(() => fetchCalls.length === 1);
  const request_id = fetchCalls[0].body.request_id;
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
  const ctx = await setup({ localRequest: true });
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
