import test from 'node:test';
import assert from 'node:assert/strict';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import crypto from 'node:crypto';
import { Bridge, K } from '../main.mjs';
import { makeFakeOrca, FakeSocket, waitFor } from './helpers.mjs';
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

async function setup({ paused = false } = {}) {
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
    cliPath: 'orca',
    fetchImpl,
    cancelRunImpl: async (rt, requestId) => { cancelRunCalls.push({ rt, requestId }); },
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
      return { automationId: 'a1', hookId: 'wh1', webhookUrl: 'https://hooks.example/secret', toolName: 'wecom-connector', steps };
    },
  });
  await bridge.start();
  const manual = await bridge.handle('wecom.bind.manual', { orcaBotId: 'b1', botId: 'wb-feat', secret: 'sec-feat' });
  if (!manual.ok) throw new Error(manual.error);
  const rt = bridge.conns.get(manual.id);
  await waitFor(() => rt.conn?.online);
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
    // 第一条消息绑定 owner u1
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
    assert.equal(stopTask, `stop_${req2}`);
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

    // 群聊未授权成员上下文
    await bridge.onCallback(rt, 'message', {
      msgid: 'g-ctx', chattype: 'group', chatid: 'g1', aibotid: rt.meta.botId,
      from: { userid: 'u2', name: 'Bob' }, msgtype: 'text', text: { content: '背景信息' },
    }, { req_id: 'cb-g1' });
    await bridge.onCallback(rt, 'message', {
      msgid: 'g-ok', chattype: 'group', chatid: 'g1', aibotid: rt.meta.botId,
      from: { userid: 'u1', name: 'Alice' }, msgtype: 'text', text: { content: '@Coder 帮我看看' },
    }, { req_id: 'cb-g2' });
    await waitFor(() => fetchCalls.length === 3);
    const groupBody = fetchCalls[2].body;
    assert.equal(groupBody.context.length, 1);
    assert.equal(groupBody.context[0].sender_id, 'u2');
    assert.equal(groupBody.context[0].text, '背景信息');
    await bridge.onComplete({ request_id: groupBody.request_id, answer: 'ok group' });

    // 配对码重新绑定 owner 为 u2
    const code = rt.meta.pairingCode;
    await bridge.onCallback(rt, 'message', {
      msgid: 'pair-1', chattype: 'single', from: { userid: 'u2', name: 'Bob' }, msgtype: 'text', text: { content: `pair ${code}` },
    }, { req_id: 'cb-pair' });
    assert.equal(rt.meta.ownerUserId, 'u2');
    assert.notEqual(rt.meta.pairingCode, code);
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
      assert.deepEqual(removed, ['a1']);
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
