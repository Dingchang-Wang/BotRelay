import test from 'node:test';
import assert from 'node:assert/strict';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { Bridge } from '../main.mjs';
import { makeFakeOrca, FakeSocket, waitFor, pairOwner } from './helpers.mjs';
import { makeSteps } from '../lib/provision.mjs';

function qrPayload(botId = 'wb-123456', secret = 'wsecret-123456') {
  return { kind: 'success', status: 'success', botId, secret };
}

test('bridge: QR binding auto-provisions and connects end to end', async () => {
  const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'wecom-bridge-test-'));
  const prevHome = process.env.ORCA_WECOM_CONNECTOR_HOME;
  process.env.ORCA_WECOM_CONNECTOR_HOME = tmp;

  const orca = makeFakeOrca();
  const fetchCalls = [];
  let qrPollResult = { kind: 'init', status: 'init' };
  let provisionCalls = [];
  const removedAutomations = [];

  const cliApi = {
    listBots: async () => [{ id: 'b1', name: 'Coder', agent: 'claude' }],
    listBotTools: async () => ({ own: [], inherited: [] }),
    addBotTool: async () => ({}),
    removeBotTool: async () => ({}),
    listAutomations: async () => [],
    createWebhookAutomation: async () => ({ id: 'unused' }),
    removeAutomation: async (_cli, id) => { removedAutomations.push(id); },
    listWebhooks: async () => [],
  };

  const bridge = new Bridge({
    orca,
    SocketImpl: FakeSocket,
    cliPath: 'orca',
    cliApi,
    qr: {
      requestQrCode: async () => ({ ok: true, scode: 'sc1', authUrl: 'https://work.weixin.qq.com/ai/qc/auth?x=1' }),
      pollQrCode: async () => qrPollResult,
    },
    fetchImpl: async (url, init) => {
      fetchCalls.push({ url, body: JSON.parse(init.body) });
      return { ok: true, status: 200, text: async () => 'ok' };
    },
    provisionImpl: async (input) => {
      provisionCalls.push(input);
      const steps = makeSteps().map((s) => ({ ...s, state: 'done', detail: 'ok' }));
      input.onStep?.(steps);
      return { automationId: 'auto-' + provisionCalls.length, hookId: 'wh_' + provisionCalls.length, webhookUrl: 'https://hooks.example/secret-key-xyz', toolName: 'wecom-connector', steps };
    },
  });

  try {
    await bridge.start();

    // 1) 扫码
    const started = await bridge.handle('wecom.qr.start', { orcaBotId: 'b1' });
    assert.equal(started.ok, true);
    assert.equal(started.scode, 'sc1');
    assert.ok(started.svg.includes('<svg'));

    // 2) 轮询到成功 → 自动配置 → connected
    qrPollResult = qrPayload();
    await bridge.tickQr('sc1');
    const connected = await waitFor(async () => {
      const p = await bridge.handle('wecom.qr.poll', { scode: 'sc1' });
      return p.status === 'connected' ? p : null;
    });
    assert.equal(connected.connection.name, 'Coder');
    assert.equal(provisionCalls.length, 1);
    assert.equal(provisionCalls[0].bot.id, 'b1');
    assert.equal(provisionCalls[0].bot.agent, 'claude');
    assert.match(connected.connection.pairingCode, /^\d{6}$/);
    assert.equal(bridge.conns.size, 1);

    const rt = bridge.conns.get(connected.connection.id);
    assert.equal(rt.meta.orcaBotName, 'Coder');
    assert.equal(rt.meta.automationId, 'auto-1');
    assert.equal(rt.meta.hookId, 'wh_1');
    assert.equal(orca._secrets.get('wecom.botSecret.' + rt.meta.id), 'wsecret-123456');
    assert.equal(orca._secrets.get('wecom.webhookUrl.' + rt.meta.id), 'https://hooks.example/secret-key-xyz');
    await waitFor(() => rt.conn?.online);
    await pairOwner(bridge, rt);
    const sock = FakeSocket.instances.at(-1);

    // 3) 入站消息 → 派发 webhook，私聊配对后，流式回执
    await bridge.onCallback(rt, 'message', {
      msgid: 'm1', chattype: 'single', from: { userid: 'u1', name: 'Alice' }, msgtype: 'text', text: { content: 'hello' },
    }, { req_id: 'cb-1' });
    await waitFor(() => fetchCalls.length === 1);
    const req1 = fetchCalls[0].body;
    assert.equal(req1.text, 'hello');
    assert.equal(req1.connection_id, rt.meta.id);
    assert.equal(req1.bot_label, 'Coder');
    assert.deepEqual(req1.history, []);
    assert.equal(rt.meta.ownerUserId, 'u1');
    assert.equal(rt.meta.ownerName, 'Alice');
    assert.ok(sock.sent.some((f) => f.cmd === 'aibot_respond_msg' && f.headers.req_id === 'cb-1' && f.body.stream.finish === false));
    await waitFor(() => rt.queue.byRequestId(req1.request_id)?.state === 'dispatched');

    // 4) 进度：流式原地更新 + 节流
    const p1 = await bridge.onProgress({ request_id: req1.request_id, text: '分析日志', stage: '分析' });
    assert.equal(p1.ok, true);
    assert.equal(p1.extra.pushed, true);
    const progressFrame = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').at(-1);
    assert.equal(progressFrame.headers.req_id, 'cb-1');
    assert.ok(progressFrame.body.stream.content.includes('⏳'));
    assert.ok(progressFrame.body.stream.content.includes('分析日志'));
    assert.equal(progressFrame.body.stream.finish, false);
    const p2 = await bridge.onProgress({ request_id: req1.request_id, text: 'again' });
    assert.equal(p2.extra.throttled, true);

    // 5) 完成：流式 finish=true，写入历史
    const done = await bridge.onComplete({ request_id: req1.request_id, answer: '你好世界' });
    assert.equal(done.ok, true);
    const finalFrame = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').at(-1);
    assert.equal(finalFrame.headers.req_id, 'cb-1');
    assert.equal(finalFrame.body.stream.finish, true);
    assert.equal(finalFrame.body.stream.content, '你好世界');
    assert.equal(rt.queue.items.length, 0);
    const hist = await bridge.historyPayloadFor(rt, 'single:u1');
    assert.equal(hist.length, 2);
    assert.equal(hist[0].text, 'hello');
    assert.equal(hist[1].text, '你好世界');

    // 6) 第二条消息带历史；提问 → 等待回复 → 序号映射选项
    await bridge.onCallback(rt, 'message', {
      msgid: 'm2', chattype: 'single', from: { userid: 'u1', name: 'Alice' }, msgtype: 'text', text: { content: 'again' },
    }, { req_id: 'cb-2' });
    await waitFor(() => fetchCalls.length === 2);
    const req2 = fetchCalls[1].body;
    assert.equal(req2.history.length, 2);
    const askPromise = bridge.onAsk({ request_id: req2.request_id, question: '选哪个？', options: ['A', 'B'] });
    await waitFor(() => rt.pendingAsks.size === 1);
    const askMsg = sock.sent.filter((f) => f.cmd === 'aibot_send_msg').at(-1);
    assert.equal(askMsg.body.msgtype, 'template_card');
    assert.ok(askMsg.body.template_card.main_title.desc.includes('选哪个？'));
    assert.deepEqual(askMsg.body.template_card.button_list.map((b) => b.text), ['A', 'B']);
    await bridge.onCallback(rt, 'message', {
      msgid: 'm3', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: '2' },
    }, { req_id: 'cb-3' });
    const askResult = await askPromise;
    assert.equal(askResult.ok, true);
    assert.equal(askResult.extra.answer, 'B');
    assert.equal(askResult.extra.optionIndex, 1);
    assert.equal(rt.queue.items.length, 1); // 请求仍在等最终答复
    await bridge.onComplete({ request_id: req2.request_id, answer: '已按 B 处理' });

    // 7) 非授权用户被拒绝；加入白名单后可用；msgid 去重
    const before = fetchCalls.length;
    await bridge.onCallback(rt, 'message', {
      msgid: 'm4', chattype: 'single', from: { userid: 'u2', name: 'Bob' }, msgtype: 'text', text: { content: 'hi' },
    }, { req_id: 'cb-4' });
    assert.equal(fetchCalls.length, before);
    const denyFrame = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').at(-1);
    assert.ok(denyFrame.body.stream.content.includes('不在'));
    assert.ok(denyFrame.body.stream.finish === true);

    const upd = await bridge.handle('wecom.conn.update', { id: rt.meta.id, allowedUsers: 'u2' });
    assert.equal(upd.ok, true);
    await bridge.onCallback(rt, 'message', {
      msgid: 'm5', chattype: 'single', from: { userid: 'u2', name: 'Bob' }, msgtype: 'text', text: { content: 'hi from bob' },
    }, { req_id: 'cb-5' });
    await waitFor(() => fetchCalls.length === before + 1);
    const req5 = fetchCalls.at(-1).body;
    assert.equal(req5.sender_id, 'u2');
    await bridge.onComplete({ request_id: req5.request_id, answer: 'ok' });

    // 重复 msgid 忽略
    const n5 = fetchCalls.length;
    await bridge.onCallback(rt, 'message', {
      msgid: 'm5', chattype: 'single', from: { userid: 'u2', name: 'Bob' }, msgtype: 'text', text: { content: 'dup' },
    }, { req_id: 'cb-6' });
    assert.equal(fetchCalls.length, n5);

    // 非文本提示
    await bridge.onCallback(rt, 'message', {
      msgid: 'm6', chattype: 'single', from: { userid: 'u1' }, msgtype: 'location', text: {},
    }, { req_id: 'cb-7' });
    const textOnly = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').at(-1);
    assert.ok(textOnly.body.stream.content.includes('暂不支持'));

    // 群聊 aibotid 不一致忽略
    const nGroup = fetchCalls.length;
    await bridge.onCallback(rt, 'message', {
      msgid: 'm7', chattype: 'group', chatid: 'g1', aibotid: 'other-bot', from: { userid: 'u1' }, msgtype: 'text', text: { content: 'x' },
    }, { req_id: 'cb-8' });
    assert.equal(fetchCalls.length, nGroup);

    // 8) 脱敏诊断：不含 secret / webhook URL / 消息内容
    const diag = await bridge.handle('wecom.diagnostics');
    assert.ok(diag.json.includes('"plugin": "wecom-connector"'));
    assert.ok(!diag.json.includes('wsecret-123456'));
    assert.ok(!diag.json.includes('secret-key-xyz'));
    assert.ok(!diag.json.includes('hello'));
    assert.ok(!diag.json.includes('你好世界'));

    // 9) 手动绑定 + 删除连接清理自动化
    const manual = await bridge.handle('wecom.bind.manual', { orcaBotId: 'b1', botId: 'wb-other', secret: 's2', name: 'Manual' });
    assert.equal(manual.ok, true);
    assert.equal(bridge.conns.size, 2);
    const rm = await bridge.handle('wecom.conn.remove', { id: rt.meta.id });
    assert.equal(rm.ok, true);
    assert.deepEqual(removedAutomations, ['auto-1']);
    assert.equal(bridge.conns.size, 1);
    assert.equal(orca._secrets.has('wecom.botSecret.' + rt.meta.id), false);

    // 10) 重复 BotID 拒绝
    const dup = await bridge.handle('wecom.bind.manual', { orcaBotId: 'b1', botId: 'wb-other', secret: 's3' });
    assert.equal(dup.ok, false);
  } finally {
    await bridge.stop();
    if (prevHome === undefined) delete process.env.ORCA_WECOM_CONNECTOR_HOME;
    else process.env.ORCA_WECOM_CONNECTOR_HOME = prevHome;
    await fs.rm(tmp, { recursive: true, force: true });
  }
});
