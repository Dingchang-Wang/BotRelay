import test from 'node:test';
import assert from 'node:assert/strict';
import { Queue, Deduper } from '../lib/queue.mjs';
import { appendRound, buildHistory, normalizeRounds, MAX_ROUNDS } from '../lib/history.mjs';
import { buildDispatchPayload, postToBotWebhook, describeDispatchResult } from '../lib/webhook.mjs';
import { provisionConnection, makeSteps, buildMcpCommand, TRIGGER_SPEC, AUTO_PROMPT } from '../lib/provision.mjs';

test('queue: fifo, concurrency, states, persistence', () => {
  const saved = [];
  const q = new Queue({ connectionId: 'c1', concurrency: 1, persist: (items) => saved.push(JSON.parse(JSON.stringify(items))) });
  const a = q.enqueue({ text: 'a', chatKey: 'single:u', chatType: 'single', senderId: 'u' });
  const b = q.enqueue({ text: 'b', chatKey: 'single:u', chatType: 'single', senderId: 'u' });
  assert.equal(a.position, 0);
  assert.equal(b.position, 1);
  assert.equal(q.pendingCount, 2);
  let d = q.takeDispatchable();
  assert.equal(d.length, 1);
  assert.equal(d[0].request_id, a.item.request_id);
  q.markDispatching(d[0].request_id);
  q.markDispatched(d[0].request_id);
  assert.equal(q.inflightCount, 1);
  d = q.takeDispatchable();
  assert.equal(d.length, 0); // concurrency 1
  assert.equal(q.expired(1000).length, 0);
  q.remove(a.item.request_id);
  d = q.takeDispatchable();
  assert.equal(d[0].request_id, b.item.request_id);
  assert.ok(saved.length >= 3);
  assert.equal(q.snapshot().queued, 1);
});

test('queue: restore resets to pending', () => {
  const q = new Queue({ connectionId: 'c1' });
  q.restore([{ request_id: 'r1', state: 'dispatched' }, { request_id: 'r2', state: 'dispatching' }, { bogus: 1 }]);
  assert.equal(q.items.length, 2);
  assert.ok(q.items.every((it) => it.state === 'pending'));
});

test('queue: deduper', () => {
  let t = 0;
  const d = new Deduper(100, () => t);
  assert.equal(d.seenOnce('m1'), true);
  assert.equal(d.seenOnce('m1'), false);
  assert.equal(d.seenOnce(''), true);
  t = 200;
  assert.equal(d.seenOnce('m1'), true);
});

test('history: rounds, clipping and budget', () => {
  let rounds = [];
  for (let i = 0; i < MAX_ROUNDS + 3; i++) {
    rounds = appendRound(rounds, { user: `u${i}`, assistant: `a${i}`, at: `t${i}` });
  }
  assert.equal(rounds.length, MAX_ROUNDS);
  const hist = buildHistory(rounds);
  assert.equal(hist[0].role, 'user');
  assert.equal(hist[hist.length - 1].role, 'assistant');
  assert.equal(hist.length, MAX_ROUNDS * 2);
  const clipped = normalizeRounds([{ user: 'x'.repeat(2000), assistant: 'y' }, { bad: true }]);
  assert.equal(clipped.length, 1);
  assert.equal(clipped[0].user.length, 2000);
  const long = appendRound([], { user: '为什么', assistant: '🍊'.repeat(40000) + '结论' });
  const rebuilt = buildHistory(long);
  assert.equal(rebuilt[0].text, '为什么');
  assert.ok(rebuilt[1].text.endsWith('结论'));
  assert.equal(rebuilt[1].text.isWellFormed(), true);
  assert.deepEqual(buildHistory(undefined), []);
});

test('webhook: payload + retry behavior', async () => {
  const payload = buildDispatchPayload({ request_id: 'r', connection_id: 'c', bot_label: 'B', chat_key: 'single:u', chat_type: 'single', sender_id: 'u', sender_name: 'N', text: 'hi', received_at: 't', msgtype: 'text' }, [{ role: 'user', text: 'x' }]);
  assert.equal(payload.request_id, 'r');
  assert.equal(payload.msgtype, 'text');
  assert.equal(payload.history.length, 1);

  let attempts = 0;
  const retry = await postToBotWebhook('https://hooks.example/x', payload, {
    fetchImpl: async () => { attempts++; return attempts < 3 ? { status: 500, text: async () => 'err' } : { status: 200, text: async () => 'ok' }; },
    sleep: async () => {},
  });
  assert.equal(retry.ok, true);
  assert.equal(retry.attempts, 3);

  let n = 0;
  const noRetry = await postToBotWebhook('https://hooks.example/x', payload, {
    fetchImpl: async () => { n++; return { status: 400, text: async () => 'bad' }; },
    sleep: async () => {},
  });
  assert.equal(noRetry.ok, false);
  assert.equal(noRetry.error, 'Orca Bot webhook 返回 HTTP 400');
  assert.equal(n, 1);

  const badUrl = await postToBotWebhook('not-a-url', payload);
  assert.equal(badUrl.ok, false);
  assert.ok(describeDispatchResult(retry, 'https://hooks.example/x').includes('成功'));
  assert.ok(!describeDispatchResult(retry, 'https://hooks.example/x').includes('/x'));
});

test('provision: builds prompt/trigger and runs full automatic setup', async () => {
  assert.ok(TRIGGER_SPEC.includes('webhook.call'));
  assert.ok(TRIGGER_SPEC.includes('body.request_id'));
  assert.ok(!TRIGGER_SPEC.includes('body.history'));
  assert.ok(AUTO_PROMPT.includes('wecom_read_request'));
  assert.ok(AUTO_PROMPT.includes('wecom_complete'));
  assert.ok(AUTO_PROMPT.includes('wecom_ask'));
  assert.ok(buildMcpCommand('C:/a b/mcp.mjs').startsWith('node "'));
  assert.equal(makeSteps().length, 3);

  const calls = [];
  const cliApi = {
    listBotTools: async () => ({ own: [], inherited: [] }),
    addBotTool: async (_cli, _bot, name, src) => { calls.push(['addTool', name, src]); return { name }; },
    removeBotTool: async (_cli, _bot, name) => { calls.push(['rmTool', name]); },
    listAutomations: async () => [],
    createWebhookAutomation: async (_cli, input) => { calls.push(['createAuto', input.name]); return { id: 'a-1', name: input.name }; },
    listWebhooks: async () => [{ hookId: 'wh_1', automationId: 'a-1', state: 'live' }],
    removeAutomation: async (_cli, id) => { calls.push(['rmAuto', id]); },
  };
  const stepsSeen = [];
  const res = await provisionConnection({
    cli: 'orca',
    rpcCall: async (method, params) => { calls.push([method, params.hookId]); return { url: 'https://hooks.example/secret' }; },
    mcpPath: 'C:/x/mcp-bridge.mjs',
    bot: { id: 'b1', name: 'Coder' },
    connectionName: 'Coder',
    cliApi,
    sleepImpl: async () => {},
    onStep: (s) => stepsSeen.push(s),
  });
  assert.equal(res.localRequest, true);
  assert.equal(res.automationId, 'a-1');
  assert.equal(res.hookId, 'wh_1');
  assert.equal(res.webhookUrl, 'https://hooks.example/secret');
  assert.ok(calls.some((c) => c[0] === 'addTool'));
  assert.ok(calls.some((c) => c[0] === 'createAuto' && c[1] === '企业微信 · Coder'));
  assert.ok(calls.some((c) => c[0] === 'webhooks.reveal' && c[1] === 'wh_1'));
  assert.ok(stepsSeen.length >= 3);
  assert.ok(res.steps.every((s) => s.state === 'done'));
});

test('provision: reuses existing tool/automation; cleans up created automation on failure', async () => {
  const calls = [];
  const existingTool = { own: [{ name: 'wecom-connector', detail: buildMcpCommand('C:/x/mcp-bridge.mjs') }] };
  const cliApi = {
    listBotTools: async () => existingTool,
    addBotTool: async () => { throw new Error('should not add'); },
    removeBotTool: async () => { throw new Error('should not remove'); },
    listAutomations: async () => [{
      id: 'a-old', name: '企业微信 · Coder', bot: { botId: 'b1', runsIn: 'new', resultsTo: 'none' },
      prompt: AUTO_PROMPT, on: [{ source: 'webhook', event: 'call', id: 'wh-wh_old', subjectFrom: 'body.request_id' }],
    }],
    createWebhookAutomation: async () => { throw new Error('should not create'); },
    listWebhooks: async () => [{ hookId: 'wh_old', automationId: 'a-old', state: 'live' }],
    removeAutomation: async () => { throw new Error('should not remove'); },
  };
  const res = await provisionConnection({
    cli: 'orca', rpcCall: async () => ({ url: 'https://hooks.example/u' }), mcpPath: 'C:/x/mcp-bridge.mjs',
    bot: { id: 'b1', name: 'Coder' }, connectionName: 'Coder', cliApi, sleepImpl: async () => {},
  });
  assert.equal(res.automationId, 'a-old');
  assert.equal(res.hookId, 'wh_old');

  // Do not remove or overwrite unrelated tools. Reuse the host's unquoted Windows command.
  const calls2 = [];
  const cliApi2 = {
    ...cliApi,
    listBotTools: async () => ({ own: [{ name: 'wecom-connector', detail: 'node old.mjs' }] }),
    addBotTool: async () => { calls2.push('add'); },
    removeBotTool: async () => { calls2.push('rm'); },
  };
  const params = {
    cli: 'orca', rpcCall: async () => ({ url: 'https://hooks.example/u' }),
    mcpPath: 'C:\\Users\\Demo Person\\.orca-wecom-connector\\mcp-bridge.mjs',
    bot: { id: 'b1', name: 'Coder' }, connectionName: 'Coder', cliApi: cliApi2, sleepImpl: async () => {},
  };
  await assert.rejects(() => provisionConnection(params), /同名工具/);
  for (const detail of [`node ${params.mcpPath}`, `node "${params.mcpPath}"`, `node ${params.mcpPath.replaceAll('\\', '/')}`]) {
    cliApi2.listBotTools = async () => ({ own: [{ name: 'wecom-connector', detail }] });
    assert.equal((await provisionConnection(params)).automationId, 'a-old');
  }
  assert.deepEqual(calls2, []);

  // 取回 webhook 失败：清理本次新建自动化
  const removed = [];
  const cliApi3 = {
    listBotTools: async () => existingTool,
    addBotTool: async () => {},
    removeBotTool: async () => {},
    listAutomations: async () => [],
    createWebhookAutomation: async () => ({ id: 'a-new' }),
    listWebhooks: async () => [{ hookId: 'wh_new', automationId: 'a-new', state: 'live' }],
    removeAutomation: async (_cli, id) => { removed.push(id); },
  };
  await assert.rejects(() => provisionConnection({
    cli: 'orca', rpcCall: async () => { throw new Error('reveal failed'); }, mcpPath: 'C:/x/mcp-bridge.mjs',
    bot: { id: 'b1', name: 'Coder' }, connectionName: 'Coder', cliApi: cliApi3,
    sleepImpl: async () => {}, retries: 1,
  }), /reveal failed/);
  assert.deepEqual(removed, ['a-new']);
});

test('queue: per-chat serialization with cross-chat concurrency', () => {
  const q = new Queue({ connectionId: 'c1', concurrency: 2 });
  const a = q.enqueue({ text: 'a', chatKey: 'single:a', chatType: 'single' });
  const b = q.enqueue({ text: 'b', chatKey: 'single:a', chatType: 'single' });
  const c = q.enqueue({ text: 'c', chatKey: 'single:c', chatType: 'single' });
  let items = q.takeDispatchable(undefined, q.activeChatKeys());
  assert.equal(items.length, 2);
  assert.deepEqual(items.map((x) => x.request_id).sort(), [a.item.request_id, c.item.request_id].sort());
  q.markDispatching(a.item.request_id);
  q.markDispatched(a.item.request_id);
  q.markDispatching(c.item.request_id);
  q.markDispatched(c.item.request_id);
  // b 与 a 同会话，即使 a 完成前有空位也不能并行
  assert.equal(q.takeDispatchable(undefined, q.activeChatKeys()).length, 0);
  q.remove(a.item.request_id);
  items = q.takeDispatchable(undefined, q.activeChatKeys());
  assert.equal(items.length, 1);
  assert.equal(items[0].request_id, b.item.request_id);
});

test('receipts count only the chat backlog and respect pending and in-flight slots', () => {
  const q = new Queue({ concurrency: 2 });
  const add = (chatKey) => q.enqueue({ chatKey });
  const a = add('a');
  assert.equal(add('a').position, 1);
  const b = add('b');
  assert.equal(b.position, 0);
  assert.equal(b.waitForSlot, false);
  assert.equal(add('c').waitForSlot, true);
  q.markDispatching(a.item.request_id);
  assert.deepEqual(q.takeDispatchable(undefined, q.activeChatKeys()), [b.item]);
  q.markDispatched(b.item.request_id);
  assert.equal(add('a').position, 2);
  assert.equal(add('d').waitForSlot, true);
  q.restore([a.item, b.item], { resume: true });
  assert.equal(add('c').waitForSlot, true);
  q.remove(a.item.request_id);
  q.remove(b.item.request_id);
  assert.equal(add('a').waitForSlot, false);
  assert.equal(add('c').position, 1);
  q.restore([]);
  assert.equal(add('a').position, 0);
});
