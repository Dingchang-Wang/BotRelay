import test from 'node:test';
import assert from 'node:assert/strict';
import { createOrcaApi, EVENT_ONLY_SCHEDULE } from '../lib/orca-cli.mjs';
import { provisionConnection, hookIdFromAutomation, buildWebhookTrigger, TRIGGER_SPEC, makeSteps } from '../lib/provision.mjs';

function fakeRaw() {
  const calls = [];
  return {
    calls,
    listBots: async () => { calls.push('listBots'); return [{ id: 'cli', name: 'CliBot', agent: 'codex' }]; },
    listBotTools: async () => { calls.push('listBotTools'); return { own: [{ name: 'x', detail: 'y' }], inherited: [] }; },
    addBotTool: async () => { calls.push('addBotTool'); return { name: 't' }; },
    removeBotTool: async () => { calls.push('removeBotTool'); return { removed: 't' }; },
    listAutomations: async () => { calls.push('listAutomations'); return [{ id: 'cli-a', name: 'n' }]; },
    createWebhookAutomation: async () => { calls.push('createWebhookAutomation'); return { id: 'cli-created' }; },
    removeAutomation: async () => { calls.push('removeAutomation'); return { removed: true }; },
    listWebhooks: async () => { calls.push('listWebhooks'); return [{ hookId: 'wh_cli', automationId: 'a' }]; },
  };
}

test('orca api: RPC-first reads and writes, CLI untouched when RPC succeeds', async () => {
  const raw = fakeRaw();
  const seen = [];
  const rpcCall = async (method, params) => {
    seen.push([method, params]);
    if (method === 'bots.list') return { bots: [{ id: 'b1', name: 'Bot', agent: 'claude', paused: false, extra: 1 }] };
    if (method === 'bots.tools.list') return { own: [{ name: 'wecom-connector', detail: 'd' }], inherited: [] };
    if (method === 'bots.tools.add') return { tool: { name: params.name } };
    if (method === 'bots.tools.remove') return { removed: params.name };
    if (method === 'automation.list') return { automations: [{ id: 'a1', name: 'n' }] };
    if (method === 'automation.create') return { automation: { id: 'a2', name: params.name, on: [{ id: 'wh-wh_x', source: 'webhook' }] } };
    if (method === 'automation.delete') return { removed: true, id: params.id };
    if (method === 'webhooks.list') return { hooks: [{ hookId: 'wh_1', automationId: 'a2', state: 'live' }] };
    throw new Error('unexpected ' + method);
  };
  const api = createOrcaApi({ cli: 'orca', rpcCall, raw });
  assert.deepEqual(await api.listBots(), [{ id: 'b1', name: 'Bot', agent: 'claude', paused: false }]);
  const tools = await api.listBotTools('orca', 'b1');
  assert.equal(tools.own[0].name, 'wecom-connector');
  await api.addBotTool('orca', 'b1', 'wecom-connector', 'node x.mjs');
  await api.removeBotTool('orca', 'b1', 'wecom-connector');
  assert.equal((await api.listAutomations('orca'))[0].id, 'a1');
  await api.createWebhookAutomation('orca', {
    bot: { id: 'b1', name: 'Bot', agent: 'claude' }, botSelector: 'b1', name: 'N', prompt: 'P',
    triggerSpec: TRIGGER_SPEC, trigger: buildWebhookTrigger(),
  });
  await api.removeAutomation('orca', 'a2');
  assert.equal((await api.listWebhooks('orca', 'b1'))[0].hookId, 'wh_1');

  assert.deepEqual(raw.calls, []);
  const create = seen.find(([m]) => m === 'automation.create')[1];
  assert.equal(create.agentId, 'claude');
  assert.deepEqual(create.bot, { botId: 'b1', runsIn: 'new', resultsTo: 'none' });
  assert.equal(create.workspaceMode, 'existing');
  assert.deepEqual({ rrule: create.rrule, dtstart: create.dtstart }, EVENT_ONLY_SCHEDULE);
  assert.equal(create.enabled, true);
  assert.equal(create.on[0].source, 'webhook');
  assert.equal(create.on[0].event, 'call');
  assert.equal(create.on[0].subjectFrom, 'body.request_id');
  assert.deepEqual(create.on[0].pick, ['body.request_id']);
  assert.deepEqual(seen.find(([m]) => m === 'bots.tools.add')[1], { botId: 'b1', name: 'wecom-connector', source: 'node x.mjs' });
  assert.deepEqual(seen.find(([m]) => m === 'automation.delete')[1], { id: 'a2' });
});

test('orca api: falls back to CLI on unknown_method, rethrows other mutation errors', async () => {
  const raw = fakeRaw();
  const unknown = async () => { const e = new Error('unknown method'); e.code = 'unknown_method'; throw e; };
  const api = createOrcaApi({ cli: 'orca', rpcCall: unknown, raw });
  assert.equal((await api.listBots())[0].id, 'cli');
  assert.equal((await api.listBotTools('orca', 'b'))[0] ?? (await api.listBotTools('orca', 'b')).own[0].name, 'x');
  assert.equal((await api.createWebhookAutomation('orca', { bot: { id: 'b', agent: 'claude' }, name: 'n', prompt: 'p', triggerSpec: 's', trigger: buildWebhookTrigger() })).id, 'cli-created');
  assert.ok(raw.calls.includes('listBots'));
  assert.ok(raw.calls.includes('createWebhookAutomation'));
  assert.equal((await api.listWebhooks('orca', 'b'))[0].hookId, 'wh_cli');

  // 写入类遇到非「未执行」错误不退回 CLI，避免重复创建
  const boom = async () => { const e = new Error('network reset after send'); e.code = 'action_failed'; throw e; };
  const api2 = createOrcaApi({ cli: 'orca', rpcCall: boom, raw: fakeRaw() });
  await assert.rejects(() => api2.createWebhookAutomation('orca', { bot: { id: 'b', agent: 'claude' }, name: 'n', prompt: 'p', triggerSpec: 's', trigger: buildWebhookTrigger() }), /network reset/);
});

test('provision: derives hookId from automation rule and skips webhooks.list', async () => {
  assert.equal(hookIdFromAutomation({ on: [{ id: 'wh-wh_abc', source: 'webhook' }] }), 'wh_abc');
  assert.equal(hookIdFromAutomation({ on: [{ id: 'rule-x', source: 'webhook' }] }), null);
  assert.equal(hookIdFromAutomation(null), null);

  const calls = [];
  const cliApi = {
    listBotTools: async () => ({ own: [{ name: 'wecom-connector', detail: 'node C:/mcp-bridge.mjs' }], inherited: [] }),
    addBotTool: async () => { throw new Error('should not add'); },
    removeBotTool: async () => { throw new Error('should not remove'); },
    listAutomations: async () => [],
    createWebhookAutomation: async () => ({ id: 'a-9', name: 'n', on: [{ id: 'wh-wh_fast', source: 'webhook', event: 'call', rev: 1 }] }),
    removeAutomation: async () => { throw new Error('should not remove'); },
    listWebhooks: async () => { calls.push('listWebhooks'); throw new Error('should not list'); },
  };
  const res = await provisionConnection({
    cli: 'orca',
    rpcCall: async (method, params) => { calls.push(method + ':' + params.hookId); return { url: 'https://hooks.example/u' }; },
    mcpPath: 'C:/mcp-bridge.mjs',
    bot: { id: 'b1', name: 'Coder', agent: 'claude' },
    connectionName: 'Coder',
    cliApi,
    sleepImpl: async () => {},
  });
  assert.equal(res.hookId, 'wh_fast');
  assert.equal(res.webhookUrl, 'https://hooks.example/u');
  assert.deepEqual(calls, ['webhooks.reveal:wh_fast']);
  assert.ok(makeSteps().every((s) => s.state === 'pending'));
});
