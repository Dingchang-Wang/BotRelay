import test from 'node:test';
import assert from 'node:assert/strict';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { performance } from 'node:perf_hooks';
import { Bridge } from '../main.mjs';
import { makeFakeOrca, FakeSocket, waitFor, pairOwner } from './helpers.mjs';
import { makeSteps } from '../lib/provision.mjs';

test('bridge: dispatch does not wait for stream ack roundtrip', async () => {
  const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'wecom-perf-test-'));
  const prevHome = process.env.ORCA_WECOM_CONNECTOR_HOME;
  process.env.ORCA_WECOM_CONNECTOR_HOME = tmp;
  const prevDelay = FakeSocket.ackDelayMs;
  FakeSocket.ackDelayMs = 120; // 模拟慢网络回执

  const orca = makeFakeOrca();
  let dispatchedAt = 0;
  const bridge = new Bridge({
    orca,
    SocketImpl: FakeSocket,
    cliPath: 'orca',
    cliApi: {
      listBots: async () => [{ id: 'b1', name: 'Coder', agent: 'claude' }],
      listBotTools: async () => ({ own: [], inherited: [] }),
      addBotTool: async () => ({}),
      removeBotTool: async () => ({}),
      listAutomations: async () => [],
      createWebhookAutomation: async () => ({ id: 'a1' }),
      removeAutomation: async () => ({}),
      listWebhooks: async () => [],
    },
    qr: { requestQrCode: async () => ({ ok: true, scode: 's', authUrl: 'https://x' }), pollQrCode: async () => ({ kind: 'init' }) },
    fetchImpl: async () => {
      dispatchedAt = performance.now();
      return { ok: true, status: 200, text: async () => 'ok' };
    },
    provisionImpl: async (input) => {
      const steps = makeSteps().map((s) => ({ ...s, state: 'done', detail: '' }));
      input.onStep?.(steps);
      return { automationId: 'a1', hookId: 'wh1', webhookUrl: 'https://hooks.example/secret', toolName: 'wecom-connector', steps };
    },
  });

  try {
    await bridge.start();
    const manual = await bridge.handle('wecom.bind.manual', { orcaBotId: 'b1', botId: 'wb-perf', secret: 's-perf' });
    assert.equal(manual.ok, true);
    const rt = bridge.conns.get(manual.id);
    await waitFor(() => rt.conn?.online);
    await pairOwner(bridge, rt);
    const sock = FakeSocket.instances.at(-1);
    sock.sent.length = 0;

    const t0 = performance.now();
    const onCb = bridge.onCallback(rt, 'message', {
      msgid: 'm-fast', chattype: 'single', from: { userid: 'u1' }, msgtype: 'text', text: { content: 'hi' },
    }, { req_id: 'cb-fast' });
    await waitFor(() => dispatchedAt > 0, { timeoutMs: 1000, intervalMs: 2 });
    const dispatchElapsed = dispatchedAt - t0;
    assert.ok(dispatchElapsed < 60, `dispatch waited for ack: ${dispatchElapsed}ms`);
    await onCb;
    await waitFor(() => rt.queue.items.length === 1);
    const item = rt.queue.items[0];
    assert.ok(item.stream?.ack, 'stream ack promise should exist');
    const ackStart = performance.now();
    await item.stream.ack;
    assert.ok(performance.now() - ackStart >= 100, 'ack roundtrip should still complete in background');
    assert.equal(item.stream.supported, true);

    // 清理：完成该请求
    const requestId = item.request_id;
    await bridge.onComplete({ request_id: requestId, answer: 'done' });
    assert.equal(rt.queue.items.length, 0);
  } finally {
    await bridge.stop();
    FakeSocket.ackDelayMs = prevDelay;
    if (prevHome === undefined) delete process.env.ORCA_WECOM_CONNECTOR_HOME;
    else process.env.ORCA_WECOM_CONNECTOR_HOME = prevHome;
    await fs.rm(tmp, { recursive: true, force: true });
  }
});
