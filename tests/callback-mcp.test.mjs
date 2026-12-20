import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { startCallbackServer } from '../lib/callback-server.mjs';
import { readRuntimeDescriptor, writeRuntimeDescriptor, removeRuntimeDescriptor } from '../lib/runtime.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const mcpPath = path.join(here, '..', 'scripts', 'mcp-bridge.mjs');

test('callback server: auth, routes, errors', async () => {
  const seen = [];
  const srv = await startCallbackServer({
    port: 0,
    token: 'tok',
    handler: {
      progress: (p) => { seen.push(['progress', p]); return { ok: true, extra: { pushed: true } }; },
      complete: (p) => ({ ok: true, extra: { answer: p.answer } }),
      fail: () => ({ ok: false, status: 502, error: 'nope' }),
      ask: async (p) => ({ ok: true, extra: { answer: 'B', echo: p.question } }),
    },
  });
  const post = async (route, body, token = 'tok') => {
    const res = await fetch(`${srv.url}${route}`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    return { status: res.status, json: await res.json() };
  };
  assert.equal((await post('/callback/progress', { request_id: 'r1', text: 'x' }, 'bad')).status, 401);
  assert.equal((await post('/callback/progress', { text: 'x' })).status, 400);
  const p = await post('/callback/progress', { request_id: 'r1', text: 'x' });
  assert.equal(p.status, 200);
  assert.equal(p.json.pushed, true);
  const c = await post('/callback/complete', { request_id: 'r1', answer: 'done' });
  assert.equal(c.json.answer, 'done');
  const f = await post('/callback/fail', { request_id: 'r1', error: 'e' });
  assert.equal(f.status, 502);
  const a = await post('/callback/ask', { request_id: 'r1', question: 'Q?' });
  assert.equal(a.json.answer, 'B');
  assert.equal((await post('/callback/unknown', { request_id: 'r1' })).status, 404);
  await srv.close();
});

test('mcp bridge: stdio protocol + calls back to worker', async () => {
  const seen = [];
  const srv = await startCallbackServer({
    port: 0,
    token: 'tok2',
    handler: {
      progress: (p) => { seen.push(['progress', p]); return { ok: true, extra: { pushed: true } }; },
      readRequest: (p) => ({ ok: true, extra: { text: '请求原文', request_id: p.request_id } }),
      complete: (p) => { seen.push(['complete', p]); return { ok: true }; },
      fail: (p) => { seen.push(['fail', p]); return { ok: false, status: 502, error: 'failed' }; },
      ask: (p) => { seen.push(['ask', p]); return { ok: true, extra: { answer: 'A' } }; },
      sendFile: (p) => { seen.push(['sendFile', p]); return { ok: true, extra: { type: 'image', name: 'a.png' } }; },
    },
  });
  const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'wecom-conn-test-'));
  const runtimeFile = path.join(tmp, '.orca-wecom-connector', 'runtime.json');
  const prevHome = process.env.ORCA_WECOM_CONNECTOR_HOME;
  process.env.ORCA_WECOM_CONNECTOR_HOME = tmp;
  let child = null;
  try {
    await writeRuntimeDescriptor({ callbackUrl: srv.url, token: 'tok2', version: 'test' });
    const parsed = await readRuntimeDescriptor();
    assert.equal(parsed.callbackUrl, srv.url);

    child = spawn(process.execPath, [mcpPath], {
      env: { ...process.env, ORCA_WECOM_CONNECTOR_RUNTIME: runtimeFile },
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    let buf = '';
    const pending = new Map();
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', (chunk) => {
      buf += chunk;
      for (;;) {
        const i = buf.indexOf('\n');
        if (i < 0) break;
        const line = buf.slice(0, i).trim();
        buf = buf.slice(i + 1);
        if (!line) continue;
        const msg = JSON.parse(line);
        const resolve = pending.get(msg.id);
        if (resolve) { pending.delete(msg.id); resolve(msg); }
      }
    });
    let nextId = 1;
    const rpc = (method, params) => new Promise((resolve) => {
      const id = nextId++;
      pending.set(id, resolve);
      child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
    });

    const init = await rpc('initialize', { protocolVersion: '2024-11-05' });
    assert.equal(init.result.serverInfo.name, 'orca-wecom-connector-stdio');
    const list = await rpc('tools/list', {});
    const names = list.result.tools.map((t) => t.name).sort();
    assert.deepEqual(names, ['wecom_ask', 'wecom_complete', 'wecom_fail', 'wecom_read_request', 'wecom_report_progress', 'wecom_send_file']);

    // Simulate the interval while the host is replacing its worker.
    await removeRuntimeDescriptor();
    const reading = rpc('tools/call', { name: 'wecom_read_request', arguments: { request_id: 'r1' } });
    await new Promise((r) => setTimeout(r, 120));
    await writeRuntimeDescriptor({ callbackUrl: srv.url, token: 'tok2', version: 'test' });
    const read = await reading;
    assert.equal(JSON.parse(read.result.content[0].text).text, '请求原文');
    const pr = await rpc('tools/call', { name: 'wecom_report_progress', arguments: { request_id: 'r1', text: 'working', stage: 'run' } });
    assert.equal(pr.result.isError, false);
    assert.equal(seen[0][1].stage, 'run');

    const done = await rpc('tools/call', { name: 'wecom_complete', arguments: { request_id: 'r1', answer: 'ok', files: ['C:/tmp/a.txt', ' ', 'C:/tmp/b.png'] } });
    assert.equal(done.result.isError, false);
    assert.equal(seen[1][0], 'complete');
    assert.deepEqual(seen[1][1].files, ['C:/tmp/a.txt', 'C:/tmp/b.png']);

    const sentFile = await rpc('tools/call', { name: 'wecom_send_file', arguments: { request_id: 'r1', path: 'C:/tmp/a.png', name: 'a.png' } });
    assert.equal(sentFile.result.isError, false);
    assert.deepEqual(seen[2], ['sendFile', { request_id: 'r1', path: 'C:/tmp/a.png', name: 'a.png' }]);

    const failed = await rpc('tools/call', { name: 'wecom_fail', arguments: { request_id: 'r1', error: 'x' } });
    assert.equal(failed.result.isError, true);

    const asked = await rpc('tools/call', { name: 'wecom_ask', arguments: { request_id: 'r1', question: 'Q?', options: ['A', 'B', ' ', 3] } });
    assert.equal(asked.result.isError, false);
    assert.equal(seen[4][1].options.length, 3);
    assert.ok(asked.result.content[0].text.includes('"answer":"A"'));

    const options = Array.from({ length: 27 }, (_, i) => 'option-' + i);
    await rpc('tools/call', { name: 'wecom_ask', arguments: { request_id: 'r1', question: 'Q?', options, multi_select: true } });
    assert.deepEqual(seen[5][1].options, options);
    assert.equal(seen[5][1].multi_select, true);
    await rpc('tools/call', { name: 'wecom_complete', arguments: { request_id: 'r1', answer: 'ok', files: options } });
    assert.deepEqual(seen[6][1].files, options);
    const unknown = await rpc('tools/call', { name: 'nope', arguments: {} });
    assert.equal(unknown.result.isError, true);

    child.stdin.end();
    child.kill();
  } finally {
    try { child?.kill(); } catch { /* ignore */ }
    if (prevHome === undefined) delete process.env.ORCA_WECOM_CONNECTOR_HOME;
    else process.env.ORCA_WECOM_CONNECTOR_HOME = prevHome;
    await srv.close();
    await removeRuntimeDescriptor({ ORCA_WECOM_CONNECTOR_HOME: tmp, ORCA_WECOM_CONNECTOR_RUNTIME: '' });
    await fs.rm(tmp, { recursive: true, force: true });
  }
});
