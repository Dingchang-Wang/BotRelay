import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { createHash, randomUUID } from 'node:crypto';
import os from 'node:os';
import fs from 'node:fs/promises';
import path from 'node:path';
import net from 'node:net';
import { once } from 'node:events';
import { WeComConn, CONN_STATUS } from '../lib/wecom-connection.mjs';
import { MiniWebSocket } from '../lib/ws-client.mjs';
import { callRuntimeRpc } from '../lib/orca-rpc.mjs';
import { waitFor } from './helpers.mjs';

// Exercise the plug-in's real HTTP upgrade, masking and fragmented message reader on loopback.
async function gateway(t, upgrade) {
  const server = http.createServer();
  const sockets = new Set();
  server.on('upgrade', (req, socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
    socket.on('error', () => {});
    upgrade(req, socket);
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => {
    for (const socket of sockets) socket.destroy();
    server.close();
  });
  return 'ws://127.0.0.1:' + server.address().port;
}

function unpack(data) {
  const size = data[1] & 127;
  const len = size === 126 ? data.readUInt16BE(2) : size;
  const start = size === 126 ? 4 : 2;
  const mask = data.subarray(start, start + 4);
  const payload = Buffer.from(data.subarray(start + 4, start + 4 + len));
  for (let i = 0; i < len; i++) payload[i] ^= mask[i % 4];
  return JSON.parse(payload.toString());
}

function textFrames(message) {
  const bytes = Buffer.from(JSON.stringify(message));
  const n = Math.floor(bytes.length / 2);
  assert.ok(bytes.length - n < 126);
  return Buffer.concat([Buffer.from([1, n]), bytes.subarray(0, n),
    Buffer.from([128, bytes.length - n]), bytes.subarray(n)]);
}

test('loopback WebSocket accepts a fragmented subscribe ACK and closes the final stream', async (t) => {
  const frames = [];
  const url = await gateway(t, (req, socket) => {
    const accept = createHash('sha1').update(req.headers['sec-websocket-key'] +
      '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
    socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
    let buf = Buffer.alloc(0);
    socket.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 2) {
        if ((buf[0] & 15) === 8) return socket.end();
        const code = buf[1] & 127;
        if (code === 126 && buf.length < 4) return;
        const total = code === 126 ? 8 + buf.readUInt16BE(2) : 6 + code;
        if (buf.length < total) return;
        const frame = unpack(buf.subarray(0, total));
        buf = buf.subarray(total);
        frames.push(frame);
        socket.write(textFrames({ headers: frame.headers, errcode: 0 }));
        if (frame.cmd === 'aibot_subscribe') {
          socket.write(textFrames({ cmd: 'aibot_msg_callback', headers: { req_id: 'cb' },
            body: { from: { userid: 'u1' }, msgtype: 'text', text: { content: '你好' } } }));
        }
      }
    });
  });
  let reply;
  const conn = new WeComConn({
    gateway: url, connectionId: 'c', botId: 'bot', secret: 'local',
    onCallback: async (_, body, headers) => { reply = await conn.respond(headers.req_id, body.text.content); },
  });
  t.after(() => conn.stop());
  conn.start();
  await waitFor(() => reply?.ok);
  assert.equal(conn.status, CONN_STATUS.ONLINE);
  assert.equal(frames[0].cmd, 'aibot_subscribe');
  assert.equal(frames[1].body.stream.content, '你好');
  assert.equal(frames[1].body.stream.finish, true);
});

test('closing an upgrade in progress cancels the HTTP handshake', async (t) => {
  let socket;
  const url = await gateway(t, (_req, peer) => { socket = peer; peer.resume(); });
  const ws = new MiniWebSocket(url);
  let opened = false;
  ws.onopen = () => { opened = true; };
  await waitFor(() => socket);
  ws.close();
  // Node's upgraded server socket can remain writable after the peer sends FIN.
  await waitFor(() => socket.readableEnded || socket.destroyed);
  assert.equal(ws.readyState, 3);
  assert.equal(opened, false);
});

test('runtime RPC uses only the isolated local transport and accepts split responses', async (t) => {
  const home = await fs.mkdtemp(path.join(os.tmpdir(), 'wecom-ipc-'));
  const win = process.platform === 'win32';
  const endpoint = win ? '\\\\.\\pipe\\wecom-test-' + randomUUID() : path.join(home, 'rpc.sock');
  const server = net.createServer((socket) => {
    socket.once('data', (data) => {
      const request = JSON.parse(data.toString());
      assert.equal(request.authToken, 'test-only');
      assert.equal(request.method, 'automation.runs');
      const answer = JSON.stringify({ id: request.id, ok: true, result: { runs: [{ id: 'run1' }] } }) + '\n';
      socket.write('{"_keepalive":1}\n' + answer.slice(0, 10));
      setImmediate(() => socket.end(answer.slice(10)));
    });
  });
  t.after(async () => {
    server.close();
    await fs.rm(home, { recursive: true, force: true });
  });
  server.listen(endpoint);
  await once(server, 'listening');
  await fs.writeFile(path.join(home, 'orca-runtime.json'), JSON.stringify({
    authToken: 'test-only', transports: [{ kind: win ? 'named-pipe' : 'unix', endpoint }],
  }));
  const info = await callRuntimeRpc('automation.runs', { automationId: 'a1' }, { env: { ORCA_USER_DATA_PATH: home } });
  assert.equal(info.runs[0].id, 'run1');
});
