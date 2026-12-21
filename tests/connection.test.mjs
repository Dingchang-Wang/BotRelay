import test from 'node:test';
import assert from 'node:assert/strict';
import { FakeSocket, waitFor } from './helpers.mjs';
import { WeComConn, CONN_STATUS } from '../lib/wecom-connection.mjs';

function makeConn(extra = {}) {
  const callbacks = [];
  const statuses = [];
  const logs = [];
  const conn = new WeComConn({
    connectionId: 'c1', botId: 'bot-1234', secret: 'sec', label: 'T',
    SocketImpl: FakeSocket,
    onCallback: (kind, body, headers) => callbacks.push({ kind, body, headers }),
    onStatus: (status, detail) => statuses.push({ status, detail }),
    log: { info: (t) => logs.push(t), warn: (t) => logs.push(t), error: (t) => logs.push(t) },
    ...extra,
  });
  return { conn, callbacks, statuses, logs };
}

test('connection: subscribe, online, callback, stream reply, ack frames', async () => {
  const { conn, callbacks } = makeConn();
  conn.start();
  await waitFor(() => conn.online);
  const sock = FakeSocket.instances[FakeSocket.instances.length - 1];
  const sub = sock.sent.find((f) => f.cmd === 'aibot_subscribe');
  assert.ok(sub);
  assert.equal(sub.body.bot_id, 'bot-1234');
  assert.equal(sub.body.secret, 'sec');

  sock.push({ cmd: 'aibot_msg_callback', headers: { req_id: 'cb-1' }, body: { chattype: 'single', from: { userid: 'u' }, text: { content: 'hi' }, msgid: 'm1' } });
  await waitFor(() => callbacks.length === 1);
  assert.equal(callbacks[0].kind, 'message');
  assert.equal(callbacks[0].body.msgid, 'm1');

  const r = await conn.respondStream('cb-1', 'stream-r1', 'progress', false);
  assert.equal(r.ok, true);
  const frame = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').at(-1);
  assert.equal(frame.headers.req_id, 'cb-1');
  assert.equal(frame.body.msgtype, 'stream');
  assert.equal(frame.body.stream.id, 'stream-r1');
  assert.equal(frame.body.stream.finish, false);
  assert.equal(frame.body.stream.content, 'progress');

  const final = await conn.respondStream('cb-1', 'stream-r1', 'done', true);
  assert.equal(final.ok, true);
  const finalFrame = sock.sent.filter((f) => f.cmd === 'aibot_respond_msg').at(-1);
  assert.equal(finalFrame.body.stream.finish, true);
  assert.equal(finalFrame.body.stream.content, 'done');

  // Segment proactive messages.
  const long = Array.from({ length: 200 }, (_, i) => `x${i} `.repeat(10)).join('\n');
  const sent = await conn.sendMarkdown('u1', long);
  assert.equal(sent.ok, true);
  assert.ok(sent.segments >= 2);
  const push = sock.sent.filter((f) => f.cmd === 'aibot_send_msg');
  assert.equal(push.length, sent.segments);
  assert.equal(push[0].body.chatid, 'u1');
  conn.stop();
  assert.equal(conn.status, CONN_STATUS.OFFLINE);
});

test('connection: auth failure stops without reconnect', async () => {
  class AuthFailSocket extends FakeSocket {
    send(data) {
      const obj = JSON.parse(data);
      this.sent.push(obj);
      if (obj.cmd === 'aibot_subscribe') {
        setTimeout(() => this.onmessage?.({ data: JSON.stringify({ headers: { req_id: obj.headers.req_id }, errcode: 40001, errmsg: 'invalid secret' }) }), 0);
      }
      return true;
    }
  }
  const { conn, statuses } = makeConn({ SocketImpl: AuthFailSocket });
  conn.start();
  await waitFor(() => conn.status === CONN_STATUS.AUTH_FAILED);
  assert.equal(conn.stopped, true);
  assert.ok(statuses.some((s) => s.status === CONN_STATUS.AUTH_FAILED));
  assert.ok(conn.snapshot().transitions.length >= 2);
  assert.ok(conn.snapshot().lastError.includes('40001'));
});

test('connection: stale socket close cannot replace a newer connection', async () => {
  class DelayedCloseSocket extends FakeSocket {
    close(code = 1000) {
      if (this.closed) return;
      this.closed = true;
      this.readyState = 3;
      // Let the test deliver the old close callback after a new socket exists.
      this.delayedClose = { code };
    }
  }
  const { conn } = makeConn({ SocketImpl: DelayedCloseSocket });
  conn.start();
  await waitFor(() => conn.online);
  const oldSocket = DelayedCloseSocket.instances.at(-1);
  conn.stop();
  conn.start();
  await waitFor(() => conn.online && DelayedCloseSocket.instances.at(-1) !== oldSocket);
  const currentSocket = DelayedCloseSocket.instances.at(-1);
  oldSocket.onclose?.({ code: 1006 });
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(conn.status, CONN_STATUS.ONLINE);
  assert.equal(conn.ws, currentSocket);
  conn.stop();
});

test('connection: server ping answered with pong', async () => {
  const { conn } = makeConn();
  conn.start();
  await waitFor(() => conn.online);
  const sock = FakeSocket.instances[FakeSocket.instances.length - 1];
  sock.push({ cmd: 'ping', headers: { req_id: 'p1' } });
  await waitFor(() => sock.sent.some((f) => f.cmd === 'pong'));
  conn.stop();
});

test('connection: template cards, media upload/send, api errors, replaced event', async () => {
  const apiErrors = [];
  const statuses = [];
  const conn = new WeComConn({
    connectionId: 'c2', botId: 'bot-2', secret: 's', label: 'T',
    SocketImpl: FakeSocket,
    onCallback: () => {},
    onStatus: (s) => statuses.push(s),
    onApiError: (e) => apiErrors.push(e),
    log: { info() {}, warn() {}, error() {} },
  });
  conn.start();
  await waitFor(() => conn.online);
  const sock = FakeSocket.instances.at(-1);
  sock.sent.length = 0;

  let r = await conn.respondStreamWithCard('cb-1', 'stream-1', '处理中', false, { card_type: 'button_interaction', task_id: 't1', button_list: [] });
  assert.equal(r.ok, true);
  let frame = sock.sent.at(-1);
  assert.equal(frame.body.msgtype, 'stream_with_template_card');
  assert.equal(frame.body.template_card.task_id, 't1');

  r = await conn.sendTemplateCard('u1', { card_type: 'text_notice', task_id: 't2' });
  assert.equal(r.ok, true);
  frame = sock.sent.at(-1);
  assert.equal(frame.cmd, 'aibot_send_msg');
  assert.equal(frame.body.msgtype, 'template_card');

  r = await conn.updateTemplateCard('ev-1', { card_type: 'text_notice', task_id: 't1' });
  assert.equal(r.ok, true);
  frame = sock.sent.at(-1);
  assert.equal(frame.cmd, 'aibot_respond_update_msg');
  assert.equal(frame.body.response_type, 'update_template_card');

  // 600 KB produces two chunks.
  const buf = Buffer.alloc(600 * 1024, 7);
  const uploaded = await conn.uploadMedia(buf, { type: 'file', filename: 'big.bin' });
  assert.equal(uploaded.media_id, 'media-1');
  const init = sock.sent.find((f) => f.cmd === 'aibot_upload_media_init');
  assert.equal(init.body.total_chunks, 2);
  assert.equal(init.body.total_size, buf.length);
  const chunks = sock.sent.filter((f) => f.cmd === 'aibot_upload_media_chunk');
  assert.equal(chunks.length, 2);
  assert.deepEqual(chunks.map((c) => c.body.chunk_index).sort(), [0, 1]);
  assert.ok(sock.sent.some((f) => f.cmd === 'aibot_upload_media_finish'));

  r = await conn.sendMedia('u1', 'file', 'media-1');
  assert.equal(r.ok, true);
  frame = sock.sent.at(-1);
  assert.equal(frame.cmd, 'aibot_send_msg');
  assert.equal(frame.body.msgtype, 'file');
  assert.equal(frame.body.file.media_id, 'media-1');

  // A server replacement event sets replaced and disables reconnection.
  sock.push({ cmd: 'aibot_event_callback', headers: { req_id: 'ev' }, body: { event: { eventtype: 'disconnected_event' } } });
  await waitFor(() => conn.status === CONN_STATUS.REPLACED);
  assert.equal(conn.snapshot().statusLabel, '已在别处连接');
  assert.equal(conn.stopped, true);
  assert.ok(statuses.includes(CONN_STATUS.REPLACED));
});

test('connection: api error callback on errcode', async () => {
  class ErrSocket extends FakeSocket {
    send(data) {
      const obj = JSON.parse(data);
      this.sent.push(obj);
      if (obj.cmd === 'aibot_subscribe') return super.send(data);
      if (obj.headers?.req_id) {
        queueMicrotask(() => this.onmessage?.({ data: JSON.stringify({ headers: { req_id: obj.headers.req_id }, errcode: 45009, errmsg: 'rate limit' }) }));
      }
      return true;
    }
  }
  const apiErrors = [];
  const conn = new WeComConn({
    connectionId: 'c3', botId: 'b', secret: 's', label: 'T', SocketImpl: ErrSocket,
    onApiError: (e) => apiErrors.push(e), log: { info() {}, warn() {}, error() {} },
  });
  conn.start();
  await waitFor(() => conn.online);
  const r = await conn.sendMarkdown('u1', 'hi');
  assert.equal(r.ok, false);
  assert.ok(apiErrors.some((e) => e.errcode === 45009));
  conn.stop();
});

test('connection: concurrent requests sharing a callback req_id are serialized', async () => {
  const order = [];
  const acks = [];
  class SlowAckSocket extends FakeSocket {
    send(data) {
      const obj = JSON.parse(data);
      this.sent.push(obj);
      if (obj.cmd === 'aibot_subscribe') return super.send(data);
      acks.push(obj);
      // Delay the first ACK by 30 ms to verify the second does not overwrite pending.
      setTimeout(() => {
        this.onmessage?.({ data: JSON.stringify({ headers: { req_id: obj.headers.req_id }, errcode: 0, errmsg: 'ok' }) });
      }, acks.length === 1 ? 30 : 0);
      return true;
    }
  }
  const conn = new WeComConn({
    connectionId: 'c4', botId: 'b', secret: 's', label: 'T', SocketImpl: SlowAckSocket,
    log: { info() {}, warn() {}, error() {} },
  });
  conn.start();
  await waitFor(() => conn.online);
  const p1 = conn.respondStream('cb-x', 'stream-x', 'first', false).then((r) => { order.push('first'); return r; });
  const p2 = conn.respondStream('cb-x', 'stream-x', 'second', true).then((r) => { order.push('second'); return r; });
  const [r1, r2] = await Promise.all([p1, p2]);
  assert.equal(r1.ok, true);
  assert.equal(r2.ok, true);
  assert.deepEqual(order, ['first', 'second']);
  assert.equal(acks.length, 2);
  // Send the second request only after the first ACK.
  const idxSecond = conn.pending.size;
  assert.equal(idxSecond, 0);
  conn.stop();
});

test('connection: ignore pre-auth messages and reconnect on a missing subscribe ACK', async (t) => {
  class Silent extends FakeSocket {
    send(data) { this.sent.push(JSON.parse(data)); return true; }
  }
  const timers = new Map();
  const { conn, callbacks } = makeConn({
    SocketImpl: Silent,
    timers: {
      setTimeout(fn, ms) { const token = {}; timers.set(token, { fn, ms }); return token; },
      clearTimeout(token) { timers.delete(token); },
      setInterval, clearInterval,
    },
  });
  t.after(() => conn.stop());
  conn.start();
  await waitFor(() => conn.authId);
  const old = conn.ws;
  old.push({ cmd: 'aibot_msg_callback', body: { from: { userid: 'u1' } } });
  old.push({ headers: { req_id: 'aibot_subscribe-wrong' }, errcode: 0 });
  assert.equal(callbacks.length, 0);
  assert.equal(conn.online, false);
  assert.equal(timers.get(conn.authTimer).ms, 10000);
  timers.get(conn.authTimer).fn();
  assert.equal(conn.status, CONN_STATUS.RECONNECTING);
  const retry = conn.retryTimer;
  assert.ok(timers.has(retry));
  conn.start();
  assert.equal(timers.has(retry), false);
  await waitFor(() => conn.authId);
  conn.ws.push({ headers: { req_id: conn.authId }, errcode: 0 });
  assert.equal(conn.online, true);
  assert.equal(timers.size, 0);
});

test('connection: closing the socket rejects outstanding requests immediately and clears their timers', async (t) => {
  const { conn } = makeConn();
  t.after(() => conn.stop());
  conn.start();
  await waitFor(() => conn.online);
  const ws = conn.ws;
  ws.send = () => true;
  const ack = conn.respondStream('cb-user', 'stream', 'pending', false);
  await waitFor(() => conn.pending.size);
  ws.close(1006);
  assert.equal((await ack).ok, false);
  assert.equal(conn.pendingTimers.size, 0);
  assert.equal(conn.pending.size, 0);
});

test('connection: callback identifiers do not become diagnostic commands', async (t) => {
  const errors = [];
  const { conn } = makeConn({ onApiError: (detail) => errors.push(detail) });
  t.after(() => conn.stop());
  conn.start();
  await waitFor(() => conn.online);
  conn.ws.send = (data) => {
    const { headers } = JSON.parse(data);
    queueMicrotask(() => conn.ws.push({ headers, errcode: 45009, errmsg: 'rate limit' }));
  };
  await conn.respond('bob-private-id', 'test');
  assert.equal(errors.at(-1).cmd, 'aibot_respond_msg');
  assert.ok(!JSON.stringify(errors).includes('bob-private-id'));
});
