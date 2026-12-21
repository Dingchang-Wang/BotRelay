// Minimal dependency-free RFC 6455 WebSocket client using Node HTTPS Upgrade.
//
// Node 24's global WebSocket (undici) can fail against wss://openws.work.weixin.qq.com
// with a network error or non-101 status code. Direct node:https handshakes with the same
// request consistently returned 101 Switching Protocols in local tests, with and without a proxy.
// Implement the required protocol using Node built-ins for compatibility across Node/Electron:
//   Handshake: GET + Upgrade: websocket + Sec-WebSocket-Key, force ALPN http/1.1.
//   Frames: FIN, opcode, masks, 7/16/64-bit lengths. Client frames must be masked.
//   Receive: incremental buffering, fragment reassembly, ping/pong, and close handling.
//   Common WebSocket interface: onopen / onmessage / onerror / onclose,
//     send / close / readyState / static OPEN.
//
// Supports ws(s) text and binary frames without permessage-deflate, which WeCom does not use.

import https from 'node:https';
import http from 'node:http';
import crypto from 'node:crypto';

const CONNECTING = 0;
const OPEN = 1;
const CLOSING = 2;
const CLOSED = 3;

const OP_CONT = 0x0;
const OP_TEXT = 0x1;
const OP_BIN = 0x2;
const OP_CLOSE = 0x8;
const OP_PING = 0x9;
const OP_PONG = 0xa;
const MAX_MESSAGE_BYTES = 16 * 1024 * 1024;

export class MiniWebSocket {
  static CONNECTING = CONNECTING;
  static OPEN = OPEN;
  static CLOSING = CLOSING;
  static CLOSED = CLOSED;

  constructor(url, options = {}) {
    this.url = String(url);
    this.readyState = CONNECTING;
    this.onopen = null;
    this.onmessage = null;
    this.onerror = null;
    this.onclose = null;

    this.#buf = Buffer.alloc(0);
    this.#fragments = [];
    this.#fragmentOp = 0;
    this.#closed = false;
    this.#timeoutMs = options.handshakeTimeoutMs ?? 15000;

    this.#connect();
  }

  #buf;
  #fragments;
  #fragmentOp;
  #fragmentBytes = 0;
  #socket = null;
  #closed;
  #localClose = null;
  #timeoutMs;
  #timer = null;
  #request = null;

  #connect() {
    let u;
    try { u = new URL(this.url); } catch { this.#fail(new Error(`invalid url: ${this.url}`)); return; }
    const secure = u.protocol === 'wss:';
    const key = crypto.randomBytes(16).toString('base64');

    const req = (secure ? https : http).request({
      host: u.hostname,
      port: u.port || (secure ? 443 : 80),
      path: `${u.pathname || '/'}${u.search || ''}`,
      method: 'GET',
      headers: {
        Host: u.host,
        Connection: 'Upgrade',
        Upgrade: 'websocket',
        'Sec-WebSocket-Version': '13',
        'Sec-WebSocket-Key': key,
      },
      // Prevent TLS from selecting h2. WebSocket Upgrade requires HTTP/1.1.
      ...(secure ? { servername: u.hostname, ALPNProtocols: ['http/1.1'] } : {}),
    });

    this.#request = req;
    this.#timer = setTimeout(() => {
      try { req.destroy(); } catch { /* ignore */ }
      this.#fail(new Error('handshake timeout'));
    }, this.#timeoutMs);

    req.on('upgrade', (res, socket, head) => {
      this.#request = null;
      clearTimeout(this.#timer);
      if (this.readyState !== CONNECTING) { socket.destroy(); return; }
      const accept = res.headers['sec-websocket-accept'];
      if (res.statusCode !== 101 || accept !== acceptForKey(key)) {
        socket.destroy();
        this.#fail(new Error(`bad handshake: ${res.statusCode}`));
        return;
      }
      this.#socket = socket;
      this.readyState = OPEN;
      socket.setNoDelay?.(true);
      socket.on('data', (chunk) => this.#onData(chunk));
      socket.on('close', () => this.#onSocketClose());
      socket.on('error', (err) => this.#fail(err));
      if (head && head.length) this.#onData(head);
      this.#emit('onopen', {});
    });

    req.on('response', (res) => {
      clearTimeout(this.#timer);
      res.resume();
      this.#fail(new Error(`handshake rejected: HTTP ${res.statusCode}`));
    });

    req.on('error', (err) => {
      clearTimeout(this.#timer);
      this.#fail(err);
    });

    req.end();
  }

  // Sending

  send(data) {
    if (this.readyState !== OPEN) return false;
    const payload = Buffer.isBuffer(data) ? data : Buffer.from(String(data), 'utf8');
    const opcode = Buffer.isBuffer(data) ? OP_BIN : OP_TEXT;
    try { this.#writeFrame(opcode, payload); return true; } catch { return false; }
  }

  close(code = 1000, reason = '') {
    if (this.readyState === CLOSED) return;
    if (this.readyState === CONNECTING) {
      this.#finishClose(code, reason);
      this.#request?.destroy();
      this.#request = null;
      return;
    }
    const wasOpen = this.readyState === OPEN;
    this.readyState = CLOSING;
    this.#localClose = { code, reason };
    if (wasOpen && this.#socket) {
      const r = Buffer.from(String(reason ?? ''), 'utf8').subarray(0, 120);
      const payload = Buffer.alloc(2 + r.length);
      payload.writeUInt16BE(code, 0);
      r.copy(payload, 2);
      try { this.#writeFrame(OP_CLOSE, payload); } catch { /* ignore */ }
    }
    const finish = () => {
      try { this.#socket?.end(); } catch { /* ignore */ }
      try { this.#socket?.destroy(); } catch { /* ignore */ }
      this.#finishClose(code, reason);
    };
    // Allow the peer time to receive the close frame.
    setTimeout(finish, 60);
  }

  // Receiving

  #onData(chunk) {
    this.#buf = this.#buf.length ? Buffer.concat([this.#buf, chunk]) : chunk;
    for (;;) {
      if (this.#buf.length < 2) return;
      const b0 = this.#buf[0];
      const b1 = this.#buf[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let off = 2;

      if (len === 126) {
        if (this.#buf.length < off + 2) return;
        len = this.#buf.readUInt16BE(off);
        off += 2;
      } else if (len === 127) {
        if (this.#buf.length < off + 8) return;
        const big = this.#buf.readBigUInt64BE(off);
        if (big > BigInt(MAX_MESSAGE_BYTES)) { this.#fail(new Error('frame too large')); return; }
        len = Number(big);
        off += 8;
      }

      let maskKey = null;
      if (masked) {
        if (this.#buf.length < off + 4) return;
        maskKey = this.#buf.subarray(off, off + 4);
        off += 4;
      }
      if (this.#buf.length < off + len) return;

      let payload = this.#buf.subarray(off, off + len);
      this.#buf = this.#buf.subarray(off + len);
      if (masked) {
        payload = Buffer.from(payload);
        for (let i = 0; i < payload.length; i++) payload[i] ^= maskKey[i & 3];
      }
      this.#onFrame(fin, opcode, payload);
      if (this.readyState === CLOSED) return;
    }
  }

  #onFrame(fin, opcode, payload) {
    if (opcode === OP_CLOSE) {
      const code = payload.length >= 2 ? payload.readUInt16BE(0) : 1005;
      const reason = payload.length > 2 ? payload.subarray(2).toString('utf8') : '';
      if (this.readyState === OPEN) {
        try { this.#writeFrame(OP_CLOSE, payload.subarray(0, 2)); } catch { /* ignore */ }
      }
      try { this.#socket?.end(); } catch { /* ignore */ }
      this.#finishClose(code, reason);
      return;
    }
    if (opcode === OP_PING) {
      try { this.#writeFrame(OP_PONG, payload); } catch { /* ignore */ }
      return;
    }
    if (opcode === OP_PONG) { this.#emit('onpong', { data: payload }); return; }

    if (opcode === OP_CONT) {
      if (!this.#fragmentOp) return this.#fail(new Error('unexpected continuation'));
      if (this.#fragmentBytes + payload.length > MAX_MESSAGE_BYTES || this.#fragments.length >= 4096) {
        return this.#fail(new Error('fragmented message too large'));
      }
      this.#fragmentBytes += payload.length;
      this.#fragments.push(payload);
    } else {
      if (this.#fragmentOp || (opcode !== OP_TEXT && opcode !== OP_BIN)) {
        return this.#fail(new Error('invalid message sequence'));
      }
      this.#fragmentBytes = payload.length;
      this.#fragments = [payload];
      this.#fragmentOp = opcode;
    }
    if (!fin) return;

    const whole = this.#fragments.length === 1 ? this.#fragments[0] : Buffer.concat(this.#fragments);
    const op = this.#fragmentOp;
    this.#fragments = [];
    this.#fragmentOp = 0;
    this.#fragmentBytes = 0;

    if (op === OP_TEXT) this.#emit('onmessage', { data: whole.toString('utf8') });
    else if (op === OP_BIN) this.#emit('onmessage', { data: whole });
  }

  // Internals

  #writeFrame(opcode, payload) {
    const len = payload.length;
    const mask = crypto.randomBytes(4);
    let header;
    if (len < 126) {
      header = Buffer.alloc(6);
      header[1] = 0x80 | len;
    } else if (len < 65536) {
      header = Buffer.alloc(8);
      header[1] = 0x80 | 126;
      header.writeUInt16BE(len, 2);
    } else {
      header = Buffer.alloc(14);
      header[1] = 0x80 | 127;
      header.writeBigUInt64BE(BigInt(len), 2);
    }
    header[0] = 0x80 | opcode;
    mask.copy(header, header.length - 4);

    const masked = Buffer.allocUnsafe(len);
    for (let i = 0; i < len; i++) masked[i] = payload[i] ^ mask[i & 3];
    this.#socket.write(Buffer.concat([header, masked]));
  }

  #emit(name, ev) {
    const fn = this[name];
    if (typeof fn !== 'function') return;
    try { fn(ev); } catch { /* User callbacks must not interrupt frame processing */ }
  }

  #onSocketClose() {
    if (this.readyState === CLOSED) return;
    if (this.#localClose) {
      this.#finishClose(this.#localClose.code, this.#localClose.reason);
      return;
    }
    // Use the browser-compatible 1006 status if the socket closes without a close frame.
    this.#finishClose(1006, '');
  }

  #fail(err) {
    if (this.readyState === CLOSED) return;
    this.#emit('onerror', { error: err, message: err?.message ?? String(err) });
    try { this.#socket?.destroy(); } catch { /* ignore */ }
    this.#finishClose(1006, err?.message ?? '');
  }

  #finishClose(code, reason) {
    if (this.readyState === CLOSED) return;
    clearTimeout(this.#timer);
    this.readyState = CLOSED;
    this.#closed = true;
    this.#localClose = null;
    this.#emit('onclose', { code, reason, wasClean: code === 1000 });
  }
}

export function acceptForKey(key) {
  return crypto
    .createHash('sha1')
    .update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
    .digest('base64');
}
