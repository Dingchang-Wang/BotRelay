// WebSocket client for WeCom API-mode smart bots.
//
// Protocol reference: official wecom-cli and @wecom/aibot-node-sdk.
//   Auth: {cmd:'aibot_subscribe', headers:{req_id}, body:{bot_id, secret}}
//   Heartbeat: {cmd:'ping', headers:{req_id}}. Reply to a server ping with pong.
//   Auth/heartbeat/ACK frames may omit cmd. Use the req_id prefix to identify them.
//   Callback: {cmd:'aibot_msg_callback'|'aibot_event_callback', headers:{req_id}, body:{…}}
//   Stream reply: {cmd:'aibot_respond_msg', headers:{req_id: callback req_id},
//                    body:{msgtype:'stream', stream:{id, content, finish}}}
//   Proactive message: {cmd:'aibot_send_msg', headers:{req_id}, body:{chatid, msgtype:'markdown'|'text', markdown:{content}}}
//   Welcome: {cmd:'aibot_respond_welcome_msg', headers:{req_id: event req_id}, body:{msgtype:'text', text:{content}}}

import crypto from 'node:crypto';
import { MiniWebSocket } from './ws-client.mjs';
import { clipTextBytes, formatError, splitText } from './util.mjs';

export const GATEWAY_DEFAULT = 'wss://openws.work.weixin.qq.com';

const SOCKET_OPEN = 1;
export const SEND_ACK_TIMEOUT_MS = 2000;
export const RESPOND_TIMEOUT_MS = 8000;

export const CONN_STATUS = Object.freeze({
  OFFLINE: 'offline',
  CONNECTING: 'connecting',
  ONLINE: 'online',
  AUTH_FAILED: 'auth_failed',
  RECONNECTING: 'reconnecting',
  /** Another connection for this bot triggers a server disconnected_event and replaces this socket. */
  REPLACED: 'replaced',
});

const STATUS_TEXT = {
  [CONN_STATUS.OFFLINE]: '离线',
  [CONN_STATUS.CONNECTING]: '连接中',
  [CONN_STATUS.ONLINE]: '在线',
  [CONN_STATUS.AUTH_FAILED]: '认证失败',
  [CONN_STATUS.RECONNECTING]: '重连中',
  [CONN_STATUS.REPLACED]: '已在别处连接',
};

export function statusLabel(status) {
  return STATUS_TEXT[status] ?? status;
}

export class WeComConn {
  constructor({
    connectionId,
    botId,
    secret,
    label = '',
    gateway = GATEWAY_DEFAULT,
    heartbeatMs = 30000,
    reconnectMaxMs = 60000,
    onCallback,
    onStatus,
    onApiError,
    log,
    SocketImpl = MiniWebSocket,
    timers = { setTimeout: setTimeout, clearTimeout: clearTimeout, setInterval: setInterval, clearInterval: clearInterval },
    now = () => Date.now(),
  }) {
    this.connectionId = connectionId;
    this.botId = botId;
    this.secret = secret;
    this.label = label || connectionId;
    this.gateway = gateway || GATEWAY_DEFAULT;
    this.heartbeatMs = heartbeatMs;
    this.reconnectMaxMs = reconnectMaxMs;
    this.onCallback = onCallback ?? (() => {});
    this.onStatus = onStatus ?? (() => {});
    this.onApiError = onApiError ?? (() => {});
    this.log = log ?? { info() {}, warn() {}, error() {} };
    this.SocketImpl = SocketImpl;
    this.timers = timers;
    this.now = now;

    this.status = CONN_STATUS.OFFLINE;
    this.detail = '';
    this.lastError = '';
    this.transitions = [];
    this.ws = null;
    this.seq = 0;
    this.pending = new Map();
    this.pendingTimers = new Map();
    /** Serialize requests sharing a req_id so stream progress and final replies do not overwrite pending entries. */
    this.reqChains = new Map();
    this.hbTimer = null;
    this.hbMiss = 0;
    this.retryTimer = null;
    this.authTimer = null;
    this.authId = '';
    this.backoff = 1000;
    this.stopped = true;
    this.onlineAt = 0;
    this.lastActivityAt = 0;
  }

  get online() {
    return this.status === CONN_STATUS.ONLINE && this.ws?.readyState === SOCKET_OPEN;
  }

  start() {
    if (!this.stopped && (this.status === CONN_STATUS.CONNECTING || this.status === CONN_STATUS.ONLINE)) return;
    this.#clearTimers();
    this.stopped = false;
    if (!this.botId || !this.secret) {
      this.#setStatus(CONN_STATUS.OFFLINE, '缺少 BotID 或 Secret，请重新扫码绑定');
      return;
    }
    this.#setStatus(CONN_STATUS.CONNECTING);
    this.#connect();
  }

  stop() {
    this.stopped = true;
    this.#clearTimers();
    this.#rejectPending('connection stopped');
    try { this.ws?.close(1000, 'stopped'); } catch { /* ignore */ }
    this.ws = null;
    this.#setStatus(CONN_STATUS.OFFLINE);
  }

  update({ botId, secret, label } = {}) {
    const changed = (botId && botId !== this.botId) || (secret && secret !== this.secret);
    if (botId) this.botId = botId;
    if (secret) this.secret = secret;
    if (label) this.label = label;
    return changed;
  }

  #setStatus(status, detail = '') {
    const before = this.status;
    this.status = status;
    this.detail = detail;
    if (status === CONN_STATUS.ONLINE) this.onlineAt = this.now();
    if (detail && status !== CONN_STATUS.ONLINE) this.lastError = detail;
    if (before !== status || detail) {
      this.transitions.push({ at: this.now(), status, detail });
      if (this.transitions.length > 20) this.transitions.splice(0, this.transitions.length - 20);
      try { this.onStatus(status, detail); } catch { /* Status handlers must not affect the connection */ }
    }
  }

  #connect() {
    if (this.stopped) return;
    let ws;
    try {
      ws = new this.SocketImpl(this.gateway);
    } catch (err) {
      this.#setStatus(CONN_STATUS.RECONNECTING, '网关连接失败');
      this.#scheduleRetry(err);
      return;
    }
    this.ws = ws;

    ws.onopen = () => {
      if (this.ws !== ws || this.stopped) return;
      this.hbMiss = 0;
      this.authId = this.#reqId('aibot_subscribe');
      this.authTimer = this.timers.setTimeout(() => {
        if (this.ws !== ws || this.stopped || !this.authId) return;
        this.log.warn(`[${this.label}] Authentication timed out. Reconnecting.`);
        ws.close(4001, 'auth-timeout');
      }, 10000);
      this.authTimer?.unref?.();
      const sent = this.#send({
        cmd: 'aibot_subscribe',
        headers: { req_id: this.authId },
        body: { bot_id: this.botId, secret: this.secret },
      });
      if (!sent) ws.close(4001, 'auth-send-failed');
    };

    ws.onmessage = (ev) => {
      if (this.ws !== ws || this.stopped) return;
      let frame;
      try {
        frame = JSON.parse(typeof ev?.data === 'string' ? ev.data : String(ev?.data ?? ''));
      } catch {
        return;
      }
      try { this.#onFrame(frame); } catch (err) {
        this.log.error(`[${this.label}] Could not process WeCom frame: ${formatError(err)}`);
      }
    };

    ws.onerror = () => { /* onclose handles cleanup */ };

    ws.onclose = (ev) => {
      if (this.ws !== ws) return;
      this.#clearTimers();
      this.#rejectPending('connection closed');
      if (this.stopped) return;
      this.ws = null;
      this.#setStatus(CONN_STATUS.RECONNECTING, `连接断开（code=${ev?.code ?? '?'}）`);
      this.#scheduleRetry(new Error(`closed code=${ev?.code ?? '?'}`));
    };
  }

  #onFrame(frame) {
    const cmd = frame?.cmd;
    const reqId = String(frame?.headers?.req_id ?? '');
    const { body, errcode, errmsg } = frame ?? {};

    if (cmd === 'aibot_event_callback' && body?.event?.eventtype === 'disconnected_event') {
      // A replacement connection evicts this socket. Do not reconnect and evict the other one.
      this.log.error(`[${this.label}] WeCom replaced this connection because the same bot connected elsewhere.`);
      this.#setStatus(CONN_STATUS.REPLACED, 'new connection established elsewhere');
      this.stopped = true;
      this.#clearTimers();
      this.#rejectPending('replaced by new connection');
      try { this.ws?.close(1000, 'replaced'); } catch { /* ignore */ }
      this.ws = null;
      return;
    }
    if (cmd === 'aibot_msg_callback' || cmd === 'aibot_event_callback') {
      if (!this.online) return;
      this.lastActivityAt = this.now();
      const kind = cmd === 'aibot_msg_callback' ? 'message' : 'event';
      Promise.resolve(this.onCallback(kind, body, frame.headers ?? {}, this.connectionId))
        .catch((err) => this.log.error(`[${this.label}] Could not process ${kind === 'message' ? 'message' : 'event'} failed: ${formatError(err)}`));
      return;
    }
    if (cmd === 'pong') { this.hbMiss = 0; return; }
    if (cmd === 'ping') {
      this.#send({ cmd: 'pong', headers: { req_id: this.#reqId('pong') } });
      return;
    }

    if (reqId && reqId === this.authId && (!cmd || cmd === 'aibot_subscribe')) {
      if (typeof errcode === 'number') this.#onAuth(errcode, errmsg);
      return;
    }
    if (!cmd && reqId.startsWith('ping-') && !this.pending.has(reqId)) {
      this.hbMiss = 0;
      return;
    }
    this.#resolvePending(reqId, { errcode, errmsg, body });
  }

  #resolvePending(reqId, result) {
    const entry = this.pending.get(reqId);
    if (!entry) return;
    const { cmd, done } = entry;
    this.pending.delete(reqId);
    const pendingTimer = this.pendingTimers.get(reqId);
    if (pendingTimer) this.timers.clearTimeout(pendingTimer);
    this.pendingTimers.delete(reqId);
    const ok = result.errcode === 0;
    if (!ok) {
      try { this.onApiError({ cmd, errcode: result.errcode, errmsg: result.errmsg }); } catch { /* ignore */ }
    }
    done({ ...result, ok });
  }

  #onAuth(errcode, errmsg) {
    this.#clearAuth();
    if (errcode === 0) {
      this.backoff = 1000;
      this.hbMiss = 0;
      this.lastError = '';
      this.lastActivityAt = this.now();
      this.#setStatus(CONN_STATUS.ONLINE);
      this.log.info(`[${this.label}] Connected to WeCom gateway (bot ${this.botId.slice(0, 4)}…)`);
      this.#startHeartbeat();
      return;
    }
    const detail = `企业微信认证失败（${errcode}），请检查 BotID 与 Secret。`;
    this.lastError = detail;
    try { this.onApiError({ cmd: 'aibot_subscribe', errcode, errmsg }); } catch { /* ignore */ }
    this.log.error(`[${this.label}] Authentication failed (${detail}). Verify BotID and Secret belong to the same API-mode bot and the Secret has not been reset.`);
    this.stop();
    this.#setStatus(CONN_STATUS.AUTH_FAILED, detail);
  }

  #startHeartbeat() {
    this.#clearHeartbeat();
    this.hbTimer = this.timers.setInterval(() => {
      if (this.ws?.readyState !== SOCKET_OPEN) return;
      if (this.hbMiss >= 3) {
        this.log.warn(`[${this.label}] Three heartbeat timeouts. Reconnecting.`);
        try { this.ws.close(4000, 'hb-timeout'); } catch { /* ignore */ }
        return;
      }
      this.#send({ cmd: 'ping', headers: { req_id: this.#reqId('ping') } });
      this.hbMiss++;
    }, this.heartbeatMs);
    this.hbTimer?.unref?.();
  }

  #scheduleRetry(err) {
    if (this.stopped) return;
    const wait = this.backoff;
    this.log.warn(`[${this.label}] ${formatError(err)}. ${wait}ms until reconnection`);
    this.timers.clearTimeout(this.retryTimer);
    this.retryTimer = this.timers.setTimeout(() => {
      this.retryTimer = null;
      if (this.stopped || this.ws) return;
      this.backoff = Math.min(this.backoff * 2, this.reconnectMaxMs);
      this.#connect();
    }, wait);
    this.retryTimer?.unref?.();
  }

  #clearHeartbeat() {
    if (this.hbTimer) { this.timers.clearInterval(this.hbTimer); this.hbTimer = null; }
  }

  #clearAuth() {
    if (this.authTimer != null) this.timers.clearTimeout(this.authTimer);
    this.authTimer = null;
    this.authId = '';
  }

  #clearTimers() {
    this.#clearAuth();
    this.#clearHeartbeat();
    if (this.retryTimer) { this.timers.clearTimeout(this.retryTimer); this.retryTimer = null; }
  }

  #rejectPending(reason) {
    for (const [id, { done }] of this.pending) {
      this.pending.delete(id);
      const timer = this.pendingTimers.get(id);
      if (timer) this.timers.clearTimeout(timer);
      this.pendingTimers.delete(id);
      try { done({ ok: false, errcode: -1, errmsg: reason }); } catch { /* ignore */ }
    }
  }

  #reqId(prefix = 'botrelay') {
    return `${prefix}-${this.now()}-${++this.seq}`;
  }

  #send(obj) {
    if (this.ws?.readyState !== SOCKET_OPEN) return false;
    try { return this.ws.send(JSON.stringify(obj)) !== false; } catch { return false; }
  }

  #request(cmd, body, reqId, timeoutMs = 10000) {
    const id = reqId || this.#reqId();
    if (!reqId) return this.#sendRequest(cmd, body, id, timeoutMs);
    // Serialize a shared callback req_id to prevent overwritten pending entries and hanging promises.
    const next = (this.reqChains.get(id) ?? Promise.resolve())
      .then(() => this.#sendRequest(cmd, body, id, timeoutMs));
    this.reqChains.set(id, next);
    next.then(() => {
      if (this.reqChains.get(id) === next) this.reqChains.delete(id);
    });
    return next;
  }

  #sendRequest(cmd, body, id, timeoutMs) {
    return new Promise((resolve) => {
      if (!this.online) { resolve({ ok: false, errcode: -1, errmsg: 'not connected' }); return; }
      this.pending.set(id, { cmd, done: resolve });
      const timer = this.timers.setTimeout(() => {
        if (this.pending.has(id)) {
          this.pending.delete(id);
          this.pendingTimers.delete(id);
          try { this.onApiError({ cmd, errcode: -2 }); } catch { /* ignore */ }
          resolve({ ok: false, errcode: -2, errmsg: 'timeout' });
        }
      }, timeoutMs);
      this.pendingTimers.set(id, timer);
      timer?.unref?.();
      if (!this.#send({ cmd, headers: { req_id: id }, body })) {
        this.timers.clearTimeout(timer);
        this.pendingTimers.delete(id);
        this.pending.delete(id);
        resolve({ ok: false, errcode: -1, errmsg: 'socket not open' });
      }
    });
  }

  /**
   * Stream reply/update: reuse reqId and streamId. finish=false updates, finish=true completes.
   * Return { ok:false } on failure so callers can fall back to sendMarkdown.
   */
  respondStream(reqId, streamId, content, finish) {
    if (!reqId) return Promise.resolve({ ok: false, errcode: -3, errmsg: 'missing req_id' });
    return this.#request('aibot_respond_msg', {
      msgtype: 'stream',
      stream: {
        id: String(streamId || `stream-${reqId}`),
        content: clipTextBytes(content),
        finish: finish === true,
      },
    }, reqId, RESPOND_TIMEOUT_MS);
  }

  /** One-shot reply: complete the callback stream with finish=true. */
  respond(reqId, content) {
    if (!reqId) return Promise.resolve({ ok: false, errcode: -3, errmsg: 'missing req_id' });
    return this.respondStream(reqId, `stream-${reqId}`, content, true);
  }

  async sendMarkdown(chatid, content) {
    if (!chatid) return { ok: false, errcode: -4, errmsg: 'missing chatid' };
    const segs = splitText(content, { maxSegments: Infinity });
    if (segs.length === 0) segs.push('（空内容）');
    for (let i = 0; i < segs.length; i++) {
      const seg = segs[i];
      const r = await this.#request('aibot_send_msg', {
        chatid,
        msgtype: 'markdown',
        markdown: { content: seg },
      }, null, SEND_ACK_TIMEOUT_MS);
      if (!r?.ok) return r ?? { ok: false, errcode: -1 };
    }
    return { ok: true, segments: segs.length };
  }

  /** Stream message with an optional template card on the first response. */
  respondStreamWithCard(reqId, streamId, content, finish, card) {
    if (!reqId) return Promise.resolve({ ok: false, errcode: -3, errmsg: 'missing req_id' });
    const body = {
      msgtype: 'stream_with_template_card',
      stream: {
        id: String(streamId || `stream-${reqId}`),
        content: clipTextBytes(content),
        finish: finish === true,
      },
    };
    if (card) body.template_card = card;
    return this.#request('aibot_respond_msg', body, reqId, RESPOND_TIMEOUT_MS);
  }

  /** Send a proactive template card. */
  sendTemplateCard(chatid, card) {
    if (!chatid) return Promise.resolve({ ok: false, errcode: -4, errmsg: 'missing chatid' });
    return this.#request('aibot_send_msg', { chatid, msgtype: 'template_card', template_card: card }, null, RESPOND_TIMEOUT_MS);
  }

  /** Update a template card in response to template_card_event using its req_id within five seconds. */
  updateTemplateCard(reqId, card, userids) {
    if (!reqId) return Promise.resolve({ ok: false, errcode: -3, errmsg: 'missing req_id' });
    return this.#request('aibot_respond_update_msg', {
      response_type: 'update_template_card',
      ...(userids?.length ? { userids } : {}),
      template_card: card,
    }, reqId, 4500);
  }

  /** Upload temporary media using init, chunks, and finish. Returns media_id. */
  async uploadMedia(buffer, { type = 'file', filename = 'file' } = {}) {
    if (!Buffer.isBuffer(buffer) || buffer.length === 0) throw new Error('empty upload');
    const CHUNK_SIZE = 512 * 1024;
    const totalChunks = Math.ceil(buffer.length / CHUNK_SIZE);
    if (totalChunks > 100) throw new Error('file too large to upload (over 100 chunks)');
    const md5 = crypto.createHash('md5').update(buffer).digest('hex');
    const init = await this.#request('aibot_upload_media_init', {
      type, filename, total_size: buffer.length, total_chunks: totalChunks, md5,
    }, null, 15000);
    if (!init.ok) throw new Error(`upload init failed: ${init.errmsg ?? init.errcode}`);
    const uploadId = init.body?.upload_id;
    if (!uploadId) throw new Error('upload init failed: no upload_id');
    const uploadChunk = async (chunkIndex) => {
      const start = chunkIndex * CHUNK_SIZE;
      const chunk = buffer.subarray(start, Math.min(start + CHUNK_SIZE, buffer.length));
      let lastErr = null;
      for (let attempt = 0; attempt <= 2; attempt++) {
        const r = await this.#request('aibot_upload_media_chunk', {
          upload_id: uploadId, chunk_index: chunkIndex, base64_data: chunk.toString('base64'),
        }, null, 20000);
        if (r.ok) return;
        lastErr = r;
        if (attempt < 2) await new Promise((res) => setTimeout(res, 400 * (attempt + 1)));
      }
      throw new Error(`upload chunk ${chunkIndex} failed: ${lastErr?.errmsg ?? lastErr?.errcode}`);
    };
    const concurrency = totalChunks <= 4 ? totalChunks : totalChunks <= 10 ? 3 : 2;
    let next = 0;
    const errors = [];
    const worker = async () => {
      while (next < totalChunks) {
        const idx = next++;
        try { await uploadChunk(idx); } catch (err) { errors.push(err); }
      }
    };
    await Promise.all(Array.from({ length: Math.min(concurrency, totalChunks) }, () => worker()));
    if (errors.length) throw errors[0];
    const finish = await this.#request('aibot_upload_media_finish', { upload_id: uploadId }, null, 20000);
    if (!finish.ok) throw new Error(`upload finish failed: ${finish.errmsg ?? finish.errcode}`);
    const mediaId = finish.body?.media_id;
    if (!mediaId) throw new Error('upload finish failed: no media_id');
    return { type: finish.body?.type ?? type, media_id: mediaId, created_at: finish.body?.created_at ?? '' };
  }

  /** Send proactive media messages (file/image/voice/video) using media_id. */
  sendMedia(chatid, mediaType, mediaId) {
    if (!chatid) return Promise.resolve({ ok: false, errcode: -4, errmsg: 'missing chatid' });
    return this.#request('aibot_send_msg', {
      chatid,
      msgtype: mediaType,
      [mediaType]: { media_id: mediaId },
    }, null, 10000);
  }

  respondWelcome(reqId, content) {
    if (!reqId) return Promise.resolve({ ok: false, errcode: -3, errmsg: 'missing req_id' });
    return this.#request('aibot_respond_welcome_msg', {
      msgtype: 'text',
      text: { content: String(content ?? '').slice(0, 1000) },
    }, reqId, 4500);
  }

  snapshot() {
    return {
      status: this.status,
      statusLabel: statusLabel(this.status),
      detail: this.detail,
      lastError: this.lastError,
      onlineAt: this.onlineAt,
      lastActivityAt: this.lastActivityAt,
      transitions: this.transitions.slice(-20),
    };
  }
}
