// BotRelay — third-party WeCom integration for Orca.
// Per-chat FIFO → local CLI handoff → authenticated MCP callbacks → original WeCom chat.

import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { promises as fs } from 'node:fs';
import { Pairing, newPairingCode } from './lib/pairing.mjs';
export { newPairingCode };

import { LogRing } from './lib/log.mjs';
import { queueSnapshot, recentEntries, QueueStore } from './lib/persistence.mjs';
import { Queue } from './lib/queue.mjs';
import { WeComConn, CONN_STATUS, statusLabel, GATEWAY_DEFAULT } from './lib/wecom-connection.mjs';
import { buildDispatchPayload } from './lib/request.mjs';
import { startCallbackServer } from './lib/callback-server.mjs';
import { readRuntimeDescriptor, writeRuntimeDescriptor, removeRuntimeDescriptor, installMcpBridge, mcpBridgePath, runtimeDir } from './lib/runtime.mjs';
import { requestQrCode, pollQrCode, QR_TTL_MS, QR_POLL_INTERVAL_MS } from './lib/qr.mjs';
import { appendRound, buildHistory, normalizeRounds } from './lib/history.mjs';
import { qrToSvg } from './lib/qrcode.mjs';
import {
  maskId, maskUrl, redact, formatError, newConnectionId, jsonSafe, isoNow,
  splitList, splitText, clampInt, clockText, WECOM_STREAM_MAX_BYTES,
} from './lib/util.mjs';
import {
  provisionConnection, makeSteps, snapshotSteps, MCP_TOOL_NAME, matchesMcpTool,
} from './lib/provision.mjs';
import * as cliApiDefault from './lib/orca-cli.mjs';
import {
  mediaPartsOf, saveInboundAttachments, sniffFileType, isImageName, sanitizeFileName,
  MAX_OUTBOUND_FILE_BYTES, MAX_IMAGE_BYTES, STREAM_SAFE_MS,
} from './lib/media.mjs';
import { fitsAskCard, buildAskCard, buildVoteCard, cardChoices, numberedChoices, buildResultCard, buildStopCard, newTaskId } from './lib/cards.mjs';

export const PLUGIN_VERSION = '1.4.0';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

// ---------------------------------------------------------------------------
// Keep the original storage namespace to preserve pairing and credentials on upgrade.
// ---------------------------------------------------------------------------

export const K = {
  CONNECTIONS: 'wecom.connections',
  QUEUE_PREFIX: 'wecom.queue.',
  DEDUPE_PREFIX: 'wecom.dedupe.',
  HISTORY_PREFIX: 'wecom.history.',
  SECRET_PREFIX: 'wecom.botSecret.',
  LEGACY_WEBHOOK_PREFIX: 'wecom.webhookUrl.', // deletion only
};

export const DEDUPE_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;
export const MAX_DEDUPE_ENTRIES = 50000;
export const REFUSAL_THROTTLE_MS = 60 * 60 * 1000;
export const PROGRESS_THROTTLE_STREAM_MS = 1500;
export const PROGRESS_THROTTLE_MS = 20 * 1000;
export const TOMBSTONE_TTL_MS = 24 * 60 * 60 * 1000;
export const TEST_TOMBSTONE_TTL_MS = 10 * 60 * 1000;
export const QR_CREDENTIAL_TTL_MS = 10 * 60 * 1000;
export const UNKNOWN_REQUEST = { ok: false, status: 404, error: 'unknown or expired request_id' };
export const TEXT_ONLY_REPLY = '该消息类型暂不支持，请发送文字、图片或文件。';
export const MAX_STREAM_BYTES = WECOM_STREAM_MAX_BYTES;
export const MAX_SEEN_PEOPLE = 50;
export const MAX_TRACKED_CHATS = 200;
export const CHAT_SEND_LIMIT = 28;
export const HOUR_SEND_LIMIT = 950;
export const ATTACHMENT_TTL_MS = 7 * 24 * 60 * 60 * 1000;
export const ATTACHMENT_MAX_BYTES = 200 * 1024 * 1024;
export const OUTBOX_TTL_MS = 3 * 24 * 60 * 60 * 1000;
export const OUTBOX_MAX_BYTES = 200 * 1024 * 1024;
export const ATTACHMENT_SWEEP_INTERVAL_MS = 10 * 60 * 1000;

export const SETTING_DEFAULTS = Object.freeze({
  gatewayUrl: '',
  callbackPort: 0,
  requestTimeoutSec: 540,
  askTimeoutSec: 300,
  queueConcurrency: 3,
  pushProgress: true,
  autoConnect: true,
  groupWelcome: '',
});

export function gatewayUrlProblem(value) {
  const v = String(value ?? '').trim();
  if (!v) return null;
  if (!/^wss?:\/\//i.test(v)) return '长连接网关地址必须以 ws:// 或 wss:// 开头';
  try { new URL(v); } catch { return '长连接网关地址不是合法 URL'; }
  return null;
}

export function normalizeSettings(raw = {}) {
  const s = raw && typeof raw === 'object' ? raw : {};
  return {
    gatewayUrl: (() => {
      const v = typeof s.gatewayUrl === 'string' ? s.gatewayUrl.trim() : '';
      return gatewayUrlProblem(v) ? '' : v;
    })(),
    callbackPort: clampInt(s.callbackPort, 0, 65535, SETTING_DEFAULTS.callbackPort),
    requestTimeoutSec: clampInt(s.requestTimeoutSec, 60, 86400, SETTING_DEFAULTS.requestTimeoutSec),
    askTimeoutSec: clampInt(s.askTimeoutSec, 30, 86400, SETTING_DEFAULTS.askTimeoutSec),
    queueConcurrency: clampInt(s.queueConcurrency, 1, Number.MAX_SAFE_INTEGER, SETTING_DEFAULTS.queueConcurrency),
    pushProgress: s.pushProgress !== false,
    autoConnect: s.autoConnect !== false,
    groupWelcome: typeof s.groupWelcome === 'string' ? s.groupWelcome : '',
  };
}

// ---------------------------------------------------------------------------
// Pure functions
// ---------------------------------------------------------------------------

export function chatKeyOf(body) {
  if (!body || typeof body !== 'object') return null;
  const chattype = String(body.chattype ?? '').toLowerCase();
  const chatid = typeof body.chatid === 'string' ? body.chatid.trim() : '';
  if (chattype === 'group' || (chatid && chattype !== 'single')) {
    return chatid ? `group:${chatid}` : null;
  }
  const uid = body.from?.userid ?? body.userid ?? '';
  return uid ? `single:${String(uid).trim()}` : null;
}

export function chatIdOf(chatKey) {
  const s = String(chatKey ?? '');
  const i = s.indexOf(':');
  return i >= 0 ? s.slice(i + 1) : s;
}

export function chatTypeOf(chatKey) {
  return String(chatKey ?? '').startsWith('group:') ? 'group' : 'single';
}

export function checkGroupOwnership({ chatKey, body, botId }) {
  if (chatTypeOf(chatKey) !== 'group') return 'ok';
  const expected = String(botId ?? '').trim();
  const actual = String(body?.aibotid ?? '').trim();
  if (!expected || !actual) return 'missing';
  return expected === actual ? 'ok' : 'mismatch';
}

export function callbackReqId(headers) {
  return String(headers?.req_id ?? headers?.reqId ?? '').trim();
}

export function textOf(body) {
  const t = body?.text?.content;
  if (typeof t === 'string') return t;
  if (typeof body?.content === 'string') return body.content;
  return '';
}

export function msgTypeOf(body) {
  const t = body?.msgtype ?? body?.msg_type ?? body?.msg?.msgtype;
  return typeof t === 'string' && t ? t : 'unknown';
}

export function receiptText(headCount, waitForSlot = false) {
  if (headCount > 0) return `已收到，正在排队（本会话前面还有 ${headCount} 条）…`;
  return waitForSlot ? '已收到，其他会话正在处理，请稍候…' : '已收到，正在处理…';
}

export function senderOf(body) {
  const id = String(body?.from?.userid ?? body?.userid ?? '').trim();
  const name = String(body?.from?.name ?? body?.from?.alias ?? id ?? '').trim().slice(0, 96);
  return { id, name };
}

export function isAllowedSender(meta, senderId) {
  const id = String(senderId ?? '').trim();
  if (!id) return false;
  if (!meta.ownerUserId) return false;
  if (id === meta.ownerUserId) return true;
  return Array.isArray(meta.allowedUsers) && meta.allowedUsers.includes(id);
}

/** Parse a wecom_ask reply: map numbered choices to options, otherwise use the original text. */
export function parseAskReply(text, options = []) {
  const raw = String(text ?? '').trim();
  const list = Array.isArray(options) ? options : [];
  if (list.length > 0) {
    const m = /^(\d+)[.、)）]?$/.exec(raw);
    if (m) {
      const idx = Number(m[1]) - 1;
      if (idx >= 0 && idx < list.length) return { answer: list[idx], optionIndex: idx };
    }
    const exact = list.findIndex((o) => String(o) === raw);
    if (exact >= 0) return { answer: list[exact], optionIndex: exact };
  }
  return { answer: raw };
}

export function parseMultiReply(text, options) {
  const raw = String(text).trim();
  let indices = numberedChoices(raw, options.length, true);
  if (!indices) {
    const exact = options.indexOf(raw);
    if (exact !== -1) indices = [exact];
    else if (/^[\d\s,，、]+$/.test(raw)) return null;
    else return { answer: raw, answers: [raw], optionIndices: [] };
  }
  return multiReply(options, indices);
}

function multiReply(options, optionIndices) {
  const answers = optionIndices.map((i) => options[i]);
  return { answer: answers.join('、'), answers, optionIndices };
}

export function canAsk(meta, senderId, chatKey) {
  return isAllowedSender(meta, senderId) ||
    Boolean(senderId && meta.ownerUserId && chatTypeOf(chatKey) === 'group' &&
      meta.allowedGroups?.includes(chatIdOf(chatKey)));
}

/** Strip only the leading bot mention in a group message. */
export function stripGroupMention(text) {
  return String(text ?? '').replace(/^@[^\s@]{1,40}[\s ]+/u, '').trimStart();
}

export function normalizeSeenPeople(raw) {
  if (!Array.isArray(raw)) return [];
  return raw
    .filter((p) => p && typeof p.id === 'string' && p.id.trim())
    .map((p) => ({ id: p.id.trim(), name: String(p.name ?? '').trim(), lastSeen: Number(p.lastSeen) || 0 }))
    .slice(-MAX_SEEN_PEOPLE);
}

export function normalizeAllowedUsers(raw) {
  const list = Array.isArray(raw) ? raw : splitList(raw);
  return [...new Set(list.map((s) => String(s ?? '').trim()).filter(Boolean))];
}

function uniqueName(base, existing) {
  const taken = new Set([...existing].map((name) => String(name).toLowerCase()));
  const root = String(base ?? '').trim() || '企业微信助手';
  if (!taken.has(root.toLowerCase())) return root;
  for (let n = 2; n < 1000; n++) {
    const candidate = `${root} (${n})`;
    if (!taken.has(candidate.toLowerCase())) return candidate;
  }
  return `${root} (${Date.now()})`;
}

// ---------------------------------------------------------------------------
// Runtime container
// ---------------------------------------------------------------------------

export class Bridge {
  #secretCache = new Map();

  constructor(deps) {
    this.orca = deps.orca;
    this.fetchImpl = deps.fetchImpl ?? globalThis.fetch;
    this.SocketImpl = deps.SocketImpl;
    this.now = deps.now ?? (() => Date.now());
    this.qr = deps.qr ?? { requestQrCode, pollQrCode };
    this.mcpSourcePath = deps.mcpSourcePath ?? path.join(__dirname, 'scripts', 'mcp-bridge.mjs');
    this.cliPath = deps.cliPath ?? (cliApiDefault.resolveCliPath ? cliApiDefault.resolveCliPath() : 'orca');
    this.provisionImpl = deps.provisionImpl ?? provisionConnection;
    this.sleepImpl = deps.sleepImpl ?? ((ms) => new Promise((r) => setTimeout(r, ms)));
    this.mcpPath = deps.mcpPath ?? mcpBridgePath();
    this.startedAt = this.now();

    this.log = new LogRing({
      sink: (line) => { try { this.orca?.log?.(line); } catch { /* Already unloaded */ } },
      extraSecrets: () => [...this.#secretCache.values()],
    });
    this.cliApi = deps.cliApi ?? cliApiDefault;

    this.conns = new Map();
    this.qrSessions = new Map();
    this.qrGeneration = 0;
    this.binding = Promise.resolve();
    this.tombstones = new Map();
    this.apiErrors = [];
    this.botsCache = { at: 0, bots: null };
    this.attachmentsRoot = deps.attachmentsRoot ?? path.join(runtimeDir(), 'attachments');
    this.pendingRoot = deps.pendingRoot ?? path.join(runtimeDir(), 'pending');
    this.outboxRoot = deps.outboxRoot ?? path.join(runtimeDir(), 'outbox');
    this.activeOutboundPaths = new Set();
    this.activeInboundDirs = new Set();
    this.connectionsPersistChain = Promise.resolve();
    this.queuePersistChains = new Map();
    this.dedupePersistChains = new Map();
    this.historyPersistChains = new Map();
    this.lastAttachmentSweepAt = 0;
    this.settingsSubscription = null;
    this.callback = null;
    this.timers = {
      setInterval: deps.timers?.setInterval ?? setInterval,
      clearInterval: deps.timers?.clearInterval ?? clearInterval,
      setTimeout: deps.timers?.setTimeout ?? setTimeout,
      clearTimeout: deps.timers?.clearTimeout ?? clearTimeout,
    };
    this.sweepTimer = null;
    this.drainTimer = null;
    this.settings = { ...SETTING_DEFAULTS };
    this.stopped = false;
  }

  // Startup and shutdown

  async start() {
    const [settings] = await Promise.all([
      this.#readSettings(),
      this.#loadConnections(),
      this.#installMcpBridge(),
    ]);
    this.settings = normalizeSettings(settings);
    for (const rt of this.conns.values()) rt.queue.concurrency = this.settings.queueConcurrency;
    await this.#startCallbackServer();
    if (this.settings.autoConnect) {
      for (const rt of this.conns.values()) {
        if (rt.meta.hasSecret) this.connect(rt.meta.id).catch(() => {});
      }
    }
    this.drainTimer = this.timers.setInterval(() => {
      for (const rt of this.conns.values()) {
        if (rt.queue.pendingCount > 0 && rt.conn?.online) {
          this.drain(rt).catch((err) => this.log.error(`[${rt.meta.name}] Retry dispatch failed: ${formatError(err)}`));
        }
      }
    }, 1000);
    this.drainTimer?.unref?.();
    this.sweepTimer = this.timers.setInterval(() => { this.sweep().catch((e) => this.log.error(`Maintenance sweep failed: ${formatError(e)}`)); }, 5000);
    this.sweepTimer?.unref?.();
    this.#subscribeSettings();
    this.log.info(`Plugin started · version ${PLUGIN_VERSION} · connections ${this.conns.size} · MCP=${this.mcpPath}`);
    this.#broadcastStatus();
  }

  async stop() {
    this.stopped = true;
    try { this.settingsSubscription?.dispose?.(); } catch { /* ignore */ }
    this.settingsSubscription = null;
    this.tombstones.clear();
    if (this.sweepTimer) { this.timers.clearInterval(this.sweepTimer); this.sweepTimer = null; }
    if (this.drainTimer) { this.timers.clearInterval(this.drainTimer); this.drainTimer = null; }
    for (const sess of this.qrSessions.values()) {
      this.timers.clearInterval(sess.timer);
      sess.secret = '';
    }
    this.qrSessions.clear();
    for (const rt of this.conns.values()) {
      for (const ctrl of rt.dispatches.values()) ctrl.abort();
      for (const update of rt.updates.values()) this.timers.clearTimeout(update.timer);
      for (const ask of rt.pendingAsks.values()) {
        this.timers.clearTimeout(ask.timer);
        ask.interrupt(); // MCP reattaches by ask_id after worker restart.
      }
      rt.pendingAsks.clear();
      try { rt.conn?.stop(); } catch { /* ignore */ }
      rt.conn = null;
    }
    if (this.callback) {
      await this.callback.close().catch(() => {});
      this.callback = null;
    }
    await Promise.allSettled([this.connectionsPersistChain, ...this.queuePersistChains.values(),
      ...this.historyPersistChains.values(), ...this.dedupePersistChains.values()]);
    await removeRuntimeDescriptor().catch(() => {});
    this.log.info('Plugin stopped.');
  }

  async #readSettings() {
    const out = { ...SETTING_DEFAULTS };
    const api = this.orca?.settings;
    if (!api) return out;
    const keys = Object.keys(SETTING_DEFAULTS);
    let all = null;
    try {
      const v = await api.get();
      if (v && typeof v === 'object') all = v.settings && typeof v.settings === 'object' ? v.settings : v;
    } catch { /* fall back to per-key reads */ }
    await Promise.all(keys.map(async (key) => {
      try {
        let v = all && Object.prototype.hasOwnProperty.call(all, key) ? all[key] : undefined;
        if (v === undefined) v = await api.get(key);
        if (v !== undefined && v !== null) out[key] = v;
      } catch (err) {
        this.log.warn(`Could not read setting ${key}; using default: ${formatError(err)}`);
      }
    }));
    return out;
  }

  #subscribeSettings() {
    const api = this.orca?.settings;
    if (!api || typeof api.onDidChange !== 'function') return;
    try {
      this.settingsSubscription = api.onDidChange(() => {
        this.reloadSettings('Orca settings changed').catch((err) => this.log.warn(`Could not reload settings: ${formatError(err)}`));
      });
    } catch (err) {
      this.log.warn(`Settings subscription unavailable: ${formatError(err)}`);
    }
  }

  async reloadSettings(reason = 'Settings reloaded', { reconnectOnGatewayChange = true } = {}) {
    const before = { ...this.settings };
    const raw = await this.#readSettings();
    const gwProblem = gatewayUrlProblem(raw.gatewayUrl);
    if (gwProblem) this.log.warn(`Invalid gatewayUrl (${gwProblem}). Using default gateway ${GATEWAY_DEFAULT}.`);
    this.settings = normalizeSettings(raw);
    for (const rt of this.conns.values()) rt.queue.concurrency = this.settings.queueConcurrency;
    if (before.queueConcurrency !== this.settings.queueConcurrency) {
      this.log.info(`${reason}: concurrency per connection ${before.queueConcurrency} → ${this.settings.queueConcurrency}`);
    } else {
      this.log.info(`${reason}: settings reloaded.`);
    }
    if (reconnectOnGatewayChange && before.gatewayUrl !== this.settings.gatewayUrl) {
      let reconnected = 0;
      for (const rt of this.conns.values()) {
        if (!rt.meta.hasSecret && !rt.secret) continue;
        this.disconnect(rt.meta.id);
        await this.connect(rt.meta.id).catch(() => {});
        reconnected += 1;
      }
      this.log.info(`Gateway changed. Reconnected ${reconnected} connections (${this.settings.gatewayUrl || GATEWAY_DEFAULT}).`);
    }
    this.#broadcastStatus();
    return { ...this.settings };
  }

  async #loadConnections() {
    let list = [];
    try {
      const saved = await this.orca.storage.get(K.CONNECTIONS);
      if (Array.isArray(saved)) list = saved;
    } catch (err) {
      this.log.error(`Could not read connections: ${formatError(err)}`);
    }
    let migrated = false;
    for (const meta of list) {
      if (!meta || typeof meta !== 'object' || !meta.id) continue;
      let secret = null;
      try { secret = await this.orca.secrets.get(K.SECRET_PREFIX + meta.id); } catch { /* Secret store unavailable */ }
      if (secret) this.#secretCache.set(meta.id, secret);
      if ('pairingCode' in meta) migrated = true;
      const rt = this.#newRuntime({
        meta: {
          ...meta,
          allowedUsers: normalizeAllowedUsers(meta.allowedUsers),
          seenPeople: normalizeSeenPeople(meta.seenPeople),
          allowedGroups: normalizeAllowedUsers(meta.allowedGroups),
          seenGroups: normalizeAllowedUsers(meta.seenGroups).slice(-20),
          hasSecret: Boolean(secret),
        },
        secret,
      });
      try {
        await this.#restoreQueue(rt);
      } catch {
        rt.queueUnavailable = true;
        rt.meta.detail = '无法读取本地队列，请检查存储后重启插件。';
        this.log.error(`[${rt.meta.name}] Could not restore queue. Original records kept and dispatch paused.`);
      }
      this.conns.set(meta.id, rt);
    }
    if (migrated) await this.#persistConnections();
  }

  #newRuntime({ meta, secret }) {
    // Legacy automation metadata is not needed for direct delivery. Never edit users' automations.
    for (const key of ['pairingCode', 'nativePrompts', 'approveAllMembers', 'approvalUsers',
      'automationId', 'automationOwned', 'hookId', 'webhookHint', 'hasWebhook', 'localRequest']) delete meta[key];
    meta.pairedOwner = Boolean(meta.ownerUserId) && meta.pairedOwner === true;
    const pairing = new Pairing(this.now);
    if (!meta.ownerUserId) pairing.issue();
    const rt = {
      pairing,
      intake: new Map(),
      meta,
      secret,
      conn: null,
      store: new QueueStore(this.orca.storage, K.QUEUE_PREFIX + meta.id, this.pendingRoot),
      queue: new Queue({
        connectionId: meta.id,
        concurrency: this.settings.queueConcurrency,
        now: this.now,
        persist: (items) => this.#persistQueue(meta.id, items),
      }),
      dedupe: new Map(),
      dedupeLoaded: false,
      dedupePromise: null,
      progressAt: new Map(),
      refusalAt: new Map(),
      pendingAsks: new Map(),
      asksByTask: new Map(),
      stopCards: new Map(),
      handledEvents: new Set(),
      chatSends: new Map(),
      hourSends: [],
      history: null,
      dispatches: new Map(),
      updates: new Map(),
      settling: new Set(),
    };
    return rt;
  }

  async #persistConnections() {
    const list = jsonSafe([...this.conns.values()].map((rt) => rt.meta));
    const previous = this.connectionsPersistChain;
    const next = previous.catch(() => {}).then(() => this.orca.storage.set(K.CONNECTIONS, list));
    this.connectionsPersistChain = next;
    try {
      await next;
    } finally {
      if (this.connectionsPersistChain === next) this.connectionsPersistChain = Promise.resolve();
    }
  }

  #enqueueStorageWrite(chains, chainKey, storageKey, value, canWrite = () => true, write) {
    const previous = chains.get(chainKey) ?? Promise.resolve();
    const next = previous.catch(() => {}).then(() => {
      if (!canWrite()) return;
      return write ? write(value) : this.orca.storage.set(storageKey, value);
    });
    chains.set(chainKey, next);
    next.then(() => {}, () => {}).then(() => {
      if (chains.get(chainKey) === next) chains.delete(chainKey);
    });
    return next;
  }

  async #persistQueue(connectionId, items) {
    const rt = this.conns.get(connectionId);
    if (!rt || rt.removing) return Promise.resolve();
    const snapshot = queueSnapshot(items);
    const next = this.#enqueueStorageWrite(
      this.queuePersistChains,
      connectionId,
      K.QUEUE_PREFIX + connectionId,
      snapshot,
      () => this.conns.get(connectionId) === rt && !rt.removing,
      (rows) => rt.store.write(rows),
    );
    next.catch((err) => this.log.warn(`Could not save local queue: ${formatError(err)}`));
    return next;
  }

  async #restoreQueue(rt) {
    const saved = await rt.store.read();
    const keep = saved.filter((item) => item?.connection_id === rt.meta.id && item.chat_key && item.request_id);
    rt.queue.restore(keep, { resume: true });
    for (const item of rt.queue.items) {
      const taskId = item.stream?.stopTaskId;
      if (taskId) rt.stopCards.set(taskId, { request_id: item.request_id, chatKey: item.chat_key });
      if (item.state === 'dispatched' && !item.dispatched_at) item.dispatched_at = this.now();
      if (item.waitingAsk?.askId && !item.delivery && !rt.pendingAsks.has(item.chat_key)) {
        this.#trackAsk(rt, item, item.waitingAsk);
      }
    }
    if (keep.length) this.log.info(`[${rt.meta.name}] Restored ${rt.queue.pendingCount} queued and ${rt.queue.inflightCount} in-flight requests.`);
  }

  async #startCallbackServer() {
    const port = this.settings.callbackPort;
    try {
      this.callback = await startCallbackServer({
        port,
        handler: {
          readRequest: (p) => this.onReadRequest(p),
          progress: (p) => this.onProgress(p),
          complete: (p) => this.onComplete(p),
          fail: (p) => this.onFail(p),
          ask: (p) => this.onAsk(p),
          sendFile: (p) => this.onSendFile(p),
        },
        log: this.log,
      });
    } catch (err) {
      this.log.error(`Could not start callback service on port ${port}): ${formatError(err)}. Choose another callbackPort or use 0 in settings.`);
      return;
    }
    try {
      await writeRuntimeDescriptor({ callbackUrl: this.callback.url, token: this.callback.token, version: PLUGIN_VERSION });
      this.log.info(`Callback service started: 127.0.0.1:${this.callback.port} (runtime.json updated)`);
    } catch (err) {
      this.log.error(`Could not write runtime.json: ${formatError(err)}`);
    }
  }

  async #installMcpBridge() {
    try {
      const r = await installMcpBridge(this.mcpSourcePath);
      this.mcpReady = true;
      this.log.info(`Stable MCP script ${r.written ? 'updated' : 'ready'}: ${r.path}`);
    } catch (err) {
      this.log.warn(`Could not copy MCP script to stable path: ${formatError(err)}.`);
    }
  }

  // Connection lifecycle

  async connect(connectionId) {
    const rt = this.conns.get(connectionId);
    if (!rt) throw new Error(`连接不存在：${connectionId}`);
    if (rt.rotating || rt.removing) return { ok: false, error: '连接正在更新，请稍后重试。' };
    if (rt.queueUnavailable) return { ok: false, error: rt.meta.detail };
    if (!rt.secret) {
      const secret = await this.orca.secrets.get(K.SECRET_PREFIX + connectionId).catch(() => null);
      rt.secret = secret || null;
    }
    if (!rt.secret) {
      this.log.error(`[${rt.meta.name}] Cannot connect. Update the missing Secret in connection settings.`);
      return { ok: false, error: '缺少 Secret' };
    }

    if (rt.rotating || rt.removing || this.stopped) return { ok: false, error: '连接正在更新或关闭。' };
    if (!rt.conn) rt.conn = this.#newConnection(rt, rt.secret);
    else rt.conn.update({ botId: rt.meta.botId, secret: rt.secret, label: rt.meta.name });
    rt.conn.start();
    return { ok: true };
  }

  #newConnection(rt, secret) {
    return new WeComConn({
      connectionId: rt.meta.id,
      botId: rt.meta.botId,
      secret,
      label: rt.meta.name,
      gateway: this.settings.gatewayUrl || GATEWAY_DEFAULT,
      onCallback: (kind, body, headers) => this.onCallback(rt, kind, body, headers),
      onApiError: (info) => { if (!rt.rotating) this.#recordApiError(rt, info); },
      onStatus: (status, detail) => {
        if (rt.rotating) {
          // Failed subscriptions emit OFFLINE immediately before AUTH_FAILED.
          if (this.stopped || (status !== CONN_STATUS.CONNECTING && status !== CONN_STATUS.OFFLINE)) rt.rotating(status);
          return;
        }
        this.#broadcastStatus();
        if (status === CONN_STATUS.AUTH_FAILED) {
          this.notify(`[${rt.meta.name}] WeCom authentication failed`, detail || 'Update the Secret in connection settings');
        }
        if (status === CONN_STATUS.ONLINE) {
          this.drain(rt).catch(() => {});
          this.#resumeDeliveries(rt, true);
        }
      },
      log: this.log,
      now: this.now,
      ...(this.SocketImpl ? { SocketImpl: this.SocketImpl } : {}),
    });
  }

  async updateSecret({ id, secret } = {}) {
    const rt = this.conns.get(id);
    if (!rt || rt.removing || this.stopped) return { ok: false, error: '连接不可用' };
    if (rt.rotating || rt.savingAccess) return { ok: false, error: '连接正在更新，请稍后重试。' };
    if (rt.queueUnavailable) return { ok: false, error: rt.meta.detail };
    secret = typeof secret === 'string' ? secret.trim() : '';
    if (!secret) return { ok: false, error: '请填写新的 Secret' };

    // WeCom allows one subscription per BotID. Promote the authenticated socket
    // directly and keep the previous credentials until the keychain accepts it.
    const previous = rt.conn;
    const reconnect = previous && !previous.stopped;
    const candidate = this.#newConnection(rt, secret);
    const authenticated = new Promise((resolve) => { rt.rotating = resolve; });
    const timer = this.timers.setTimeout(() => rt.rotating?.('timeout'), 12000);
    let saved = false;
    try {
      if (reconnect) previous.stop();
      rt.conn = candidate;
      candidate.start();
      this.#broadcastStatus();
      const status = await authenticated;
      if (!candidate.online || status !== CONN_STATUS.ONLINE || this.stopped) {
        return { ok: false, error: status === CONN_STATUS.AUTH_FAILED ?
          '新 Secret 验证失败，请检查是否属于当前 BotID。' : '未能连接企业微信，已保留原 Secret。' };
      }
      const result = await this.orca.secrets.set(K.SECRET_PREFIX + id, secret);
      if (result === false || result?.ok === false) throw new Error('storage unavailable');
      rt.secret = secret;
      this.#secretCache.set(id, secret);
      rt.meta.hasSecret = true;
      saved = true;
      return { ok: true };
    } catch {
      return { ok: false, error: '更新失败，请检查密钥库和网络连接。' };
    } finally {
      this.timers.clearTimeout(timer);
      rt.rotating = null;
      if (!saved || !previous || this.stopped) {
        candidate.stop();
        rt.conn = this.stopped ? null : previous;
        if (reconnect && !this.stopped) previous.start();
      } else if (candidate.online) {
        this.drain(rt).catch(() => {});
        this.#resumeDeliveries(rt, true);
      }
      this.#broadcastStatus();
    }
  }

  disconnect(connectionId) {
    const rt = this.conns.get(connectionId);
    if (!rt) return { ok: false, error: '连接不存在' };
    if (rt.rotating) return { ok: false, error: '正在更新 Secret，请稍后重试。' };
    rt.conn?.stop();
    rt.conn = null;
    this.#broadcastStatus();
    return { ok: true };
  }

  async #sendToChat(rt, chatKey, text, { item, checkpoint, guard } = {}) {
    const chatid = chatIdOf(chatKey);
    if (!chatid) return { ok: false, error: '会话无效' };
    const parts = splitText(text, { maxSegments: Infinity });
    const active = () => (!guard || guard()) && !this.stopped && !rt.removing && rt.conn?.online &&
      (!item || (rt.queue.byRequestId(item.request_id) === item && (!item.delivery || item.delivery === checkpoint)));
    for (let i = checkpoint?.segment || 0; i < parts.length; i++) {
      if (!active()) return { ok: false, error: '连接不在线或任务已结束' };
      const gate = await this.#waitSendSlot(rt, chatKey);
      if (!gate.ok) return gate;
      let ack;
      for (let attempt = 0; attempt < 3; ++attempt) {
        if (!active()) return { ok: false, error: '连接不在线或任务已结束' };
        ack = await rt.conn.sendMarkdown(chatid, parts[i]);
        if (ack?.ok || ack?.errcode === -2) break;
        if (attempt < 2) await this.sleepImpl(600);
      }
      if (!ack?.ok) {
        this.#recordApiError(rt, { cmd: 'aibot_send_msg', errcode: ack?.errcode ?? -1 });
        return { ok: false, error: '未收到企微送达确认' };
      }
      if (checkpoint) {
        checkpoint.segment = i + 1;
        if (i + 1 < parts.length) await rt.queue.save();
      }
    }
    return { ok: true };
  }

  #recordApiError(rt, info) {
    const entry = {
      at: this.now(),
      connectionIdMasked: rt?.meta?.id ? maskId(rt.meta.id, 4, 4) : '',
      cmd: /^aibot_[a-z_]{1,30}$/.test(info?.cmd ?? '') ? info.cmd : 'unknown',
      errcode: Number.isInteger(info?.errcode) ? info.errcode : null,
    };
    this.apiErrors.push(entry);
    if (this.apiErrors.length > 20) this.apiErrors.splice(0, this.apiErrors.length - 20);
  }

  /** Rate limit: 28 messages/minute per chat and approximately 950/hour per bot connection. */
  async #waitSendSlot(rt, chatKey) {
    const now = this.now();
    rt.hourSends = (rt.hourSends || []).filter((t) => now - t < 60 * 60 * 1000);
    if (rt.hourSends.length >= HOUR_SEND_LIMIT) {
      return { ok: false, error: '已达到企业微信每小时发送上限，请稍后再试' };
    }
    let sent = rt.chatSends.get(chatKey) || [];
    sent = sent.filter((t) => now - t < 60 * 1000);
    if (sent.length >= CHAT_SEND_LIMIT) {
      const wait = Math.max(0, 60 * 1000 - (now - sent[0])) + 50;
      if (wait > 0) await this.sleepImpl(wait);
      return this.#waitSendSlot(rt, chatKey);
    }
    sent.push(this.now());
    rt.chatSends.set(chatKey, sent);
    rt.hourSends.push(this.now());
    return { ok: true };
  }

  async #sendFileBuffer(rt, chatKey, buffer, rawName, item, guard) {
    if (!rt?.conn?.online) return { ok: false, error: '连接不在线' };
    if (buffer.length === 0) return { ok: false, error: '文件为空' };
    if (buffer.length > MAX_OUTBOUND_FILE_BYTES) return { ok: false, error: '文件超过 20MB 上限' };
    const name = sanitizeFileName(rawName, 'file');
    const sig = sniffFileType(buffer);
    let type = isImageName(name) || (sig && sig.mime.startsWith('image/')) ? 'image' : 'file';
    if (type === 'image' && buffer.length > MAX_IMAGE_BYTES) type = 'file';
    const gate = await this.#waitSendSlot(rt, chatKey);
    if (!gate.ok) return gate;
    try {
      if (guard && !guard()) return { ok: false, error: '任务已结束' };
      const uploaded = await rt.conn.uploadMedia(buffer, { type, filename: name });
      if (guard && !guard()) return { ok: false, error: '任务已结束' };
      if (item && rt.queue.byRequestId(item.request_id) !== item) return { ok: false, error: '任务已结束' };
      let r = await rt.conn.sendMedia(chatIdOf(chatKey), type, uploaded.media_id);
      if (!r?.ok && r?.errcode !== -2 && type === 'image') {
        // Fall back to a file if sending the image fails.
        const up2 = await rt.conn.uploadMedia(buffer, { type: 'file', filename: name });
        if (item && rt.queue.byRequestId(item.request_id) !== item) return { ok: false, error: '任务已结束' };
        r = await rt.conn.sendMedia(chatIdOf(chatKey), 'file', up2.media_id);
        type = 'file';
      }
      if (!r?.ok) {
        this.#recordApiError(rt, { cmd: 'aibot_send_msg', errcode: r?.errcode ?? -1, errmsg: r?.errmsg || 'send media failed' });
        return { ok: false, error: r?.errmsg || `errcode ${r?.errcode}` };
      }
      return { ok: true, type, name };
    } catch (err) {
      this.#recordApiError(rt, { cmd: 'aibot_upload_media', errcode: -1, errmsg: err?.message || 'upload failed' });
      return { ok: false, error: redact(err?.message || formatError(err)) };
    }
  }

  /**
   * Outbound file allowlist: inbound attachments and the designated outbox.
   * Use realpath checks to limit file disclosure through prompt injection or symlink traversal.
   */
  #outboxFor(item) {
    if (!item.localRequest) return this.outboxRoot;
    if (!/^req_[a-f0-9-]{36}$/.test(item.request_id)) throw new Error('无效的请求编号');
    return path.join(this.outboxRoot, item.request_id);
  }

  async #resolveAllowedOutboundPath(p, item) {
    const abs = path.resolve(p);
    const norm = (s) => (process.platform === 'win32' ? s.toLowerCase() : s);
    const inside = (root, target) => {
      const rel = path.relative(norm(root), norm(target));
      return rel && !path.isAbsolute(rel) && rel !== '..' && !rel.startsWith('..' + path.sep);
    };
    const isAttachment = item?.attachments?.some((a) => a.path && norm(path.resolve(a.path)) === norm(abs));
    const root = isAttachment ? this.attachmentsRoot : this.#outboxFor(item);
    const denied = { denied: true, error: '仅允许发送本次请求的附件或 outbox 目录内的文件' };
    if (!inside(root, abs)) return denied;
    // Legacy automations can still use a shared outbox, but never enter another
    // request's private directory, including through an old path on Windows.
    if (!isAttachment && !item.localRequest &&
        /^req_[a-f0-9-]{36}$/i.test(path.relative(root, abs).split(path.sep)[0])) return denied;
    try {
      const [real, base] = await Promise.all([fs.realpath(abs), fs.realpath(root)]);
      if (!inside(base, real) || norm(real) !== norm(path.join(base, path.relative(root, abs)))) return denied;
      if (!isAttachment && item.localRequest) {
        const outbox = await fs.realpath(this.outboxRoot);
        if (norm(base) !== norm(path.join(outbox, item.request_id))) return denied;
      }
      const stat = await fs.stat(real);
      if (!stat.isFile() || stat.nlink > 1) return { denied: true, error: '只允许发送普通文件' };
      if (stat.size > MAX_OUTBOUND_FILE_BYTES) return { error: '文件超过 20MB 上限' };
      if (stat.size === 0) return { error: '文件为空' };
      return { path: abs, real, size: stat.size, mtime: stat.mtimeMs };
    } catch { return { error: '文件不存在或无法读取' }; }
  }

  async #sendFileToChat(rt, item, filePath, nameHint, expected) {
    const p = String(filePath ?? '').trim();
    if (!p) return { ok: false, error: 'path is required' };
    const resolved = await this.#resolveAllowedOutboundPath(p, item);
    if (resolved.error) return { ok: false, error: resolved.error, permanent: true };
    const realPath = resolved.real;
    if (expected && (expected.real !== realPath || expected.size !== resolved.size || expected.mtime !== resolved.mtime)) {
      return { ok: false, error: '待发送的文件已变更', permanent: true };
    }
    let buffer;
    try { buffer = await fs.readFile(realPath); } catch (err) {
      return { ok: false, error: '读取文件失败', permanent: ['ENOENT', 'EISDIR', 'EACCES'].includes(err.code) };
    }
    this.activeOutboundPaths.add(realPath);
    try {
      return await this.#sendFileBuffer(rt, item.chat_key, buffer, nameHint || path.basename(realPath), item);
    } finally {
      this.activeOutboundPaths.delete(realPath);
    }
  }

  /** Remove the oldest inbound attachment directories when TTL or storage budgets are exceeded. */
  async cleanupAttachments({ ttlMs = ATTACHMENT_TTL_MS, maxBytes = ATTACHMENT_MAX_BYTES, now = this.now() } = {}) {
    const dirSize = async (dir) => {
      let total = 0;
      const entries = await fs.readdir(dir, { withFileTypes: true }).catch(() => []);
      for (const e of entries) {
        const p = path.join(dir, e.name);
        if (e.isDirectory()) total += await dirSize(p);
        else {
          const st = await fs.stat(p).catch(() => null);
          if (st?.isFile()) total += st.size;
        }
      }
      return total;
    };
    const connDirs = await fs.readdir(this.attachmentsRoot, { withFileTypes: true }).catch(() => []);
    const groups = [];
    for (const cd of connDirs) {
      if (!cd.isDirectory()) continue;
      const connPath = path.join(this.attachmentsRoot, cd.name);
      const subs = await fs.readdir(connPath, { withFileTypes: true }).catch(() => []);
      for (const sub of subs) {
        const p = path.join(connPath, sub.name);
        const st = await fs.stat(p).catch(() => null);
        if (!st) continue;
        const size = sub.isDirectory() ? await dirSize(p) : st.size;
        groups.push({ path: p, mtime: st.mtimeMs, size });
      }
    }
    const protectedAttachments = new Set(this.activeInboundDirs);
    const protectedOutboxes = new Set();
    const protectedFiles = new Set(this.activeOutboundPaths);
    for (const rt of this.conns.values()) {
      for (const item of rt.queue.items) {
        if (item.localRequest && /^req_[a-f0-9-]{36}$/.test(item.request_id)) protectedOutboxes.add(item.request_id);
        for (const file of item.delivery?.files ?? []) {
          protectedFiles.add(file.real);
          protectedFiles.add(file.path);
        }
        for (const attachment of Array.isArray(item.attachments) ? item.attachments : []) {
          if (attachment?.path) protectedAttachments.add(path.resolve(String(attachment.path)));
        }
      }
    }
    const isProtected = (dir) => {
      const root = path.resolve(dir);
      const prefix = root.endsWith(path.sep) ? root : root + path.sep;
      return [...protectedAttachments].some((file) => file === root || file.startsWith(prefix));
    };
    let removed = 0;
    const alive = [];
    for (const g of groups) {
      if (now - g.mtime > ttlMs && !isProtected(g.path)) {
        await fs.rm(g.path, { recursive: true, force: true }).catch(() => {});
        removed += 1;
      } else {
        alive.push(g);
      }
    }
    alive.sort((a, b) => a.mtime - b.mtime);
    let total = alive.reduce((n, g) => n + g.size, 0);
    for (const g of alive) {
      if (total <= maxBytes) break;
      if (isProtected(g.path)) continue;
      await fs.rm(g.path, { recursive: true, force: true }).catch(() => {});
      total -= g.size;
      removed += 1;
    }
    const outbox = [];
    const collect = async (dir, reserved = false) => {
      const entries = await fs.readdir(dir, { withFileTypes: true }).catch(() => []);
      for (const entry of entries) {
        const p = path.join(dir, entry.name);
        const st = await fs.stat(p).catch(() => null);
        if (!st) continue;
        if (entry.isDirectory()) {
          const keep = reserved || (dir === this.outboxRoot && protectedOutboxes.has(entry.name));
          await collect(p, keep);
          if (!keep && dir === this.outboxRoot && /^req_[a-f0-9-]{36}$/.test(entry.name)) {
            await fs.rmdir(p).catch(() => {}); // Empty directories left after an earlier cleanup.
          }
        } else if (st.isFile()) {
          if (reserved) protectedFiles.add(p);
          outbox.push({ path: p, mtime: st.mtimeMs, size: st.size });
        }
      }
    };
    await collect(this.outboxRoot);
    let outboxBytes = outbox.reduce((n, e) => n + e.size, 0);
    const keep = [];
    for (const entry of outbox) {
      if (protectedFiles.has(entry.path)) keep.push(entry);
      else if (now - entry.mtime > OUTBOX_TTL_MS) {
        await fs.rm(entry.path, { force: true }).catch(() => {});
        outboxBytes -= entry.size;
        removed += 1;
      } else keep.push(entry);
    }
    keep.sort((a, b) => a.mtime - b.mtime);
    for (const entry of keep) {
      if (outboxBytes <= OUTBOX_MAX_BYTES) break;
      if (protectedFiles.has(entry.path)) continue;
      await fs.rm(entry.path, { force: true }).catch(() => {});
      outboxBytes -= entry.size;
      removed += 1;
    }
    return { removed, remainingBytes: total, outboxBytes };
  }

  // Inbound messages

  async #listBotsCached(force = false) {
    if (!force && this.botsCache.bots && this.now() - this.botsCache.at < 15000) {
      return this.botsCache.bots;
    }
    if (!this.botRefresh) {
      this.botRefresh = this.cliApi.listBots(this.cliPath).then((bots) => {
        this.botsCache = { at: this.now(), bots };
        return bots;
      }).finally(() => { this.botRefresh = null; });
    }
    return this.botRefresh;
  }

  #recordSeen(rt, sender, chatKey) {
    if (!sender.id) return;
    const list = Array.isArray(rt.meta.seenPeople) ? rt.meta.seenPeople : [];
    const existing = list.find((p) => p.id === sender.id);
    let changed = false;
    if (chatTypeOf(chatKey) === 'group' && !rt.meta.seenGroups.includes(chatIdOf(chatKey))) {
      rt.meta.seenGroups = [...rt.meta.seenGroups, chatIdOf(chatKey)].slice(-20);
      changed = true;
    }
    if (existing) {
      if (sender.name && sender.name !== existing.name) { existing.name = sender.name; changed = true; }
      existing.lastSeen = this.now();
    } else {
      list.push({ id: sender.id, name: sender.name || '', lastSeen: this.now() });
      while (list.length > MAX_SEEN_PEOPLE) list.shift();
      changed = true;
    }
    rt.meta.seenPeople = list;
    if (changed) {
      this.#persistConnections().catch(() => {});
    }
  }

  async #notice(rt, reqId, key, text) {
    const at = this.now();
    if (at - (rt.refusalAt.get(key) ?? -Infinity) < REFUSAL_THROTTLE_MS) return;
    rt.refusalAt.set(key, at);
    const ack = await this.#respondPlain(rt, reqId, text).catch(() => null);
    if (!ack?.ok && rt.refusalAt.get(key) === at) rt.refusalAt.delete(key);
  }

  async #pair(rt, sender, code, reqId) {
    if (rt.savingAccess || (rt.meta.ownerUserId && (rt.meta.pairedOwner || sender.id !== rt.meta.ownerUserId))) {
      return this.#respondPlain(rt, reqId, '已绑定或正在绑定，请在 Orca 连接面板中管理所有者。');
    }
    if (!rt.pairing.verify(sender.id, code)) {
      this.#broadcastStatus();
      return this.#respondPlain(rt, reqId, '配对码无效、已过期或尝试次数过多，请在 Orca 中查看。');
    }
    const previous = { ...rt.meta };
    rt.savingAccess = true;
    rt.meta.ownerUserId = sender.id;
    rt.meta.ownerName = sender.name || sender.id;
    rt.meta.pairedOwner = true;
    let result;
    try {
      await this.#persistConnections();
      this.log.info(`[${rt.meta.name}] Owner linked by private pairing.`);
      result = '已绑定为所有者。现在可以在这里提问，或在群里 @ 我。工具授权请在 Orca 中确认。';
    } catch {
      rt.meta = previous;
      rt.pairing.issue();
      result = '保存配对失败，请在 Orca 中查看新配对码并重试。';
    } finally {
      rt.savingAccess = false;
      this.#broadcastStatus();
    }
    return this.#respondPlain(rt, reqId, result);
  }

  async onCallback(rt, kind, body, headers) {
    if (this.stopped || rt.removing || !body) return;
    const sender = senderOf(body);
    const actualBot = String(body.aibotid ?? '').trim();
    if (actualBot && actualBot !== rt.meta.botId) return;
    if (sender.id === rt.meta.botId || body.from?.is_bot || body.from?.type === 'bot') return;
    if (kind === 'event') return this.onEvent(rt, body, headers);
    const key = chatKeyOf(body);
    if (!sender.id || !key || sender.id.length > 256 || chatIdOf(key).length > 256) return;
    // Serialize intake per conversation so a slow attachment cannot be overtaken by later text.
    const prev = rt.intake.get(key) ?? Promise.resolve();
    const run = prev.catch(() => {}).then(() => this.#intakeMessage(rt, body, headers));
    rt.intake.set(key, run);
    try { return await run; } finally {
      if (rt.intake.get(key) === run) rt.intake.delete(key);
    }
  }

  async #saveIncoming(rt, incoming) {
    if (!/^c_[a-f0-9-]{36}$/.test(rt.meta.id)) throw new Error('连接编号无效');
    const dir = path.join(this.attachmentsRoot, rt.meta.id, newTaskId('in'));
    this.activeInboundDirs.add(dir);
    try {
      return await saveInboundAttachments(incoming, dir, { fetchImpl: this.fetchImpl });
    } finally {
      this.activeInboundDirs.delete(dir);
    }
  }

  async #replyAttachments(rt, item, incoming, reqId, allowed) {
    const active = () => item && !this.stopped && !rt.removing && !rt.savingAccess && !item.delivery &&
      rt.queue.byRequestId(item.request_id) === item && allowed();
    if (!active()) return;
    if (reqId) rt.conn?.respondStream(reqId, 'stream-' + reqId, '正在读取回答中的附件…', false).catch(() => {});
    const saved = await this.#saveIncoming(rt, incoming).catch(() => null);
    if (!active() || !saved || saved.notice || saved.files.length !== incoming.length) {
      await this.#respondPlain(rt, reqId, !active() ? '问题或权限已变化，附件未提交。' :
        '附件未完整保存，本次回答未提交。' + (saved?.notice ?? '请重试。'));
      return;
    }
    item.attachments = [...(item.attachments ?? []), ...saved.files];
    rt.queue.save().catch(() => {});
    return saved.files;
  }

  async #intakeMessage(rt, body, headers) {
    if (rt.removing || this.stopped) return;
    const reqId = callbackReqId(headers);
    const msgid = String(body?.msgid ?? body?.msg_id ?? '').trim();
    const chatKey = chatKeyOf(body);

    if (!chatKey) {
      this.log.warn(`[${rt.meta.name}] Ignoring message with missing chatid or userid.`);
      return;
    }

    const owner = checkGroupOwnership({ chatKey, body, botId: rt.meta.botId });
    if (owner === 'mismatch') {
      this.log.info(`[${rt.meta.name}] Ignoring group message with aibotid=${maskId(body?.aibotid)} belonging to another connection.`);
      return;
    }
    if (owner === 'missing') {
      this.log.warn(`[${rt.meta.name}] Group message has no aibotid. Allowing in compatibility mode.`);
    }

    if (!(await this.#seenOnce(rt, msgid))) {
      this.log.info(`[${rt.meta.name}] Ignored duplicate message (msgid=${maskId(msgid, 6, 4)}).`);
      return;
    }

    const sender = senderOf(body);
    const msgtype = msgTypeOf(body);
    const rawText = textOf(body) || (msgtype === 'voice' ? String(body?.voice?.content ?? '') : '');
    const privateChat = chatTypeOf(chatKey) === 'single';
    const pairingText = privateChat ? rawText.trim() : stripGroupMention(rawText.trim()).trim();
    if (msgtype === 'text' && /^pair(?:\s+\d+)?$/i.test(pairingText)) {
      const match = /^pair\s+(\d{6})$/i.exec(pairingText);
      if (!privateChat || body.chattype !== 'single') {
        // A code pasted into a group is no longer private. Revoke it before replying.
        if (match && match[1] === rt.pairing.snapshot().pairingCode) {
          if (!rt.pairing.issue()) rt.pairing.invalidate();
          this.#broadcastStatus();
        }
        return this.#respondPlain(rt, reqId, '请勿公开配对码。请查看 Orca 面板中的最新指令，私聊机器人配对。');
      }
      if (!match) return this.#respondPlain(rt, reqId, '请私聊发送 pair 和六位配对码，中间用空格分隔。');
      return this.#pair(rt, sender, match[1], reqId);
    }
    if (rt.savingAccess) return this.#respondPlain(rt, reqId, '连接设置正在保存，请稍后重试。');
    this.#recordSeen(rt, sender, chatKey);
    const key = JSON.stringify([chatKey, sender.id]);
    if (!rt.meta.ownerUserId) {
      if (privateChat) await this.#notice(rt, reqId, 'unpaired:' + key, '尚未绑定所有者。请在 Orca 连接面板查看配对码，私聊发送 pair 和六位配对码。');
      return;
    }
    if (!canAsk(rt.meta, sender.id, chatKey)) {
      await this.#notice(rt, reqId, 'denied:' + key, '你不在这个机器人允许提问的名单内。请让所有者把你加入「谁可以提问」。');
      return;
    }
    let paused = false;
    try {
      const bots = await this.#listBotsCached();
      paused = Boolean(bots.find((b) => b.id === rt.meta.orcaBotId)?.paused);
    } catch { /* Bot status may be unavailable. Local access checks still apply. */ }
    if (this.stopped || rt.removing || rt.savingAccess || !canAsk(rt.meta, sender.id, chatKey)) return;
    if (paused) {
      return this.#notice(rt, reqId, 'paused:' + key, `Orca Bot「${rt.meta.orcaBotName}」当前已暂停，请先恢复后再提问。`);
    }

    const parts = msgtype === 'text' ? { kind: 'text', text: textOf(body), items: [] } : mediaPartsOf(body);
    const quote = body.quote?.msgtype === 'text' ? { text: textOf(body.quote) } : mediaPartsOf(body.quote);
    const incoming = [...(parts?.items ?? []), ...(quote?.items ?? []).map((item) => ({ ...item, quoted: true }))];
    const replyText = privateChat ? parts?.text ?? '' : stripGroupMention(parts?.text ?? '');
    const pendingAsk = rt.pendingAsks.get(chatKey);
    // Never forward a stale action from a pre-upgrade permission card as a fresh instruction.
    if (/^(?:审批|拒绝|允许|回答|填写|附件|跳过|重答|留空)\s+[0-9a-f]{8}(?:\s|$)/i.test(replyText.trim())) {
      return this.#respondPlain(rt, reqId, '旧版操作已失效。请在 Orca 中查看对应任务。');
    }

    if (pendingAsk && this.#canAnswerAsk(rt, pendingAsk, sender.id)) {
      const reply = replyText.trim();
      if (!reply && !incoming.length) return this.#respondPlain(rt, reqId, '请回复当前问题的答案或附件。');
      const parsed = !reply ? { answer: '已随回答附上文件。' } :
        pendingAsk.multi ? parseMultiReply(reply, pendingAsk.options) : parseAskReply(reply, pendingAsk.options);
      if (!parsed) return this.#respondPlain(rt, reqId, '请回复有效序号，多项用逗号分隔，例如 1,3。');
      if (incoming.length) {
        const item = rt.queue.byRequestId(pendingAsk.request_id);
        const files = await this.#replyAttachments(rt, item, incoming, reqId,
          () => this.#canAnswerAsk(rt, pendingAsk, sender.id));
        if (!files) return;
        parsed.attachments = files;
      }
      this.#settleAsk(rt, chatKey, pendingAsk, parsed);
      await this.#respondPlain(rt, reqId, '已收到，正在继续处理…');
      return;
    }

    if (!parts || parts.kind === 'unsupported') return this.#respondPlain(rt, reqId, TEXT_ONLY_REPLY);
    const context = [];
    if (quote?.text?.trim()) context.push({ kind: 'quote', text: quote.text.trim() });
    let text = privateChat ? parts.text : stripGroupMention(parts.text.trim());
    if (!privateChat && /^@\S+$/.test(text.trim())) text = '';
    let attachments = [];
    const streamId = reqId ? newTaskId('stream') : '';
    const startedAt = this.now();
    const finishEarly = async (message) => {
      const sent = reqId && await rt.conn?.respondStream(reqId, streamId, message, true);
      if (!sent?.ok) await this.#sendToChat(rt, chatKey, message);
    };
    if (incoming.length) {
      // A download can take longer than the callback window. WeCom permits adding
      // the one template card in a later update of this same stream.
      if (reqId) rt.conn?.respondStream(reqId, streamId, '已收到，正在读取附件…', false).catch(() => {});
      const saved = await this.#saveIncoming(rt, incoming).catch(() => null);
      if (!saved) return finishEarly('无法保存附件，请检查本机文件空间后重试。');
      if (this.stopped || rt.removing) return;
      if (!canAsk(rt.meta, sender.id, chatKey)) return finishEarly('提问授权已变更，本次请求已取消。');
      if (!saved.files.length && !text.trim() && !context.length) return finishEarly(saved.notice || '没有可读取的附件。');
      if (saved.notice) await this.#sendToChat(rt, chatKey, saved.notice);
      attachments = saved.files;
      if (saved.notice && attachments.length < incoming.length) {
        context.push({ kind: 'attachment_notice', text: saved.notice });
      }
    }
    if (!privateChat && !text.trim() && attachments.length === 0 && parts.text.trim().startsWith('@')) {
      text = context.length ? '请针对我引用的消息作答。' : '我在群里 @ 了你，请简短询问需要什么帮助。';
    }
    if (!text.trim() && attachments.length === 0) {
      return finishEarly('消息内容为空，请发送要处理的问题。');
    }

    const { item, position, waitForSlot } = rt.queue.enqueue({
      text: text.trim() || '请查看这条消息中的附件。',
      chatKey,
      chatType: chatTypeOf(chatKey),
      senderId: sender.id,
      senderName: sender.name,
      msgid,
      reqId,
      msgtype,
      attachments,
      context,
    });
    item.bot_label = rt.meta.orcaBotName || rt.meta.name;
    // queue.enqueue already starts asynchronous persistence. Avoid an additional blocking write.

    this.log.info(`[${rt.meta.name}] Queued ${item.request_id.slice(0, 12)}… · ${item.chat_type} · queue ${position}${attachments.length ? ` · attachments ${attachments.length}` : ''}`);

    // Dispatch immediately while the stream acknowledgement is in flight to reduce latency.
    if (reqId) {
      const receipt = receiptText(position, waitForSlot);
      const stopTaskId = newTaskId('stop');
      const stream = { reqId, streamId, supported: null, startedAt, ack: null, stopTaskId };
      item.stream = stream;
      rt.stopCards.set(stopTaskId, { request_id: item.request_id, chatKey });
      if (rt.stopCards.size > 200) rt.stopCards.delete(rt.stopCards.keys().next().value);
      const stopCard = buildStopCard({ taskId: stopTaskId, name: rt.meta.orcaBotName || rt.meta.name });
      stream.ack = (async () => {
        let ack = await rt.conn?.respondStreamWithCard(reqId, streamId, receipt, false, stopCard);
        const cardDelivered = Boolean(ack?.ok);
        const current = () => !this.stopped && !rt.removing && rt.queue.byRequestId(item.request_id) === item && !item.delivery;
        if (!ack?.ok && current()) {
          ack = await rt.conn?.respondStream(reqId, streamId, receipt, false);
        }
        if (ack?.ok) {
          stream.supported = true;
        } else {
          stream.supported = false;
          if (current()) await this.#respondPlain(rt, reqId, receipt);
        }
        if (!cardDelivered && rt.conn?.online && current()) {
          // Older gateways lack stream_with_template_card. Send the stop card separately.
          await rt.conn.sendTemplateCard(chatIdOf(chatKey), stopCard).catch(() => {});
        }
      })().catch(() => { stream.supported = false; });
    }

    this.#broadcastStatus();
    this.drain(rt).catch((err) => this.log.error(`[${rt.meta.name}] Dispatch failed: ${formatError(err)}`));
  }

  async #respondPlain(rt, reqId, text) {
    if (!reqId) return { ok: false };
    return (await rt.conn?.respond(reqId, text)) ?? { ok: false };
  }

  async onEvent(rt, body, headers) {
    const evType = String(body?.event?.eventtype ?? body?.eventtype ?? '').toLowerCase();
    if (evType === 'template_card_event') {
      return this.#handleTemplateCardEvent(rt, body, headers);
    }
    if (evType !== 'enter_chat') return;
    const welcome = String(this.settings.groupWelcome ?? '').trim();
    if (!welcome) return;
    const reqId = callbackReqId(headers);
    if (!reqId) return;
    const r = await rt.conn?.respondWelcome(reqId, welcome);
    if (r && !r.ok) this.log.warn(`[${rt.meta.name}] Could not send welcome message: ${r.errcode ?? 'unknown'}`);
  }

  async #handleTemplateCardEvent(rt, body, headers) {
    const reqId = callbackReqId(headers);
    const ev = body?.event?.template_card_event ?? body?.template_card_event ?? {};
    const eventKey = String(ev.event_key ?? body?.event?.event_key ?? '').trim();
    const taskId = String(ev.task_id ?? body?.event?.task_id ?? '').trim();
    const sender = senderOf(body);
    if (!reqId || !sender.id || !taskId || taskId.length > 128) return;
    const eventId = JSON.stringify([sender.id, taskId, body.msgid || reqId]);
    if (rt.handledEvents.has(eventId)) return;
    rt.handledEvents.add(eventId);
    if (rt.handledEvents.size > 512) rt.handledEvents.delete(rt.handledEvents.values().next().value);
    const update = (title, desc, privateOnly = true) => rt.conn?.updateTemplateCard(
      reqId, buildResultCard({ taskId, title, desc }), privateOnly ? [sender.id] : undefined,
    );
    const entry = rt.asksByTask.get(taskId);
    const stop = rt.stopCards.get(taskId);
    const chatKey = entry?.chatKey ?? stop?.chatKey;
    if (!chatKey) return update('已失效', '该操作已过期');
    if (rt.savingAccess || (entry ? !this.#canAnswerAsk(rt, entry.ask, sender.id) : !isAllowedSender(rt.meta, sender.id))) {
      return update('无权限', entry ? '只有本次提问的发起人可以回答' : '只有所有者或单独邀请的成员可以操作');
    }
    // Some gateways omit place fields on card events. Never accept a conflicting place.
    if ((chatTypeOf(chatKey) === 'single' && chatIdOf(chatKey) !== sender.id) ||
        ((body.chattype || body.chatid) && chatKeyOf(body) !== chatKey)) {
      return update('无效操作', '卡片来自其他会话');
    }

    if (entry) {
      const { ask } = entry;
      if (ask !== rt.pendingAsks.get(chatKey)) return update('已失效', '该问题已结束');
      const indices = cardChoices(body, eventKey, { count: ask.options.length, vote: ask.multi, multi: ask.multi });
      if (!indices) {
        if (ask.multi) {
          await update('未收到勾选项', '请按选项顺序回复序号，多项用逗号分隔。');
          const list = ask.options.map((label, i) => (i + 1) + '. ' + label);
          return this.#sendToChat(rt, chatKey, [...list, '请回复序号，多项用逗号分隔。'].join('\n'),
            { item: rt.queue.byRequestId(ask.request_id), guard: () => rt.pendingAsks.get(chatKey) === ask });
        }
        return update('无效操作', '该选项不存在');
      }
      const parsed = ask.multi ? multiReply(ask.options, indices) :
        { answer: ask.options[indices[0]], optionIndex: indices[0] };
      this.#settleAsk(rt, chatKey, ask, parsed);
      return update('已回复', '选择：' + parsed.answer, false);
    }
    if (eventKey !== 'stop') return update('无效操作', '该操作不可用');
    const stopping = this.#stopRequest(rt, stop.request_id);
    if (!stopping) return update('已结束', '该任务已经结束');
    const { title, detail } = await stopping;
    return update(title, detail, false);
  }

  #stopRequest(rt, requestId) {
    const item = rt.queue.byRequestId(requestId);
    if (!item) return false;
    rt.queue.remove(requestId);
    this.#cancelPendingAskForRequest(rt, requestId, '任务已停止');
    this.#clearStopCard(rt, item);
    this.#rememberTombstone(requestId);
    rt.progressAt.delete(requestId);
    this.log.info(`[${rt.meta.name}] Stopped receiving replies for ${requestId.slice(0, 12)}…`);
    this.#broadcastStatus();
    rt.dispatches.get(requestId)?.abort();
    const stopping = this.#stopOutcome(item);
    stopping.then(({ text }) => this.#replyFinal(rt, item, text)).catch(() => {});
    this.drain(rt).catch(() => {});
    return stopping;
  }

  async #stopOutcome(item) {
    if (item.state === 'pending') return { title: '已取消', detail: '已从队列移除', text: '⏹ 已取消本次排队任务。' };
    if (item.delivery) return { title: '已停止发送', detail: '不再重试本次答复', text: '⏹ 已停止发送本次答复。' };
    return { title: '已停止接收', detail: '如需中断任务，请在 Orca 中停止', text: '⏹ 已停止接收本次回复。后台任务可能仍在执行，如需中断请在 Orca 中停止。' };
  }

  async #seenOnce(rt, msgid) {
    if (!msgid) return true;
    await this.loadDedupe(rt);
    if (rt.dedupe.has(msgid)) return false;
    rt.dedupe.set(msgid, this.now());
    // Persist off the hot path. A crash may lose the most recent unflushed deduplication entries.
    const t = this.now();
    for (const [key, ts] of rt.dedupe) if (t - ts > DEDUPE_RETENTION_MS) rt.dedupe.delete(key);
    while (rt.dedupe.size > MAX_DEDUPE_ENTRIES) rt.dedupe.delete(rt.dedupe.keys().next().value);
    const rows = recentEntries([...rt.dedupe.entries()]);
    this.#enqueueStorageWrite(
      this.dedupePersistChains,
      rt.meta.id,
      K.DEDUPE_PREFIX + rt.meta.id,
      rows,
      () => this.conns.has(rt.meta.id) && !rt.removing,
    ).catch((err) => {
      this.log.warn(`[${rt.meta.name}] Could not persist deduplication table: ${formatError(err)}`);
    });
    return true;
  }

  async loadDedupe(rt) {
    if (rt.dedupeLoaded) return true;
    if (!rt.dedupePromise) {
      rt.dedupePromise = (async () => {
        try {
          const rows = await this.orca.storage.get(K.DEDUPE_PREFIX + rt.meta.id);
          if (Array.isArray(rows)) {
            for (const row of rows) {
              if (Array.isArray(row) && typeof row[0] === 'string' && Number.isFinite(row[1])) {
                if (this.now() - row[1] <= DEDUPE_RETENTION_MS) rt.dedupe.set(row[0], row[1]);
              }
            }
          }
        } catch { /* ignore */ }
        rt.dedupeLoaded = true;
      })();
    }
    await rt.dedupePromise;
    return true;
  }

  // Dispatch

  async drain(rt) {
    if (this.stopped || rt.removing || rt.savingAccess) return;
    if (!rt.conn?.online) return;
    rt.queue.concurrency = this.settings.queueConcurrency;
    await this.loadDedupe(rt);
    const items = rt.queue.takeDispatchable(undefined, rt.queue.activeChatKeys());
    for (const item of items) {
      this.dispatchOne(rt, item.request_id).catch((err) => {
        this.log.error(`[${rt.meta.name}] Dispatch ${item.request_id.slice(0, 12)}… failed: ${formatError(err)}`);
        this.finishItem(rt, item.request_id, { notifyText: '⚠️ 无法把消息交给 Orca Bot，请在连接面板查看日志。' });
      });
    }
  }

  async dispatchOne(rt, requestId) {
    const item = rt.queue.byRequestId(requestId);
    if (!item || item.state !== 'pending') return;
    if (!canAsk(rt.meta, item.sender_id, item.chat_key)) {
      await this.finishItem(rt, requestId, { notifyText: '提问授权已变更，本次排队任务已取消。' });
      return;
    }
    item.localRequest = true;
    rt.queue.markDispatching(requestId);
    item.bot_label = item.bot_label || rt.meta.orcaBotName || rt.meta.name;
    await rt.queue.lastSave;
    if (this.stopped || rt.removing || rt.queue.byRequestId(requestId) !== item) return;
    const dispatch = new AbortController();
    rt.dispatches.set(requestId, dispatch);
    let error;
    try {
      await this.cliApi.sendHandoff(this.cliPath, rt.meta.orcaBotId, requestId, { signal: dispatch.signal });
    } catch (err) {
      error = err;
    } finally {
      rt.dispatches.delete(requestId);
    }
    if (this.stopped || rt.removing || rt.queue.byRequestId(requestId) !== item || item.delivery) return;
    // A callback can beat the CLI receipt. Never replay a possibly accepted handoff.
    if (error && !error.uncertain && !item.readLocally) {
      this.log.error(`[${rt.meta.name}] Orca Bot dispatch failed: ${formatError(error)}`);
      await this.finishItem(rt, requestId, { notifyText: '⚠️ 无法派发给 Orca Bot，请检查 Orca 版本、连接和 Bot 状态。' });
      return;
    }
    rt.queue.markDispatched(requestId);
    if (error && !item.readLocally) {
      this.log.warn(`[${rt.meta.name}] Orca receipt missing. Waiting for Bot callback without retrying the handoff.`);
    } else {
      this.log.info(`[${rt.meta.name}] Dispatched to Orca Bot '${rt.meta.orcaBotName || '—'}'`);
    }
    this.#broadcastStatus();
  }

  async finishItem(rt, requestId, { notifyText = '', logText = '' } = {}) {
    const item = rt.queue.byRequestId(requestId);
    if (!item) return;
    rt.queue.remove(requestId);
    this.#clearStopCard(rt, item);
    this.#cancelPendingAskForRequest(rt, requestId, '请求已结束');
    if (logText) this.log.info(`[${rt.meta.name}] ${logText}`);
    this.#rememberTombstone(requestId);
    rt.progressAt.delete(requestId);
    if (notifyText) await this.#replyFinal(rt, item, notifyText);
    this.#broadcastStatus();
    this.drain(rt).catch(() => {});
  }

  // Conversation history

  async #historyTable(rt) {
    if (rt.history instanceof Map) return rt.history;
    rt.historyLoading ??= this.#loadHistory(rt);
    return rt.historyLoading;
  }

  async #loadHistory(rt) {
    const table = new Map();
    try {
      const saved = await this.orca.storage.get(K.HISTORY_PREFIX + rt.meta.id);
      if (saved && typeof saved === 'object' && !Array.isArray(saved)) {
        for (const [chatKey, rounds] of Object.entries(saved)) table.set(chatKey, normalizeRounds(rounds));
      }
    } catch (err) {
      this.log.warn(`[${rt.meta.name}] Could not read conversation history: ${formatError(err)}`);
    }
    rt.history = table;
    return table;
  }

  async appendHistoryFor(rt, chatKey, round) {
    return this.#appendHistory(rt, chatKey, round);
  }

  async historyPayloadFor(rt, chatKey) {
    return this.#historyFor(rt, chatKey);
  }

  async #historyFor(rt, chatKey) {
    const table = await this.#historyTable(rt);
    return buildHistory(table.get(chatKey) ?? []);
  }

  async #appendHistory(rt, chatKey, { user = '', assistant = '', at } = {}) {
    if (!rt || rt.removing || !this.conns.has(rt.meta.id) || !chatKey) return;
    if (!user && !assistant) return;
    const table = await this.#historyTable(rt);
    const rounds = appendRound(table.get(chatKey) ?? [], { user, assistant, at: at || isoNow(this.now()) });
    table.delete(chatKey);
    table.set(chatKey, rounds);
    // Retain only the 200 most recently active chats to bound the history table.
    if (table.size > 200) {
      for (const key of table.keys()) {
        if (table.size <= 200) break;
        table.delete(key);
      }
    }
    // Persist off the callback hot path after updating the in-memory history.
    this.#enqueueStorageWrite(
      this.historyPersistChains,
      rt.meta.id,
      K.HISTORY_PREFIX + rt.meta.id,
      jsonSafe(Object.fromEntries(recentEntries([...table.entries()]))),
      () => this.conns.has(rt.meta.id) && !rt.removing,
    ).catch((err) => {
      this.log.warn(`[${rt.meta.name}] Could not save conversation history: ${formatError(err)}`);
    });
  }

  #claimSettlement(rt, requestId) {
    if (!rt || !requestId || rt.settling.has(requestId)) return false;
    rt.settling.add(requestId);
    return true;
  }

  #releaseSettlement(rt, requestId) {
    rt?.settling?.delete(requestId);
  }

  #itemByRequestId(requestId) {
    for (const rt of this.conns.values()) {
      const item = rt.queue.byRequestId(requestId);
      if (item) return { rt, item };
    }
    return null;
  }

  // MCP callbacks

  #rememberTombstone(requestId, ttlMs = TOMBSTONE_TTL_MS) {
    if (!requestId) return;
    this.tombstones.set(requestId, this.now() + ttlMs);
  }

  #isTombstoned(requestId) {
    const exp = this.tombstones.get(requestId);
    if (exp === undefined) return false;
    if (exp > this.now()) return true;
    this.tombstones.delete(requestId);
    return false;
  }

  async onReadRequest({ request_id }) {
    if (request_id?.startsWith('req_test_') && this.#isTombstoned(request_id)) {
      return { ok: true, extra: { test: true, closed: true } };
    }
    const hit = this.#itemByRequestId(request_id);
    if (!hit || this.stopped) return { ...UNKNOWN_REQUEST };
    const { item, rt } = hit;
    const allowed = () => !rt.removing && !rt.savingAccess && !item.delivery &&
      rt.queue.byRequestId(request_id) === item && ['dispatching', 'dispatched'].includes(item.state) &&
      canAsk(rt.meta, item.sender_id, item.chat_key);
    if (!allowed()) return { ...UNKNOWN_REQUEST };
    const outbox = this.#outboxFor(item);
    const history = await this.#historyFor(rt, item.chat_key);
    await fs.mkdir(outbox, { recursive: true, mode: 0o700 });
    if (!allowed()) return { ...UNKNOWN_REQUEST };
    if (item.localRequest && !item.readLocally) {
      item.readLocally = true;
      item.lastActivityAt = this.now();
      rt.queue.save().catch(() => {});
    }
    return { ok: true, extra: { ...buildDispatchPayload(item, history), outbox } };
  }

  async onProgress({ request_id, text, stage }) {
    const hit = this.#itemByRequestId(request_id);
    if (!hit) {
      if (this.#isTombstoned(request_id)) return { ok: true, extra: { duplicate: true, pushed: false } };
      return { ...UNKNOWN_REQUEST };
    }
    const { rt, item } = hit;
    if (String(text ?? '').trim()) item.lastActivityAt = this.now();
    if (!this.settings.pushProgress || item.delivery || rt.settling.has(request_id)) {
      return { ok: true, extra: { pushed: false } };
    }
    const label = stage ? `[${String(stage).slice(0, 40)}] ` : '';
    const line = (label + String(text ?? '').trim().slice(0, 3200)).trim();
    const update = rt.updates.get(request_id) ?? { steps: [] };
    if (!line || line === update.steps.at(-1)) return { ok: true, extra: { pushed: false, duplicate: true } };
    update.steps.push(line);
    if (update.steps.length > 20) update.steps.shift();
    rt.updates.set(request_id, update);
    return this.#flushProgress(rt, item, update);
  }

  async #flushProgress(rt, item, update) {
    const id = item.request_id, stream = item.stream;
    const active = () => !this.stopped && !rt.removing && rt.updates.get(id) === update &&
      rt.queue.byRequestId(id) === item && !item.delivery && this.settings.pushProgress;
    if (stream?.ack) await stream.ack;
    if (!active()) return { ok: true, extra: { pushed: false } };
    const time = this.now();
    const useStream = stream?.supported && stream.reqId && time - stream.startedAt < STREAM_SAFE_MS;
    const elapsed = Math.round(Math.max(0, time - (stream?.startedAt ?? item.enqueued_at)) / 1000);
    const delay = (rt.progressAt.get(id) ?? -Infinity) +
      (useStream ? PROGRESS_THROTTLE_STREAM_MS : PROGRESS_THROTTLE_MS) - time;
    if (delay > 0) {
      // Coalesce bursts without losing the last step if the Bot goes quiet.
      if (!update.timer) {
        update.timer = this.timers.setTimeout(() => {
          update.timer = null;
          this.#flushProgress(rt, item, update).catch(() => {});
        }, delay);
        update.timer?.unref?.();
      }
      return { ok: true, extra: { pushed: false, throttled: true } };
    }
    if (update.timer) this.timers.clearTimeout(update.timer);
    update.timer = null;
    const current = update.steps.at(-1);
    if (update.sent === current) return { ok: true, extra: { pushed: false, duplicate: true } };
    rt.progressAt.set(id, time);
    const previous = update.steps.slice(-6, -1).map((line) => '- ' + line.slice(0, 160));
    const content = [`⏳ ${current}`, ...previous, `\n_已用时 ${elapsed}s_`].join('\n');
    if (useStream) {
      const ack = await rt.conn?.respondStream(stream.reqId, stream.streamId, content, false);
      if (ack?.ok) {
        update.sent = current;
        return { ok: true, extra: { pushed: true, stream: true } };
      }
      stream.supported = false;
    }
    if (!active()) return { ok: true, extra: { pushed: false } };
    const result = await this.#sendToChat(rt, item.chat_key, content, { item });
    if (result.ok) update.sent = current;
    return { ok: true, extra: { pushed: result.ok } };
  }

  #discardProgress(rt, id) {
    const update = rt.updates.get(id);
    if (update?.timer) this.timers.clearTimeout(update.timer);
    rt.updates.delete(id);
    rt.progressAt.delete(id);
  }

  #clearStopCard(rt, item) {
    this.#discardProgress(rt, item.request_id);
    if (item.localRequest && !rt.queue.byRequestId(item.request_id)) {
      fs.rmdir(this.#outboxFor(item)).catch(() => {}); // Only remove an empty, per-request directory.
    }
    const taskId = item?.stream?.stopTaskId;
    if (taskId) rt.stopCards?.delete(taskId);
  }

  async #replyFinal(rt, item, content, checkpoint = null) {
    if (item.stream?.ack) await item.stream.ack;
    if (checkpoint && rt.queue.byRequestId(item.request_id) !== item) return { ok: false };
    const streamFresh = item.stream?.startedAt && this.now() - item.stream.startedAt < STREAM_SAFE_MS;
    if (item.stream?.reqId && item.stream.supported === true && streamFresh &&
        !checkpoint?.segment && Buffer.byteLength(content) <= MAX_STREAM_BYTES) {
      const r = await rt.conn?.respondStream(item.stream.reqId, item.stream.streamId, content, true);
      if (r?.ok) { this.#clearStopCard(rt, item); return { ok: true, via: 'stream' }; }
      item.stream.supported = false;
      this.log.warn(`[${rt.meta.name}] Final stream reply unconfirmed. Sending a proactive message.`);
    }
    const out = await this.#sendToChat(rt, item.chat_key, content, checkpoint ? { item, checkpoint } : {});
    if (out.ok) {
      if (item.stream?.reqId && item.stream.supported && streamFresh && Buffer.byteLength(content) > MAX_STREAM_BYTES) {
        await rt.conn?.respondStream(item.stream.reqId, item.stream.streamId, '完整答复已分段发送。', true).catch(() => {});
      }
      this.#clearStopCard(rt, item);
    }
    return out;
  }

  async onComplete({ request_id, answer, files }) {
    return this.#acceptResult(request_id, {
      kind: 'answer', raw: String(answer ?? '').trim() || '（Bot 没有返回内容）',
      files: Array.isArray(files) ? files.map((f) => String(f ?? '').trim()).filter(Boolean) : [],
    });
  }

  async onFail({ request_id, error }) {
    return this.#acceptResult(request_id, {
      kind: 'error', raw: `❌ 处理失败：${redact(String(error ?? '未知错误').slice(0, 2000))}`, files: [],
    });
  }

  async #acceptResult(requestId, result) {
    const hit = this.#itemByRequestId(requestId);
    if (!hit) return this.#isTombstoned(requestId) ? { ok: true, extra: { duplicate: true } } : { ...UNKNOWN_REQUEST };
    const { item, rt } = hit;
    if (item.delivery || !this.#claimSettlement(rt, requestId)) return { ok: true, extra: { duplicate: true, pending: true } };
    try {
      const files = [];
      let skipped, denied;
      for (const [i, p] of result.files.entries()) {
        const file = await this.#resolveAllowedOutboundPath(p, item);
        if (file.error) {
          if (file.denied) denied = file.error;
          (skipped ??= []).push(`附件 ${i + 1}（${file.denied ? '不在允许范围内' : file.error}）`);
        } else {
          file.index = i + 1;
          files.push(file);
        }
      }
      // Keep invalid path requests retryable without exposing their paths in chat.
      if (denied && !files.length) return { ok: false, status: 400, error: denied };
      if (rt.removing || rt.queue.byRequestId(requestId) !== item) return { ...UNKNOWN_REQUEST };
      item.delivery = {
        kind: result.kind, raw: result.raw, files, skipped, nextFile: 0, segment: 0,
        created: this.now(), attempts: 0, retryAt: 0,
      };
      item.state = 'dispatched';
      try { await rt.queue.save(); } catch {
        delete item.delivery;
        return { ok: false, status: 503, error: '无法保存待发送答复，请稍后重试。' };
      }
      this.#cancelPendingAskForRequest(rt, requestId, '请求已结束');
      this.#discardProgress(rt, requestId);
      if (!rt.conn?.online) this.#broadcastStatus();
      return await this.#deliver(rt, item);
    } finally {
      this.#releaseSettlement(rt, requestId);
    }
  }

  #resumeDeliveries(rt, reconnected = false) {
    for (const item of rt.queue.items) {
      const d = item.delivery;
      if (!d || this.stopped || rt.removing || rt.settling.has(item.request_id)) continue;
      if (this.now() - d.created > TOMBSTONE_TTL_MS) {
        this.finishItem(rt, item.request_id, { notifyText: '答复超过 24 小时仍未送达，请到 Orca 查看任务结果。' }).catch(() => {});
        continue;
      }
      if (!rt.conn?.online || (!reconnected && d.retryAt > this.now()) || !this.#claimSettlement(rt, item.request_id)) continue;
      this.#deliver(rt, item).catch(() => {}).finally(() => this.#releaseSettlement(rt, item.request_id));
    }
  }

  async #deliver(rt, item) {
    const id = item.request_id, d = item.delivery;
    const active = () => !this.stopped && !rt.removing && rt.queue.byRequestId(id) === item;
    try {
      if (!active() || !rt.conn?.online) return { ok: true, extra: { queued: true } };
      while (d.nextFile < d.files.length) {
        const file = d.files[d.nextFile];
        const sent = await this.#sendFileToChat(rt, item, file.path, undefined, file);
        if (!active()) return { ok: true, extra: { closed: true } };
        if (sent.permanent) {
          (d.skipped ??= []).push(`附件 ${file.index ?? d.nextFile + 1}（已失效或变更）`);
        } else if (!sent.ok) throw new Error('附件发送失败');
        d.nextFile++;
        await rt.queue.save();
      }
      let text = d.raw;
      if (Buffer.byteLength(text) > MAX_STREAM_BYTES) {
        if (!d.longSent && !d.asText) {
          const sent = await this.#sendFileBuffer(rt, item.chat_key, Buffer.from(text), 'reply.md', item);
          if (!active()) return { ok: true, extra: { closed: true } };
          if (sent.ok) d.longSent = true;
          else d.asText = true;
          // Persist the chosen format. A retry must resume the same numbered segments.
          await rt.queue.save();
        }
        if (d.longSent) text = `${Array.from(text).slice(0, 1200).join('')}\n\n…（完整答复较长，已作为 reply.md 附件发送）`;
      }
      if (d.skipped?.length) {
        const extra = d.skipped.length > 8 ? `等 ${d.skipped.length} 个附件` : '';
        text += `\n\n以下附件未发送，请在 Orca 查看。\n${d.skipped.slice(0, 8).join('、')}${extra}`;
      }
      if (d.missing) text += `\n\n有 ${d.missing} 个文件已失效或变更，请在 Orca 查看。`;
      if (!active()) return { ok: true, extra: { closed: true } };
      const sent = await this.#replyFinal(rt, item, text, d);
      if (!sent?.ok) throw new Error('回复未确认');
      if (!active()) return { ok: true, extra: { closed: true } };
      rt.queue.remove(id);
      rt.progressAt.delete(id);
      this.#clearStopCard(rt, item);
      this.#rememberTombstone(id);
      await this.#appendHistory(rt, item.chat_key, { user: item.text, assistant: d.kind === 'answer' ? d.raw : '', at: item.received_at });
      this.#broadcastStatus();
      this.drain(rt).catch(() => {});
      return { ok: true };
    } catch {
      if (!active()) return { ok: true, extra: { closed: true } };
      d.attempts++;
      d.retryAt = this.now() + Math.min(60000, 5000 * 2 ** Math.min(d.attempts - 1, 4));
      await rt.queue.save().catch(() => {});
      if (d.attempts === 1) {
        this.log.warn(`[${rt.meta.name}] WeCom delivery unconfirmed. Saved reply for retry.`);
        this.#broadcastStatus();
      }
      return { ok: true, extra: { queued: true } };
    }
  }

  async onSendFile({ request_id, path: filePath, name }) {
    const hit = this.#itemByRequestId(request_id);
    if (!hit) {
      if (this.#isTombstoned(request_id)) return { ok: true, extra: { duplicate: true } };
      return { ...UNKNOWN_REQUEST };
    }
    const { rt, item } = hit;
    if (item.delivery || rt.settling.has(request_id)) return { ok: false, status: 409, error: '请求正在结束' };
    const res = await this.#sendFileToChat(rt, item, filePath, name);
    if (!res.ok) return { ok: false, status: 502, error: `发送文件失败：${redact(res.error || '未知原因')}` };
    this.log.info(`[${rt.meta.name}] Sent file (${res.type})`);
    return { ok: true, extra: { type: res.type, name: res.name } };
  }

  #canAnswerAsk(rt, ask, senderId) {
    const item = rt.queue.byRequestId(ask.request_id);
    return item && item.sender_id === senderId && !item.delivery && !rt.settling.has(ask.request_id) &&
      rt.pendingAsks.get(item.chat_key) === ask && canAsk(rt.meta, senderId, item.chat_key);
  }

  async onAsk({ request_id, question, options, ask_id, multi_select }) {
    const hit = this.#itemByRequestId(request_id);
    if (!hit) {
      if (this.#isTombstoned(request_id)) return { ok: true, extra: { closed: true, error: '请求已结束' } };
      return { ...UNKNOWN_REQUEST };
    }
    const { rt, item } = hit;
    const askId = typeof ask_id === 'string' && /^[a-f0-9-]{36}$/.test(ask_id) ? ask_id : null;
    if (askId && item.lastAsk?.askId === askId) return item.lastAsk.response;
    const pending = rt.pendingAsks.get(item.chat_key);
    if (askId && pending?.askId === askId && pending.request_id === request_id) return pending.result;
    const q = String(question ?? '').trim();
    if (!q) return { ok: false, status: 400, error: 'question is required' };
    const opts = Array.isArray(options)
      ? options.map((o) => String(o ?? '').trim()).filter(Boolean)
      : [];
    const multi = multi_select === true && opts.length > 0;
    if (rt.pendingAsks.has(item.chat_key)) {
      return { ok: false, status: 409, error: '当前会话已有一个待回答的问题，请等待用户回复' };
    }

    const lines = [`❓ ${q}`];
    if (opts.length > 0) {
      lines.push('');
      opts.forEach((o, i) => lines.push(`${i + 1}. ${o}`));
      lines.push('');
      lines.push(multi ? '请回复序号，多项用逗号分隔，例如 1,3。' : '请回复序号，或直接输入你的答案。');
    } else {
      lines.push('');
      lines.push('请直接回复你的答案。');
    }
    if (item.delivery || rt.settling.has(request_id)) {
      return { ok: false, status: 409, error: '该请求正在结束' };
    }
    const chatKey = item.chat_key;
    const fits = multi ? q.length <= 30 && opts.length <= 20 && new Set(opts).size === opts.length &&
      opts.every((label) => label.length <= 11 && !/[\r\n]/.test(label)) : fitsAskCard(q, opts);
    const taskId = fits ? newTaskId('ask') : null;
    const ask = this.#trackAsk(rt, item, {
      askId, options: opts, multi, askedAt: this.now(), timeoutSec: this.settings.askTimeoutSec, taskId,
    });
    const send = async () => {
      if (askId) {
        await rt.queue.save();
        if (this.stopped || rt.pendingAsks.get(chatKey) !== ask) return;
      }
      if (taskId) {
        const card = multi ? buildVoteCard({ taskId, question: q, options: opts, title: '请选择 · 可多选' }) :
          buildAskCard({ taskId, question: q, options: opts });
        const sent = await rt.conn?.sendTemplateCard(chatIdOf(chatKey), card).catch(() => null);
        if (sent?.ok || rt.pendingAsks.get(chatKey) !== ask) return;
        rt.asksByTask.delete(taskId);
      }
      const sent = await this.#sendToChat(rt, chatKey, lines.join('\n'),
        { item, guard: () => rt.pendingAsks.get(chatKey) === ask });
      if (!sent?.ok) throw new Error('发送问题失败');
    };
    send().catch(() => {
      if (rt.pendingAsks.get(chatKey) !== ask) return;
      this.#releaseAsk(rt, ask);
      ask.resolve({ ok: false, status: 502, error: '发送问题失败，请检查连接后重试。' });
    });
    return ask.result;
  }

  #trackAsk(rt, item, state) {
    const { askId, taskId, askedAt, timeoutSec } = state;
    const chatKey = item.chat_key;
    // Register before sending: a click can precede the ACK. Long-running MCP clients may
    // reconnect to the same prompt after a socket timeout or a plugin-only restart.
    let finish;
    const result = new Promise((resolve) => { finish = resolve; });
    const ask = {
      ...state, result, chatKey, request_id: item.request_id,
      interrupt: () => finish({ ok: false, status: 503, error: '插件正在重启' }),
      resolve: (value) => {
        const response = value.ok
          ? { ok: true, extra: { answer: value.answer,
            ...(value.optionIndex !== undefined && { optionIndex: value.optionIndex }),
            ...(value.attachments && { attachments: value.attachments }),
            ...(value.answers && { answers: value.answers, optionIndices: value.optionIndices }) } }
          : { ok: false, status: value.status ?? 408, error: value.error ?? '用户未回答' };
        if (askId && rt.queue.byRequestId(item.request_id) === item && !rt.removing && !item.delivery) {
          delete item.waitingAsk;
          item.lastAsk = { askId, response };
          rt.queue.save().catch(() => {}).then(() => finish(response));
        } else finish(response);
      },
    };
    if (askId) item.waitingAsk = state;
    rt.pendingAsks.set(chatKey, ask);
    if (this.conns.has(rt.meta.id)) this.#broadcastStatus();
    if (taskId) rt.asksByTask.set(taskId, { chatKey, ask });
    ask.timer = this.timers.setTimeout(() => {
      if (rt.pendingAsks.get(chatKey) !== ask) return;
      this.#releaseAsk(rt, ask);
      ask.resolve({ ok: false, status: 408, error: `用户未在 ${timeoutSec} 秒内回答` });
    }, Math.max(0, askedAt + timeoutSec * 1000 - this.now()));
    ask.timer?.unref?.();
    return ask;
  }

  #releaseAsk(rt, ask) {
    if (rt.pendingAsks.get(ask.chatKey) !== ask) return;
    rt.pendingAsks.delete(ask.chatKey);
    this.#broadcastStatus();
    if (ask.taskId) rt.asksByTask.delete(ask.taskId);
    this.timers.clearTimeout(ask.timer);
    const item = rt.queue.byRequestId(ask.request_id);
    if (item) {
      item.waitedMs = (item.waitedMs ?? 0) + Math.max(0, this.now() - ask.askedAt);
      item.lastActivityAt = this.now();
    }
  }

  #settleAsk(rt, chatKey, ask, parsed) {
    if (rt.pendingAsks.get(chatKey) !== ask) return;
    this.#releaseAsk(rt, ask);
    this.log.info(`[${rt.meta.name}] Received answer to follow-up question.`);
    ask.resolve({ ok: true, ...parsed });
  }

  #cancelPendingAskForRequest(rt, requestId, reason) {
    for (const ask of rt.pendingAsks.values()) {
      if (ask.request_id !== requestId) continue;
      this.#releaseAsk(rt, ask);
      try { ask.resolve({ ok: false, status: 410, error: reason }); } catch { /* ignore */ }
    }
  }

  // Maintenance sweep

  async sweep() {
    const timeoutMs = this.settings.requestTimeoutSec * 1000;
    for (const rt of this.conns.values()) {
      this.#resumeDeliveries(rt);
      for (const it of rt.queue.expired(timeoutMs)) {
        if (it.delivery || rt.settling.has(it.request_id) || rt.queue.byRequestId(it.request_id) !== it ||
            rt.pendingAsks.get(it.chat_key)?.request_id === it.request_id || !rt.queue.isExpired(it, timeoutMs)) continue;
        this.log.warn(`[${rt.meta.name}] Request timed out (${this.settings.requestTimeoutSec}s): ${it.request_id.slice(0, 12)}…`);
        await this.finishItem(rt, it.request_id, { notifyText: '⏱️ 等待回复超时，请在 Orca 核对任务状态后再重试。' });
      }
      const t = this.now();
      for (const [id, ts] of rt.dedupe) if (t - ts > DEDUPE_RETENTION_MS) rt.dedupe.delete(id);
      // Bound the in-memory deduplication table by age and entry count.
      while (rt.dedupe.size > MAX_DEDUPE_ENTRIES) rt.dedupe.delete(rt.dedupe.keys().next().value);
      for (const [id, ts] of rt.progressAt) if (t - ts > timeoutMs) rt.progressAt.delete(id);
      for (const [id, ts] of rt.refusalAt) if (t - ts > REFUSAL_THROTTLE_MS) rt.refusalAt.delete(id);
      // Remove stop cards for requests that no longer exist.
      for (const [taskId, entry] of rt.stopCards) {
        if (!rt.queue.byRequestId(entry.request_id)) rt.stopCards.delete(taskId);
      }
      for (const [chatKey, arr] of rt.chatSends) {
        const last = arr?.length ? arr[arr.length - 1] : 0;
        if (t - last > 60 * 1000) rt.chatSends.delete(chatKey);
      }
      if (rt.chatSends.size > MAX_TRACKED_CHATS) {
        const entries = [...rt.chatSends.entries()].sort((a, b) => (b[1].at(-1) ?? 0) - (a[1].at(-1) ?? 0));
        for (const [chatKey] of entries.slice(MAX_TRACKED_CHATS)) rt.chatSends.delete(chatKey);
      }
      if (rt.refusalAt.size > 500) {
        const entries = [...rt.refusalAt.entries()].sort((a, b) => b[1] - a[1]);
        for (const [key] of entries.slice(500)) rt.refusalAt.delete(key);
      }
      if (rt.progressAt.size > 1000) {
        const entries = [...rt.progressAt.entries()].sort((a, b) => b[1] - a[1]);
        for (const [key] of entries.slice(1000)) rt.progressAt.delete(key);
      }
    }
    const now = this.now();
    for (const [id, exp] of this.tombstones) if (exp <= now) this.tombstones.delete(id);
    if (now - this.lastAttachmentSweepAt >= ATTACHMENT_SWEEP_INTERVAL_MS) {
      this.lastAttachmentSweepAt = now;
      this.cleanupAttachments({ now }).catch((err) => this.log.warn(`Could not clean up attachments: ${formatError(err)}`));
    }
    for (const [scode, sess] of this.qrSessions) {
      if (sess.successAt && now - sess.successAt > QR_CREDENTIAL_TTL_MS) {
        sess.secret = '';
        sess.status = 'expired';
        sess.message = '扫码结果已过期，请重新生成二维码。';
        this.qrSessions.delete(scode);
      }
      if ((sess.status === 'expired' || sess.status === 'cancel' || sess.status === 'error') && now - sess.startedAt > QR_TTL_MS + 10 * 60 * 1000) {
        this.qrSessions.delete(scode);
      }
    }
  }

  // QR pairing

  async startQr(input = {}) {
    const generation = ++this.qrGeneration;
    this.cancelQr(undefined, { silent: true });
    const orcaBotId = String(input.orcaBotId ?? '').trim();
    let bot = null;
    try {
      const bots = await this.#listBotsCached();
      bot = bots.find((b) => b.id === orcaBotId) || null;
    } catch (err) {
      return { ok: false, error: `读取 Orca Bot 列表失败：${formatError(err)}` };
    }
    if (!bot) return { ok: false, error: '请选择一个有效的 Orca Bot' };

    let r;
    try {
      r = await this.qr.requestQrCode({});
    } catch (err) {
      return { ok: false, error: `获取二维码失败：${formatError(err)}` };
    }
    if (generation !== this.qrGeneration || this.stopped) return { ok: false, error: '扫码已取消。' };
    if (!r.ok) return { ok: false, error: r.error };
    let svg;
    try {
      svg = qrToSvg(r.authUrl);
    } catch (err) {
      return { ok: false, error: `本地生成二维码失败：${formatError(err)}` };
    }
    const sess = {
      scode: r.scode,
      authUrl: r.authUrl,
      svg,
      startedAt: this.now(),
      status: 'init',
      message: '等待扫码…',
      botId: '',
      botIdMasked: '',
      secret: '',
      orcaBotId: bot.id,
      orcaBotName: bot.name,
      agent: bot.agent,
      steps: [],
      connection: null,
      error: '',
      timer: null,
      polling: false,
    };
    sess.timer = this.timers.setInterval(() => { this.tickQr(r.scode).catch(() => {}); }, QR_POLL_INTERVAL_MS);
    sess.timer?.unref?.();
    this.qrSessions.set(r.scode, sess);
    this.log.info(`Generated QR code for Orca Bot '${bot.name}' (valid for five minutes).`);
    return this.#qrPayload(sess);
  }

  async pollQr(scode) {
    const sess = this.qrSessions.get(String(scode ?? ''));
    if (!sess) return { ok: false, error: '扫码会话不存在或已过期，请重新生成二维码。' };
    return this.#qrPayload(sess);
  }

  cancelQr(scode, { silent = false } = {}) {
    if (!scode && !silent) ++this.qrGeneration;
    const ids = scode ? [String(scode)] : [...this.qrSessions.keys()];
    let cancelled = 0;
    for (const id of ids) {
      const sess = this.qrSessions.get(id);
      if (!sess) continue;
      if (sess.connection) continue;
      this.timers.clearInterval(sess.timer);
      sess.status = 'cancel';
      sess.secret = '';
      this.qrSessions.delete(id);
      cancelled += 1;
    }
    if (!silent && cancelled) this.log.info('QR session canceled.');
  }

  async tickQr(scode) {
    const sess = this.qrSessions.get(scode);
    if (!sess || sess.polling) return;
    if (sess.status !== 'init' && sess.status !== 'pending') return;
    if (this.now() - sess.startedAt > QR_TTL_MS) {
      sess.status = 'expired';
      sess.message = '二维码已过期（5 分钟），请重新生成。';
      this.timers.clearInterval(sess.timer);
      return;
    }
    sess.polling = true;
    try {
      const r = await this.qr.pollQrCode(scode, {});
      if (this.stopped || this.qrSessions.get(scode) !== sess || sess.status === 'cancel') return;
      if (this.now() - sess.startedAt >= QR_TTL_MS) {
        sess.status = 'expired';
        sess.message = '二维码已过期，请重新生成。';
        this.timers.clearInterval(sess.timer);
        return;
      }
      if (r.kind === 'success') {
        sess.status = 'provisioning';
        sess.message = '扫码成功，正在完成配置…';
        sess.botId = r.botId;
        sess.botIdMasked = maskId(r.botId);
        sess.secret = r.secret;
        sess.successAt = this.now();
        sess.steps = makeSteps();
        this.timers.clearInterval(sess.timer);
        sess.timer = null;
        this.log.info(`Scan successful: bot ${sess.botIdMasked} (Secret hidden). Provisioning Orca Bot '${sess.orcaBotName}'.`);
        this.#completeQrProvision(sess).catch((err) => this.log.error(`Provisioning failed: ${formatError(err)}`));
      } else if (r.kind === 'init') {
        sess.status = 'init';
        sess.message = '等待扫码…';
      } else if (r.kind === 'pending') {
        sess.status = 'pending';
        sess.message = '已扫码，请在企微里确认…';
      } else {
        sess.status = r.kind === 'expired' ? 'expired' : (r.kind === 'cancel' ? 'cancel' : 'error');
        sess.message = r.error || '扫码失败，请重新生成。';
        sess.error = sess.status === 'error' ? sess.message : '';
        this.timers.clearInterval(sess.timer);
        sess.timer = null;
      }
    } catch (err) {
      sess.message = `轮询扫码状态失败，稍后自动重试：${formatError(err)}`;
    } finally {
      sess.polling = false;
    }
  }

  async #completeQrProvision(sess) {
    try {
      const id = await this.#bind({
        bot: { id: sess.orcaBotId, name: sess.orcaBotName, agent: sess.agent },
        name: sess.orcaBotName, botId: sess.botId, secret: sess.secret, session: sess,
        onStep: (steps) => {
          sess.steps = steps;
          const running = steps.find((s) => s.state === 'running');
          if (running) sess.message = `正在${running.label}…`;
        },
      });
      sess.connection = { id, name: this.conns.get(id)?.meta.name ?? sess.orcaBotName };
      sess.authStartedAt = this.now();
      sess.message = '配置已保存，正在等待企业微信认证…';
      sess.secret = '';
      this.#refreshQrStatus(sess);
    } catch (err) {
      sess.status = 'error';
      sess.error = redact(err?.message || formatError(err));
      sess.message = `配置失败：${sess.error}`;
      if (Array.isArray(err?.steps)) sess.steps = err.steps;
      sess.secret = '';
      this.log.error(`Could not provision Orca Bot '${sess.orcaBotName}' failed: ${sess.error}`);
    }
  }

  #refreshQrStatus(sess) {
    if (sess.status !== 'provisioning' || !sess.connection) return;
    const rt = this.conns.get(sess.connection.id);
    if (rt?.conn?.online) {
      sess.status = 'connected';
      sess.message = '已连接，请在企微中私聊配对';
      this.notify('WeCom connected', `${sess.connection.name} · Complete pairing in a private chat`);
    } else if (!rt || [CONN_STATUS.AUTH_FAILED, CONN_STATUS.REPLACED].includes(rt.conn?.status) ||
               this.now() - sess.authStartedAt > 30000) {
      sess.status = 'error';
      sess.message = sess.error = '配置已经保存，但企微尚未上线。请关闭此窗口，在连接列表查看状态并重试。';
    }
  }

  #qrPayload(sess) {
    this.#refreshQrStatus(sess);
    const deadline = sess.startedAt + QR_TTL_MS;
    const remain = Math.max(0, Math.round((deadline - this.now()) / 1000));
    return {
      ok: true,
      scode: sess.scode,
      authUrl: sess.authUrl,
      svg: sess.svg,
      status: sess.status,
      message: sess.message,
      remainSec: remain,
      botIdMasked: sess.botIdMasked,
      steps: snapshotSteps(sess.steps || []),
      connection: sess.connection ? {
        ...sess.connection, ...this.conns.get(sess.connection.id)?.pairing.snapshot(),
      } : null,
      error: sess.error || '',
      orcaBotName: sess.orcaBotName,
    };
  }

  // Manual binding

  async bindManual(input = {}) {
    const orcaBotId = String(input.orcaBotId ?? '').trim();
    const botId = String(input.botId ?? '').trim();
    const secret = String(input.secret ?? '').trim();
    const customName = String(input.name ?? '').trim();
    if (!orcaBotId) return { ok: false, error: '请选择一个 Orca Bot' };
    if (!botId) return { ok: false, error: '请填写 BotID' };
    if (!secret) return { ok: false, error: '请填写 Secret' };
    let bot = null;
    try {
      const bots = await this.#listBotsCached();
      bot = bots.find((b) => b.id === orcaBotId) || null;
    } catch (err) {
      return { ok: false, error: `读取 Orca Bot 列表失败：${formatError(err)}` };
    }
    if (!bot) return { ok: false, error: '请选择一个有效的 Orca Bot' };
    try {
      const id = await this.#bind({ bot, name: customName || bot.name, botId, secret });
      return { ok: true, id, name: this.conns.get(id)?.meta.name ?? bot.name };
    } catch (err) {
      return { ok: false, error: redact(err?.message || formatError(err)), steps: err?.steps || [] };
    }
  }

  #bind(config) {
    // One provisioner at a time so two scans can't replace the same MCP or save a duplicate BotID.
    const next = this.binding.catch(() => {}).then(() => this.#provisionAndSave(config));
    this.binding = next;
    return next;
  }

  async #provisionAndSave({ bot, name, botId, secret, session, onStep }) {
    const cancelled = () => this.stopped || (session && this.qrSessions.get(session.scode) !== session);
    if (cancelled()) throw new Error('已取消绑定。');
    if (!botId || !secret) throw new Error('缺少企业微信机器人凭证。');
    if (!this.mcpReady || !this.callback) throw new Error('本机 MCP 回调服务未就绪，请检查日志并重启插件。');
    const connections = [...this.conns.values()];
    if (connections.some((rt) => rt.meta.botId === botId)) throw new Error('此 BotID 已连接，请勿重复绑定。');
    const connectionName = uniqueName(name, connections.map((rt) => rt.meta.name));
    const result = await this.provisionImpl({
      cli: this.cliPath, mcpPath: this.mcpPath, bot, cliApi: this.cliApi, onStep,
    });
    if (cancelled()) throw new Error('已取消绑定。');
    if (session) session.steps = result.steps;
    return this.#addConnection({
      name: connectionName, botId, secret, orcaBotId: bot.id, orcaBotName: bot.name,
      toolName: result.toolName, cancelled,
    });
  }

  async #addConnection({ name, botId, secret, orcaBotId, orcaBotName, toolName, cancelled }) {
    if ([...this.conns.values()].some((rt) => rt.meta.botId === botId)) {
      throw new Error('已存在使用同一 BotID 的连接。同一个企微机器人不能同时连在两处。');
    }
    const id = newConnectionId();
    const finalName = uniqueName(name || orcaBotName || '企业微信助手', [...this.conns.values()].map((rt) => rt.meta.name));
    const meta = {
      id,
      name: finalName,
      botId,
      orcaBotId,
      orcaBotName,
      toolName: toolName || MCP_TOOL_NAME,
      hasSecret: true,
      ownerUserId: '',
      ownerName: '',
      allowedUsers: [],
      allowedGroups: [],
      seenGroups: [],
      seenPeople: [],
      detail: '',
      createdAt: isoNow(this.now()),
      updatedAt: isoNow(this.now()),
    };
    try {
      await this.orca.secrets.set(K.SECRET_PREFIX + id, secret);
      if (cancelled()) throw new Error('已取消绑定。');
      this.#secretCache.set(id, secret);
      const rt = this.#newRuntime({ meta, secret });
      rt.dedupeLoaded = true;
      this.conns.set(id, rt);
      await this.#persistConnections();
      if (cancelled()) throw new Error('已取消绑定。');
    } catch (err) {
      this.#secretCache.delete(id);
      if (this.conns.delete(id)) await this.#persistConnections().catch(() => {});
      await this.orca.secrets.delete(K.SECRET_PREFIX + id).catch(() => {});
      throw err;
    }
    this.log.info(`[${finalName}] Created connection: bot ${maskId(botId)} -> Orca Bot '${orcaBotName}'`);
    this.#broadcastStatus();
    await this.connect(id).catch(() => this.log.warn(`[${finalName}] Saved. Reconnect manually.`));
    return id;
  }

  async updateConnection(input = {}) {
    const rt = this.conns.get(input.id);
    if (!rt) return { ok: false, error: '连接不存在' };
    if (rt.rotating || rt.savingAccess) return { ok: false, error: '正在保存连接设置，请稍后重试。' };
    if (input.regeneratePairing && rt.meta.ownerUserId && rt.meta.pairedOwner && !input.resetOwner) {
      return { ok: false, error: '已绑定所有者，请先在本机解除绑定。' };
    }
    if (input.resetOwner) {
      if (!rt.pairing.issue()) rt.pairing.invalidate();
    } else if (input.regeneratePairing && !rt.pairing.issue()) {
      return { ok: false, error: '每小时最多生成 3 个配对码，请稍后再试。' };
    }
    const previous = { ...rt.meta };
    const members = input.allowedUsers === undefined ? rt.meta.allowedUsers : normalizeAllowedUsers(input.allowedUsers);
    if (typeof input.name === 'string' && input.name.trim()) {
      rt.meta.name = uniqueName(input.name.trim().slice(0, 60), [...this.conns.values()].filter((o) => o.meta.id !== rt.meta.id).map((o) => o.meta.name));
    }
    rt.meta.allowedUsers = members;
    if (input.allowedGroups !== undefined) rt.meta.allowedGroups = normalizeAllowedUsers(input.allowedGroups);
    if (input.resetOwner === true) {
      rt.meta.ownerUserId = '';
      rt.meta.ownerName = '';
      rt.meta.pairedOwner = false;
      rt.meta.allowedUsers = [];
      rt.meta.allowedGroups = [];
    }
    rt.meta.updatedAt = isoNow(this.now());
    rt.savingAccess = true;
    try {
      await this.#persistConnections();
    } catch {
      rt.meta = previous;
      if (previous.ownerUserId) rt.pairing.invalidate();
      return { ok: false, error: '保存失败，请重试。' };
    } finally {
      rt.savingAccess = false;
    }
    if (input.resetOwner) {
      for (const item of [...rt.queue.items]) this.#stopRequest(rt, item.request_id);
    }
    this.log.info(`[${rt.meta.name}] Connection settings updated.`);
    this.#broadcastStatus();
    return { ok: true, id: rt.meta.id };
  }

  async removeConnection(id) {
    const rt = this.conns.get(id);
    if (!rt) return { ok: false, error: '连接不存在' };
    if (rt.rotating) return { ok: false, error: '正在更新 Secret，请稍后重试。' };
    rt.removing = true;
    for (const ctrl of rt.dispatches.values()) ctrl.abort();
    for (const update of rt.updates.values()) this.timers.clearTimeout(update.timer);
    try { rt.conn?.stop(); } catch { /* ignore */ }
    rt.conn = null;
    for (const ask of rt.pendingAsks.values()) {
      this.timers.clearTimeout(ask.timer);
      try { ask.resolve({ ok: false, status: 410, error: '连接已删除' }); } catch { /* ignore */ }
    }
    rt.pendingAsks.clear();
    const pendingQueuePersistence = this.queuePersistChains.get(id);
    if (pendingQueuePersistence) await pendingQueuePersistence.catch(() => {});
    this.queuePersistChains.delete(id);
    const pendingDedupePersistence = this.dedupePersistChains.get(id);
    if (pendingDedupePersistence) await pendingDedupePersistence.catch(() => {});
    this.dedupePersistChains.delete(id);
    const pendingHistoryPersistence = this.historyPersistChains.get(id);
    if (pendingHistoryPersistence) await pendingHistoryPersistence.catch(() => {});
    this.historyPersistChains.delete(id);
    await this.orca.secrets.delete(K.SECRET_PREFIX + id).catch(() => {});
    await this.orca.secrets.delete(K.LEGACY_WEBHOOK_PREFIX + id).catch(() => {});
    await rt.store.remove().catch(() => {});
    await this.orca.storage.delete(K.DEDUPE_PREFIX + id).catch(() => {});
    await this.orca.storage.delete(K.HISTORY_PREFIX + id).catch(() => {});
    if (/^c_[a-f0-9-]{36}$/.test(id)) {
      const names = [id];
      const legacy = id.slice(0, 8);
      if (![...this.conns.keys()].some((key) => key !== id && key.startsWith(legacy))) names.push(legacy);
      for (const name of names) {
        const dir = path.resolve(this.attachmentsRoot, name);
        if (path.dirname(dir) === path.resolve(this.attachmentsRoot)) {
          await fs.rm(dir, { recursive: true, force: true }).catch(() => {});
        }
      }
    }
    this.#secretCache.delete(id);
    this.conns.delete(id);
    await this.#persistConnections();
    this.log.info(`[${rt.meta.name}] Connection and credentials deleted.`);
    this.#broadcastStatus();
    return { ok: true };
  }

  async testConnection(id) {
    const rt = this.conns.get(id);
    if (!rt || rt.removing) return { ok: false, error: '连接不存在' };
    if (rt.testing) return rt.testing;
    rt.testing = this.#runConnectionTest(rt).finally(() => { rt.testing = null; });
    return rt.testing;
  }

  async #checkMcp(rt, request_id) {
    if (!this.mcpReady || !this.callback) return '本机回调服务未就绪';
    const { url, token } = this.callback;
    const [descriptor, tools, script] = await Promise.all([
      readRuntimeDescriptor(),
      this.cliApi.listBotTools(this.cliPath, rt.meta.orcaBotId),
      fs.stat(this.mcpPath),
    ]);
    if (descriptor?.callbackUrl !== url || descriptor.token !== token) return '回调配置已失效，请重启插件';
    if (!script.isFile() || !script.size) return '本机 MCP 脚本不可用';
    if (!tools.own?.some((tool) => matchesMcpTool(tool, this.mcpPath))) return '请检查 Bot 的 BotRelay 工具配置';
    // Use only the running loopback listener, never a URL read from disk.
    const response = await fetch(url + '/callback/request', {
      method: 'POST', redirect: 'error', signal: AbortSignal.timeout(3000),
      headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
      body: JSON.stringify({ request_id }),
    });
    const data = await response.json();
    return response.ok && data.ok && data.test && data.closed ? '' : '本机回调验证失败';
  }

  async #runConnectionTest(rt) {
    const testId = newTaskId('req_test');
    this.#rememberTombstone(testId, TEST_TOMBSTONE_TTL_MS);
    const online = () => !rt.removing && !this.stopped && !rt.rotating && !!rt.conn?.online;
    const wasOnline = online();
    const [botError, mcpError] = await Promise.all([
      this.#listBotsCached(true).then((bots) => {
        const bot = bots.find((b) => b.id === rt.meta.orcaBotId);
        return !bot ? '找不到关联的 Bot' : bot.paused ? '已暂停，请在 Orca 恢复' : '';
      }).catch(() => '无法读取 Bot 状态'),
      this.#checkMcp(rt, testId).catch(() => '无法验证工具或本机回调'),
    ]);
    const connected = wasOnline && online();
    const checks = [
      { label: '企业微信', ok: connected, detail: connected ? '长连接在线' : '未连接，请先连接机器人' },
      { label: 'Orca Bot', ok: !botError, detail: botError || '可用' },
      { label: 'MCP', ok: !mcpError, detail: mcpError || '工具已注册，本机回调正常' },
    ];
    const ok = checks.every((c) => c.ok);
    const message = ok ? '连接检查通过' : checks.filter((c) => c.ok === false).map((c) => c.label + ' ' + c.detail).join('，');
    this.log[ok ? 'info' : 'warn'](`[${rt.meta.name}] Connection check: ${message}`);
    return { ok, checks, message, error: ok ? '' : message };
  }

  async setAutoConnect(value) {
    const on = value === true;
    this.settings.autoConnect = on;
    let persisted = false;
    try {
      if (typeof this.orca?.settings?.set === 'function') {
        await this.orca.settings.set('autoConnect', on);
        persisted = true;
      }
    } catch (err) {
      this.log.warn(`Could not persist autoConnect. Applies only to this session: ${formatError(err)}`);
    }
    this.log.info(`Auto-connect switched ${on ? 'on' : 'off'}` + (persisted ? ' (saved)' : ' (unsaved)'));
    this.#broadcastStatus();
    return { ok: true, value: on, persisted, settings: { ...this.settings } };
  }

  async listBotsForPanel() {
    try {
      const bots = await this.#listBotsCached(true);
      const bound = new Map();
      for (const rt of this.conns.values()) {
        if (!rt.meta.orcaBotId) continue;
        bound.set(rt.meta.orcaBotId, (bound.get(rt.meta.orcaBotId) || 0) + 1);
      }
      return {
        ok: true,
        bots: bots.map((b) => ({ ...b, boundCount: bound.get(b.id) || 0 })),
      };
    } catch (err) {
      return { ok: false, error: redact(err?.message || formatError(err)), bots: [] };
    }
  }

  // Panel data

  async snapshot() {
    const now = this.now();
    const rows = [];
    for (const rt of this.conns.values()) {
      const snap = rt.conn?.snapshot() ?? {
        status: CONN_STATUS.OFFLINE, statusLabel: statusLabel(CONN_STATUS.OFFLINE),
        detail: '', lastError: '', onlineAt: 0, lastActivityAt: 0, transitions: [],
      };
      rows.push({
        id: rt.meta.id,
        name: rt.meta.name,
        botIdMasked: maskId(rt.meta.botId),
        orcaBotId: rt.meta.orcaBotId || '',
        orcaBotName: rt.meta.orcaBotName || '',
        hasSecret: Boolean(rt.secret ?? rt.meta.hasSecret),
        status: snap.status,
        statusLabel: snap.statusLabel,
        detail: [snap.detail, rt.meta.detail].filter(Boolean).join(' · '),
        ownerUserId: rt.meta.ownerUserId ? maskId(rt.meta.ownerUserId) : '',
        ownerUserIdFull: rt.meta.ownerUserId || '',
        ownerName: rt.meta.ownerName || '',
        hasOwner: Boolean(rt.meta.ownerUserId),
        pairedOwner: rt.meta.pairedOwner === true,
        ...rt.pairing.snapshot(),
        allowedGroups: [...rt.meta.allowedGroups],
        seenGroups: [...rt.meta.seenGroups],
        seenPeople: Array.isArray(rt.meta.seenPeople)
          ? rt.meta.seenPeople.slice(-20).map((p) => ({ id: p.id, name: p.name || '' }))
          : [],
        allowedUsers: Array.isArray(rt.meta.allowedUsers) ? [...rt.meta.allowedUsers] : [],
        queue: rt.queue.pendingCount,
        inflight: rt.queue.inflightCount,
        pendingPrompts: rt.pendingAsks.size,
        pendingReplies: rt.queue.items.filter((it) => it.delivery).length,
        lastActivityAt: snap.lastActivityAt || 0,
        lastActivityText: snap.lastActivityAt ? clockText(snap.lastActivityAt) : '—',
        onlineSince: snap.onlineAt ? clockText(snap.onlineAt) : '',
        transitions: snap.transitions || [],
        lastError: snap.lastError || '',
      });
    }
    const online = rows.filter((r) => r.status === CONN_STATUS.ONLINE).length;
    return {
      now,
      version: PLUGIN_VERSION,
      statusText: online > 0 ? `运行中 · 已连接 ${online} 个` : (rows.length ? '运行中 · 未连接' : '运行中 · 还没有连接'),
      online,
      total: rows.length,
      connections: rows,
      queuedTotal: rows.reduce((n, r) => n + r.queue, 0),
      inflightTotal: rows.reduce((n, r) => n + r.inflight, 0),
      settings: { ...this.settings },
      callbackPort: this.callback?.port ?? null,
      mcpPath: this.mcpPath,
      logs: this.log.recent(50),
      storagePolicy: {
        inboundTtlDays: Math.round(ATTACHMENT_TTL_MS / (24 * 60 * 60 * 1000)),
        inboundMaxBytes: ATTACHMENT_MAX_BYTES,
        outboxTtlDays: Math.round(OUTBOX_TTL_MS / (24 * 60 * 60 * 1000)),
        outboxMaxBytes: OUTBOX_MAX_BYTES,
      },
    };
  }

  diagnostics() {
    const rows = [...this.conns.values()].map((rt, index) => {
      const snap = rt.conn?.snapshot() ?? { status: CONN_STATUS.OFFLINE, detail: '', lastError: '', transitions: [] };
      return {
        connection: index + 1,
        connectionIdMasked: maskId(rt.meta.id, 4, 4),
        botIdMasked: maskId(rt.meta.botId),
        status: snap.status,
        statusLabel: statusLabel(snap.status),
        hasError: Boolean(snap.lastError),
        queue: rt.queue.pendingCount,
        inflight: rt.queue.inflightCount,
        hasOwner: Boolean(rt.meta.ownerUserId),
        allowedCount: rt.meta.allowedUsers.length,
        allowedGroups: rt.meta.allowedGroups.length,
        pairedOwner: rt.meta.pairedOwner === true,
        pendingPrompts: rt.pendingAsks.size,
        pendingReplies: rt.queue.items.filter((it) => it.delivery).length,
        transitions: (snap.transitions || []).slice(-20).map((t) => ({
          at: new Date(t.at).toISOString(),
          status: t.status,
        })),
      };
    });
    return {
      plugin: 'BotRelay',
      version: PLUGIN_VERSION,
      platform: process.platform,
      generatedAt: new Date(this.now()).toISOString(),
      settings: {
        gatewayUrl: maskUrl(this.settings.gatewayUrl || GATEWAY_DEFAULT),
        callbackPort: this.settings.callbackPort,
        requestTimeoutSec: this.settings.requestTimeoutSec,
        askTimeoutSec: this.settings.askTimeoutSec,
        queueConcurrency: this.settings.queueConcurrency,
        pushProgress: this.settings.pushProgress,
        autoConnect: this.settings.autoConnect,
      },
      callbackPort: this.callback?.port ?? null,
      connections: rows,
      apiErrors: this.apiErrors.slice(-20),
    };
  }

  #broadcastStatus() {
    try {
      this.orca?.panels?.post?.('wecom.status', this.#statusOnly());
      this.#updateStatusBar();
    } catch { /* Panel not available */ }
  }

  #statusOnly() {
    const rows = [...this.conns.values()].map((rt) => ({
      id: rt.meta.id,
      status: rt.conn?.status ?? CONN_STATUS.OFFLINE,
      statusLabel: statusLabel(rt.conn?.status ?? CONN_STATUS.OFFLINE),
      queue: rt.queue.pendingCount,
      inflight: rt.queue.inflightCount,
    }));
    const online = rows.filter((r) => r.status === CONN_STATUS.ONLINE).length;
    return { online, total: rows.length, connections: rows };
  }

  #updateStatusBar() {
    const s = this.#statusOnly();
    const text = `BotRelay · ${s.online}/${s.total}`;
    const tone = s.online > 0 ? 'success' : (s.total > 0 ? 'warning' : 'neutral');
    try {
      const p = this.orca?.host?.call?.('statusBar.update', { id: 'wecom-status', text, tone });
      if (p && typeof p.catch === 'function') p.catch(() => {});
    } catch { /* Older hosts may lack this API */ }
  }

  notify(title, body) {
    try {
      const p = this.orca?.host?.call?.('notifications.show', { title: `BotRelay · ${title}`, body: redact(String(body ?? '')) });
      if (p && typeof p.catch === 'function') p.catch(() => {});
    } catch { /* Ignore notification errors */ }
  }

  // Panel request handlers

  async handle(name, input) {
    switch (name) {
      case 'wecom.state':
        return jsonSafe(await this.snapshot());
      case 'wecom.bots':
        return jsonSafe(await this.listBotsForPanel());
      case 'wecom.logs':
        return { logs: this.log.recent(50) };
      case 'wecom.diagnostics':
        return { json: JSON.stringify(this.diagnostics(), null, 2) };
      case 'wecom.qr.start':
        return jsonSafe(await this.startQr(input ?? {}));
      case 'wecom.qr.poll':
        return jsonSafe(await this.pollQr(input?.scode));
      case 'wecom.qr.cancel':
        this.cancelQr(input?.scode);
        return { ok: true };
      case 'wecom.bind.manual':
        return jsonSafe(await this.bindManual(input ?? {}));
      case 'wecom.conn.secret':
        return jsonSafe(await this.updateSecret(input ?? {}));
      case 'wecom.conn.update':
        return jsonSafe(await this.updateConnection(input ?? {}));
      case 'wecom.conn.remove':
        return jsonSafe(await this.removeConnection(input?.id));
      case 'wecom.conn.connect':
        return jsonSafe(await this.connect(input?.id));
      case 'wecom.conn.disconnect':
        return jsonSafe(this.disconnect(input?.id));
      case 'wecom.conn.test':
        return jsonSafe(await this.testConnection(input?.id));
      case 'wecom.settings.setAutoConnect':
        return jsonSafe(await this.setAutoConnect(input?.value === true));
      case 'wecom.settings.reloadGateway': {
        const settings = await this.reloadSettings('Gateway address updated', { reconnectOnGatewayChange: false });
        let reconnected = 0;
        for (const rt of this.conns.values()) {
          if (!rt.meta.hasSecret && !rt.secret) continue;
          this.disconnect(rt.meta.id);
          await this.connect(rt.meta.id).catch(() => {});
          reconnected += 1;
        }
        this.log.info(`Using new gatewayUrl (${settings.gatewayUrl || GATEWAY_DEFAULT}). Reconnected ${reconnected} connections.`);
        return { ok: true, gatewayUrl: settings.gatewayUrl || GATEWAY_DEFAULT, reconnected };
      }
      case 'wecom.settings.reload': {
        const settings = await this.reloadSettings('Panel requested settings reload');
        return { ok: true, settings };
      }
      default:
        throw new Error(`未知的请求：${name}`);
    }
  }
}

// ---------------------------------------------------------------------------
// activate / deactivate
// ---------------------------------------------------------------------------

let CURRENT = null;

export default async function activate(orca) {
  const bridge = new Bridge({ orca });
  CURRENT = bridge;

  const names = [
    'wecom.state',
    'wecom.bots',
    'wecom.logs',
    'wecom.diagnostics',
    'wecom.qr.start',
    'wecom.qr.poll',
    'wecom.qr.cancel',
    'wecom.bind.manual',
    'wecom.conn.secret',
    'wecom.conn.update',
    'wecom.conn.remove',
    'wecom.conn.connect',
    'wecom.conn.disconnect',
    'wecom.conn.test',
    'wecom.settings.setAutoConnect',
    'wecom.settings.reload',
    'wecom.settings.reloadGateway',
  ];
  for (const name of names) {
    orca.panels.handle(name, async (input) => jsonSafe(await bridge.handle(name, input ?? {})));
  }

  try {
    orca.commands.register('wecom.status', async () => {
      const s = await bridge.snapshot();
      const rows = s.connections.map((c) => `${c.name}: ${c.status} (queued ${c.queue})`).join(' / ');
      return `BotRelay · ${s.online}/${s.total} online · callback port ${s.callbackPort ?? 'not running'} · ${rows || 'no connections'} · MCP=${s.mcpPath}`;
    });
    orca.commands.register('wecom.connect', async () => {
      const ids = [...bridge.conns.keys()];
      for (const id of ids) await bridge.connect(id).catch(() => {});
      return `已发起连接：${ids.length} 条`;
    });
    orca.commands.register('wecom.disconnect', async () => {
      const ids = [...bridge.conns.keys()];
      for (const id of ids) bridge.disconnect(id);
      return `已断开：${ids.length} 条`;
    });
    orca.commands.register('wecom.diagnostics', async () => JSON.stringify(bridge.diagnostics(), null, 2));
  } catch (err) {
    bridge.log.warn(`Could not register commands: ${formatError(err)}`);
  }

  try {
    await bridge.start();
  } catch (err) {
    bridge.log.error(`Plugin startup failed: ${formatError(err)}`);
  }
  return bridge;
}

export function deactivate() {
  const b = CURRENT;
  CURRENT = null;
  if (b) return b.stop().catch(() => {});
  return undefined;
}

export { Bridge as BridgeClass, statusLabel, CONN_STATUS };
