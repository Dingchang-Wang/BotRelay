// wecom-connector — 企业微信「API 模式智能机器人（长连接）」连接器（Orca 插件）。
//
// 体验对标内置飞书连接器：
//   面板选 Orca Bot → 扫码创建企微机器人 → 自动注册 MCP 工具 / 创建自动化 / 取回 webhook URL（全自动）
//   → 长连接上线 → 消息入队派发 → 流式进度 / 最终回复 / 提问交互 / 「谁可以提问」/ 脱敏诊断。
//
// 架构：
//   入站企微消息 → 去重 → 权限（owner / 白名单）→ 待回答问题 → 文本校验 → 入队 → 流式回执 →
//   FIFO 派发（每条连接串行，默认在途 1）→ POST Orca Bot 的 webhook.call 自动化 →
//   Bot 通过 MCP（scripts/mcp-bridge.mjs）回调本地 HTTP → 结果回到企微。

import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { promises as fs } from 'node:fs';
import { randomInt } from 'node:crypto';

import { LogRing } from './lib/log.mjs';
import { Queue } from './lib/queue.mjs';
import { WeComConn, CONN_STATUS, statusLabel, GATEWAY_DEFAULT } from './lib/wecom-connection.mjs';
import { postToBotWebhook, buildDispatchPayload, describeDispatchResult } from './lib/webhook.mjs';
import { startCallbackServer } from './lib/callback-server.mjs';
import { writeRuntimeDescriptor, removeRuntimeDescriptor, installMcpBridge, mcpBridgePath, runtimeDir } from './lib/runtime.mjs';
import { requestQrCode, pollQrCode, QR_TTL_MS, QR_POLL_INTERVAL_MS } from './lib/qr.mjs';
import { appendRound, buildHistory, normalizeRounds } from './lib/history.mjs';
import { qrToSvg } from './lib/qrcode.mjs';
import {
  maskId, maskUrl, redact, formatError, newConnectionId, jsonSafe, isoNow,
  splitList, clampInt, clockText,
} from './lib/util.mjs';
import {
  provisionConnection, makeSteps, snapshotSteps, buildAutomationName, MCP_TOOL_NAME,
  AUTO_PROMPT, TRIGGER_SPEC, TRIGGER_PICK,
} from './lib/provision.mjs';
import * as cliApiDefault from './lib/orca-cli.mjs';
import { callRuntimeRpc, defaultUserDataPath } from './lib/orca-rpc.mjs';
import {
  mediaPartsOf, saveInboundAttachments, sniffFileType, isImageName, sanitizeFileName,
  MAX_INBOUND_ATTACHMENTS, MAX_OUTBOUND_FILE_BYTES, MAX_IMAGE_BYTES, STREAM_SAFE_MS,
} from './lib/media.mjs';
import { buildAskCard, buildResultCard, buildStopCard, newTaskId } from './lib/cards.mjs';

export const PLUGIN_VERSION = '1.0.5';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

// ---------------------------------------------------------------------------
// 存储键（storage:own 只放非密状态；secret / webhook URL 放 secrets:own）
// ---------------------------------------------------------------------------

export const K = {
  CONNECTIONS: 'wecom.connections',
  QUEUE_PREFIX: 'wecom.queue.',
  DEDUPE_PREFIX: 'wecom.dedupe.',
  HISTORY_PREFIX: 'wecom.history.',
  SECRET_PREFIX: 'wecom.botSecret.',
  WEBHOOK_PREFIX: 'wecom.webhookUrl.',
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
export const MAX_ANSWER_CHARS = 16000;
/** 流式 content 上限 20480 字节（留安全余量）；超过则改走 reply.md 附件，避免静默截断。 */
export const MAX_STREAM_BYTES = 19000;
export const MAX_SEEN_PEOPLE = 50;
export const MAX_CONTEXT_LINES = 20;
export const MAX_CONTEXT_CHATS = 200;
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
    requestTimeoutSec: clampInt(s.requestTimeoutSec, 60, 3600, SETTING_DEFAULTS.requestTimeoutSec),
    askTimeoutSec: clampInt(s.askTimeoutSec, 30, 3600, SETTING_DEFAULTS.askTimeoutSec),
    queueConcurrency: clampInt(s.queueConcurrency, 1, 3, SETTING_DEFAULTS.queueConcurrency),
    pushProgress: s.pushProgress !== false,
    autoConnect: s.autoConnect !== false,
    groupWelcome: typeof s.groupWelcome === 'string' ? s.groupWelcome : '',
  };
}

// ---------------------------------------------------------------------------
// 纯逻辑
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

export function receiptText(headCount) {
  return headCount > 0 ? `已收到，正在排队（前面还有 ${headCount} 条）…` : '已收到，正在处理…';
}

export function senderOf(body) {
  const id = String(body?.from?.userid ?? body?.userid ?? '').trim();
  const name = String(body?.from?.name ?? body?.from?.alias ?? id ?? '').trim();
  return { id, name };
}

export function isAllowedSender(meta, senderId) {
  const id = String(senderId ?? '').trim();
  if (!id) return false;
  if (!meta.ownerUserId) return true; // 尚无 owner：首条消息自动认领
  if (id === meta.ownerUserId) return true;
  return Array.isArray(meta.allowedUsers) && meta.allowedUsers.includes(id);
}

/** 解析用户对 wecom_ask 的回复：序号映射到选项，否则返回原文本。 */
export function parseAskReply(text, options = []) {
  const raw = String(text ?? '').trim();
  const list = Array.isArray(options) ? options : [];
  if (list.length > 0) {
    const m = /^(\d{1,2})[.、)）]?$/.exec(raw);
    if (m) {
      const idx = Number(m[1]) - 1;
      if (idx >= 0 && idx < list.length) return { answer: list[idx], optionIndex: idx };
    }
    const exact = list.findIndex((o) => String(o) === raw);
    if (exact >= 0) return { answer: list[exact], optionIndex: exact };
  }
  return { answer: raw };
}

/** 新 6 位配对码（用于私聊 `pair 123456` 重新绑定所有者）。 */
export function newPairingCode() {
  return String(randomInt(100000, 1000000));
}

/** 群聊开头的 @ 机器人 mention 剥离（仅剥离开头一个）。 */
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
  return [...new Set(list.map((s) => String(s ?? '').trim()).filter(Boolean))].slice(0, 200);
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
// 运行时容器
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
    this.rpcCall = deps.rpcCall ?? ((method, params) => callRuntimeRpc(method, params));
    this.provisionImpl = deps.provisionImpl ?? provisionConnection;
    this.cancelRunImpl = deps.cancelRunImpl ?? ((rt, requestId) => this.#cancelAutomationRunDefault(rt, requestId));
    this.sleepImpl = deps.sleepImpl ?? ((ms) => new Promise((r) => setTimeout(r, ms)));
    this.mcpPath = deps.mcpPath ?? mcpBridgePath();
    this.userDataPath = deps.userDataPath ?? defaultUserDataPath();
    this.startedAt = this.now();

    this.log = new LogRing({
      sink: (line) => { try { this.orca?.log?.(line); } catch { /* 已卸载 */ } },
      extraSecrets: () => [...this.#secretCache.values()],
    });
    this.cliApi = deps.cliApi ?? cliApiDefault.createOrcaApi({
      cli: this.cliPath,
      rpcCall: this.rpcCall,
      log: this.log,
    });

    this.conns = new Map();
    this.qrSessions = new Map();
    this.tombstones = new Map();
    this.apiErrors = [];
    this.botsCache = { at: 0, bots: null };
    this.attachmentsRoot = deps.attachmentsRoot ?? path.join(runtimeDir(), 'attachments');
    this.outboxRoot = deps.outboxRoot ?? path.join(runtimeDir(), 'outbox');
    this.activeOutboundPaths = new Set();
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

  // ------------------------------------------------------------------ 启停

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
          this.drain(rt).catch((err) => this.log.error(`[${rt.meta.name}] 补派发失败：${formatError(err)}`));
        }
      }
    }, 1000);
    this.drainTimer?.unref?.();
    this.sweepTimer = this.timers.setInterval(() => { this.sweep().catch((e) => this.log.error(`巡检失败：${formatError(e)}`)); }, 5000);
    this.sweepTimer?.unref?.();
    this.#subscribeSettings();
    // 升级旧连接对应的自动化（新增字段 prompt/pick），不阻塞启动
    if (typeof this.cliApi.syncAutomation === 'function') {
      for (const rt of this.conns.values()) {
        if (!rt.meta.automationId) continue;
        this.cliApi.syncAutomation(rt.meta.automationId, {
          prompt: AUTO_PROMPT,
          triggerSpec: TRIGGER_SPEC,
          requiredPick: TRIGGER_PICK,
        }).then((updated) => {
          if (updated) this.log.info(`[${rt.meta.name}] 已升级自动化配置（prompt / pick 字段）。`);
        }).catch(() => {});
      }
    }
    this.log.info(`插件已启动 · 版本 ${PLUGIN_VERSION} · 连接 ${this.conns.size} 条 · MCP=${this.mcpPath}`);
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
      for (const ask of rt.pendingAsks.values()) {
        this.timers.clearTimeout(ask.timer);
        try { ask.resolve({ ok: false, error: '插件已停止' }); } catch { /* ignore */ }
      }
      rt.pendingAsks.clear();
      try { rt.conn?.stop(); } catch { /* ignore */ }
      rt.conn = null;
    }
    if (this.callback) {
      await this.callback.close().catch(() => {});
      this.callback = null;
    }
    await removeRuntimeDescriptor().catch(() => {});
    this.log.info('插件已停止。');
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
        this.log.warn(`读取设置 ${key} 失败，使用默认值：${formatError(err)}`);
      }
    }));
    return out;
  }

  #subscribeSettings() {
    const api = this.orca?.settings;
    if (!api || typeof api.onDidChange !== 'function') return;
    try {
      this.settingsSubscription = api.onDidChange(() => {
        this.reloadSettings('Orca 设置已变更').catch((err) => this.log.warn(`重读设置失败：${formatError(err)}`));
      });
    } catch (err) {
      this.log.warn(`订阅设置变化失败（不影响使用）：${formatError(err)}`);
    }
  }

  async reloadSettings(reason = '设置已重载', { reconnectOnGatewayChange = true } = {}) {
    const before = { ...this.settings };
    const raw = await this.#readSettings();
    const gwProblem = gatewayUrlProblem(raw.gatewayUrl);
    if (gwProblem) this.log.warn(`设置 gatewayUrl 无效（${gwProblem}），已回退默认网关 ${GATEWAY_DEFAULT}。`);
    this.settings = normalizeSettings(raw);
    for (const rt of this.conns.values()) rt.queue.concurrency = this.settings.queueConcurrency;
    if (before.queueConcurrency !== this.settings.queueConcurrency) {
      this.log.info(`${reason}：每条连接并发 ${before.queueConcurrency} → ${this.settings.queueConcurrency}`);
    } else {
      this.log.info(`${reason}：已重读设置。`);
    }
    if (reconnectOnGatewayChange && before.gatewayUrl !== this.settings.gatewayUrl) {
      let reconnected = 0;
      for (const rt of this.conns.values()) {
        if (!rt.meta.hasSecret && !rt.secret) continue;
        this.disconnect(rt.meta.id);
        await this.connect(rt.meta.id).catch(() => {});
        reconnected += 1;
      }
      this.log.info(`网关地址已变更，已重连 ${reconnected} 条连接（${this.settings.gatewayUrl || GATEWAY_DEFAULT}）。`);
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
      this.log.error(`读取连接列表失败：${formatError(err)}`);
    }
    for (const meta of list) {
      if (!meta || typeof meta !== 'object' || !meta.id) continue;
      let secret = null;
      try { secret = await this.orca.secrets.get(K.SECRET_PREFIX + meta.id); } catch { /* 密钥库不可用 */ }
      if (secret) this.#secretCache.set(meta.id, secret);
      const rt = this.#newRuntime({
        meta: {
          ...meta,
          allowedUsers: normalizeAllowedUsers(meta.allowedUsers),
          seenPeople: normalizeSeenPeople(meta.seenPeople),
          pairingCode: /^\d{6}$/.test(String(meta.pairingCode ?? '')) ? String(meta.pairingCode) : newPairingCode(),
          hasSecret: Boolean(secret),
        },
        secret,
        webhookUrl: await this.#readWebhook(meta.id),
      });
      await this.#restoreQueue(rt);
      this.conns.set(meta.id, rt);
    }
  }

  #newRuntime({ meta, secret, webhookUrl }) {
    const rt = {
      meta,
      secret,
      webhookUrl: webhookUrl || '',
      conn: null,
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
      contextLines: new Map(),
      chatSends: new Map(),
      hourSends: [],
      history: null,
      rebootNotices: [],
      settling: new Set(),
    };
    return rt;
  }

  async #readWebhook(connectionId) {
    try { return (await this.orca.secrets.get(K.WEBHOOK_PREFIX + connectionId)) || ''; } catch { return ''; }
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

  #enqueueStorageWrite(chains, chainKey, storageKey, value, canWrite = () => true) {
    const previous = chains.get(chainKey) ?? Promise.resolve();
    const next = previous.catch(() => {}).then(() => canWrite() ? this.orca.storage.set(storageKey, value) : undefined);
    chains.set(chainKey, next);
    next.then(() => {}, () => {}).then(() => {
      if (chains.get(chainKey) === next) chains.delete(chainKey);
    });
    return next;
  }

  async #persistQueue(connectionId, items) {
    const rt = this.conns.get(connectionId);
    if (!rt || rt.removing) return Promise.resolve();
    const snapshot = jsonSafe(items);
    const next = this.#enqueueStorageWrite(
      this.queuePersistChains,
      connectionId,
      K.QUEUE_PREFIX + connectionId,
      snapshot,
      () => this.conns.has(connectionId) && !this.conns.get(connectionId)?.removing,
    );
    next.catch((err) => this.log.warn(`[queue] persistence failed: ${formatError(err)}`));
    return next;
  }

  async #restoreQueue(rt) {
    let saved = null;
    try { saved = await this.orca.storage.get(K.QUEUE_PREFIX + rt.meta.id); } catch { /* ignore */ }
    if (!Array.isArray(saved) || saved.length === 0) return;
    const interrupted = [];
    const keep = [];
    for (const it of saved) {
      if (!it || typeof it !== 'object' || !it.request_id) continue;
      if (it.state === 'dispatched' || it.state === 'dispatching') { interrupted.push(it); continue; }
      keep.push({ ...it, state: 'pending', stream: null });
    }
    rt.queue.restore(keep);
    if (interrupted.length) {
      this.log.warn(
        `[${rt.meta.name}] 插件重启：${interrupted.length} 条已派发但未回传的请求被丢弃（避免重复执行），将尽力通知企微「请重发」。`,
      );
      rt.rebootNotices = interrupted.map((it) => it.chat_key);
    }
    if (keep.length) this.log.info(`[${rt.meta.name}] 恢复 ${keep.length} 条未派发请求，将重新派发。`);
  }

  async #startCallbackServer() {
    const port = this.settings.callbackPort;
    try {
      this.callback = await startCallbackServer({
        port,
        handler: {
          progress: (p) => this.onProgress(p),
          complete: (p) => this.onComplete(p),
          fail: (p) => this.onFail(p),
          ask: (p) => this.onAsk(p),
          sendFile: (p) => this.onSendFile(p),
        },
        log: this.log,
      });
    } catch (err) {
      this.log.error(`本地回调服务启动失败（端口 ${port}）：${formatError(err)}。请在设置里换一个 callbackPort 或改为 0。`);
      return;
    }
    try {
      await writeRuntimeDescriptor({ callbackUrl: this.callback.url, token: this.callback.token, version: PLUGIN_VERSION });
      this.log.info(`本地回调服务已启动：127.0.0.1:${this.callback.port}（runtime.json 已更新）`);
    } catch (err) {
      this.log.error(`写入 runtime.json 失败：${formatError(err)}`);
    }
  }

  async #installMcpBridge() {
    try {
      const r = await installMcpBridge(this.mcpSourcePath);
      this.log.info(`MCP 桥稳定副本${r.written ? '已更新' : '已就绪'}：${r.path}`);
    } catch (err) {
      this.log.warn(`复制 MCP 桥到稳定路径失败：${formatError(err)}。`);
    }
  }

  // ------------------------------------------------------------ 连接生命周期

  async connect(connectionId) {
    const rt = this.conns.get(connectionId);
    if (!rt) throw new Error(`连接不存在：${connectionId}`);
    if (!rt.secret) {
      const secret = await this.orca.secrets.get(K.SECRET_PREFIX + connectionId).catch(() => null);
      rt.secret = secret || null;
    }
    if (!rt.secret) {
      this.log.error(`[${rt.meta.name}] 无法连接：缺少 Secret（密钥库不可用或已被删除），请重新绑定。`);
      return { ok: false, error: '缺少 Secret' };
    }
    if (!rt.webhookUrl) rt.webhookUrl = await this.#readWebhook(connectionId);

    if (!rt.conn) {
      rt.conn = new WeComConn({
        connectionId: rt.meta.id,
        botId: rt.meta.botId,
        secret: rt.secret,
        label: rt.meta.name,
        gateway: this.settings.gatewayUrl || GATEWAY_DEFAULT,
        onCallback: (kind, body, headers) => this.onCallback(rt, kind, body, headers),
        onApiError: (info) => this.#recordApiError(rt, info),
        onStatus: (status, detail) => {
          this.#broadcastStatus();
          if (status === CONN_STATUS.AUTH_FAILED) {
            this.notify(`[${rt.meta.name}] 企业微信认证失败`, detail || '请检查 BotID 与 Secret，或重新扫码绑定');
          }
          if (status === CONN_STATUS.ONLINE) {
            this.drain(rt).catch(() => {});
            this.#sendRebootNotices(rt).catch(() => {});
          }
        },
        log: this.log,
        now: this.now,
        ...(this.SocketImpl ? { SocketImpl: this.SocketImpl } : {}),
      });
    } else {
      rt.conn.update({ botId: rt.meta.botId, secret: rt.secret, label: rt.meta.name });
    }
    rt.conn.start();
    return { ok: true };
  }

  disconnect(connectionId) {
    const rt = this.conns.get(connectionId);
    if (!rt) return { ok: false, error: '连接不存在' };
    rt.conn?.stop();
    rt.conn = null;
    this.#broadcastStatus();
    return { ok: true };
  }

  async #sendRebootNotices(rt) {
    const list = rt.rebootNotices;
    if (!Array.isArray(list) || list.length === 0) return;
    rt.rebootNotices = [];
    for (const chatKey of list) {
      await this.#sendToChat(rt, chatKey, '⚠️ 插件重启，任务中断，请重发');
    }
  }

  async #sendToChat(rt, chatKey, text) {
    if (!rt?.conn?.online) return { ok: false, error: '连接不在线' };
    const chatid = chatIdOf(chatKey);
    if (!chatid) return { ok: false, error: 'chatKey 无效' };
    const gate = await this.#waitSendSlot(rt, chatKey);
    if (!gate.ok) return gate;
    for (let attempt = 0; attempt < 2; attempt++) {
      const r = await rt.conn.sendMarkdown(chatid, text);
      if (r?.ok) return { ok: true };
      if (attempt === 0) await this.sleepImpl(600);
    }
    const r = await rt.conn.sendMarkdown(chatid, text);
    if (r?.ok) return { ok: true };
    this.#recordApiError(rt, { cmd: 'aibot_send_msg', errcode: r?.errcode ?? -1, errmsg: r?.errmsg || 'send failed' });
    return { ok: false, error: r?.errmsg || `errcode ${r?.errcode}` };
  }

  #recordApiError(rt, info) {
    const entry = {
      at: this.now(),
      connectionIdMasked: rt?.meta?.id ? maskId(rt.meta.id, 4, 4) : '',
      cmd: String(info?.cmd ?? 'unknown').slice(0, 40),
      errcode: info?.errcode ?? null,
      errmsg: redact(String(info?.errmsg ?? '')).slice(0, 120),
    };
    this.apiErrors.push(entry);
    if (this.apiErrors.length > 20) this.apiErrors.splice(0, this.apiErrors.length - 20);
  }

  /** 每会话 28 条/分钟、每个机器人连接约 950 条/小时 的发送节流。 */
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

  async #sendFileBuffer(rt, chatKey, buffer, rawName) {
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
      const uploaded = await rt.conn.uploadMedia(buffer, { type, filename: name });
      let r = await rt.conn.sendMedia(chatIdOf(chatKey), type, uploaded.media_id);
      if (!r?.ok && type === 'image') {
        // 图片发送被拒时降级为文件发送
        const up2 = await rt.conn.uploadMedia(buffer, { type: 'file', filename: name });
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
   * 出站文件白名单：只允许发送附件目录（用户发来的附件）与 outbox 目录内的文件，
   * 防止被提示注入的 Bot 读取本机任意敏感文件外传。使用 realpath 防符号链接逃逸。
   */
  async #resolveAllowedOutboundPath(p) {
    const abs = path.resolve(p);
    let real;
    try { real = await fs.realpath(abs); } catch { return { error: '文件不存在或无法读取' }; }
    const roots = [];
    for (const root of [this.outboxRoot, this.attachmentsRoot]) {
      try {
        await fs.mkdir(root, { recursive: true, mode: 0o700 });
        roots.push(await fs.realpath(root));
      } catch { /* ignore missing root */ }
    }
    const norm = (s) => (process.platform === 'win32' ? s.toLowerCase() : s);
    const target = norm(real);
    const sep = path.sep;
    const allowed = roots.some((r) => {
      const rn = norm(r);
      const prefix = rn.endsWith(sep) ? rn : `${rn}${sep}`;
      return target === rn || target.startsWith(prefix);
    });
    if (!allowed) {
      return { error: `仅允许发送附件目录或 outbox 目录内的文件（请先把文件复制到 ${this.outboxRoot}）` };
    }
    return { path: real };
  }

  async #sendFileToChat(rt, chatKey, filePath, nameHint) {
    const p = String(filePath ?? '').trim();
    if (!p) return { ok: false, error: 'path is required' };
    const resolved = await this.#resolveAllowedOutboundPath(p);
    if (resolved.error) return { ok: false, error: resolved.error };
    const realPath = resolved.path;
    let stat;
    try { stat = await fs.stat(realPath); } catch { return { ok: false, error: '文件不存在或无法读取' }; }
    if (!stat.isFile()) return { ok: false, error: '不是文件' };
    if (stat.size > MAX_OUTBOUND_FILE_BYTES) return { ok: false, error: '文件超过 20MB 上限' };
    let buffer;
    try { buffer = await fs.readFile(realPath); } catch { return { ok: false, error: '读取文件失败' }; }
    this.activeOutboundPaths.add(realPath);
    try {
      return await this.#sendFileBuffer(rt, chatKey, buffer, nameHint || path.basename(realPath));
    } finally {
      this.activeOutboundPaths.delete(realPath);
    }
  }

  /** 清理入站附件：超过 TTL 或超过总容量上限时删除最旧的目录。 */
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
    const protectedAttachments = new Set();
    for (const rt of this.conns.values()) {
      for (const item of rt.queue.items) {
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
    const collect = async (dir) => {
      const entries = await fs.readdir(dir, { withFileTypes: true }).catch(() => []);
      for (const entry of entries) {
        const p = path.join(dir, entry.name);
        const st = await fs.stat(p).catch(() => null);
        if (!st) continue;
        if (entry.isDirectory()) await collect(p);
        else if (st.isFile()) outbox.push({ path: p, mtime: st.mtimeMs, size: st.size });
      }
    };
    await collect(this.outboxRoot);
    let outboxBytes = outbox.reduce((n, e) => n + e.size, 0);
    const keep = [];
    for (const entry of outbox) {
      if (this.activeOutboundPaths.has(entry.path)) keep.push(entry);
      else if (now - entry.mtime > OUTBOX_TTL_MS) {
        await fs.rm(entry.path, { force: true }).catch(() => {});
        outboxBytes -= entry.size;
        removed += 1;
      } else keep.push(entry);
    }
    keep.sort((a, b) => a.mtime - b.mtime);
    for (const entry of keep) {
      if (outboxBytes <= OUTBOX_MAX_BYTES) break;
      if (this.activeOutboundPaths.has(entry.path)) continue;
      await fs.rm(entry.path, { force: true }).catch(() => {});
      outboxBytes -= entry.size;
      removed += 1;
    }
    return { removed, remainingBytes: total, outboxBytes };
  }

  // ------------------------------------------------------------ 入站消息

  async #listBotsCached(force = false) {
    if (!force && this.botsCache.bots && this.now() - this.botsCache.at < 15000) {
      return this.botsCache.bots;
    }
    const bots = await this.cliApi.listBots(this.cliPath);
    this.botsCache = { at: this.now(), bots };
    return bots;
  }

  #recordSeen(rt, sender) {
    if (!sender.id) return;
    const list = Array.isArray(rt.meta.seenPeople) ? rt.meta.seenPeople : [];
    const existing = list.find((p) => p.id === sender.id);
    let changed = false;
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

  #takeContext(rt, chatKey) {
    const lines = rt.contextLines.get(chatKey);
    if (!lines || lines.length === 0) return [];
    rt.contextLines.delete(chatKey);
    return lines.slice(-MAX_CONTEXT_LINES);
  }

  #pushContext(rt, chatKey, line) {
    const list = rt.contextLines.get(chatKey) ?? [];
    list.push(line);
    while (list.length > MAX_CONTEXT_LINES) list.shift();
    rt.contextLines.set(chatKey, list);
  }

  async onCallback(rt, kind, body, headers) {
    if (kind === 'event') return this.onEvent(rt, body, headers);

    const reqId = callbackReqId(headers);
    const msgid = String(body?.msgid ?? body?.msg_id ?? '').trim();
    const chatKey = chatKeyOf(body);

    if (!chatKey) {
      this.log.warn(`[${rt.meta.name}] 无法识别会话（缺 chatid / userid），忽略该消息。`);
      return;
    }

    const owner = checkGroupOwnership({ chatKey, body, botId: rt.meta.botId });
    if (owner === 'mismatch') {
      this.log.info(`[${rt.meta.name}] 忽略群消息：aibotid=${maskId(body?.aibotid)} 不属于本连接。`);
      return;
    }
    if (owner === 'missing') {
      this.log.warn(`[${rt.meta.name}] 群消息缺少 aibotid 字段，按兼容模式放行。`);
    }

    if (!(await this.#seenOnce(rt, msgid))) {
      this.log.info(`[${rt.meta.name}] 重复消息已忽略（msgid=${maskId(msgid, 6, 4)}）。`);
      return;
    }

    const sender = senderOf(body);
    const msgtype = msgTypeOf(body);
    const rawText = textOf(body) || (msgtype === 'voice' ? String(body?.voice?.content ?? '') : '');
    this.#recordSeen(rt, sender);

    // 配对码：私聊发送 `pair <6位配对码>` 可重新绑定所有者（对标飞书手动绑定）
    if (chatTypeOf(chatKey) === 'single' && msgtype === 'text') {
      const m = /^pair\s+(\d{6})$/i.exec(rawText.trim());
      if (m && rt.meta.pairingCode && m[1] === rt.meta.pairingCode) {
        rt.meta.ownerUserId = sender.id;
        rt.meta.ownerName = sender.name || sender.id;
        rt.meta.pairingCode = newPairingCode();
        await this.#persistConnections();
        this.log.info(`[${rt.meta.name}] 已通过配对码绑定所有者：${maskId(sender.id)}`);
        await this.#respondPlain(rt, reqId, '已通过配对码绑定为所有者。');
        this.#broadcastStatus();
        return;
      }
    }

    // 首个发消息的人自动成为 owner
    if (sender.id && !rt.meta.ownerUserId) {
      rt.meta.ownerUserId = sender.id;
      rt.meta.ownerName = sender.name || sender.id;
      await this.#persistConnections();
      this.log.info(`[${rt.meta.name}] 已绑定所有者：${maskId(sender.id)}`);
      this.#broadcastStatus();
    }
    if (sender.id && !isAllowedSender(rt.meta, sender.id)) {
      // 群聊里未授权成员的发言只作为上下文缓存，不给指令权（下一次授权提问时随请求带给 Bot）
      if (chatTypeOf(chatKey) === 'group' && rawText.trim()) {
        this.#pushContext(rt, chatKey, {
          sender_id: sender.id,
          sender_name: sender.name || sender.id,
          text: rawText.trim().slice(0, 500),
          at: isoNow(this.now()),
        });
      }
      const last = rt.refusalAt.get(sender.id) ?? 0;
      if (this.now() - last > REFUSAL_THROTTLE_MS) {
        rt.refusalAt.set(sender.id, this.now());
        this.log.info(`[${rt.meta.name}] 用户 ${maskId(sender.id)} 不在「谁可以提问」名单内，已拒绝。`);
        await this.#respondPlain(rt, reqId, '你不在这个机器人允许提问的名单内。请让所有者把你加入「谁可以提问」。');
      }
      return;
    }

    // Bot 暂停时提示并不执行
    try {
      const bots = await this.#listBotsCached();
      const bot = bots.find((b) => b.id === rt.meta.orcaBotId);
      if (bot?.paused) {
        const key = `paused:${chatKey}`;
        if (this.now() - (rt.refusalAt.get(key) ?? 0) > REFUSAL_THROTTLE_MS) {
          rt.refusalAt.set(key, this.now());
          await this.#respondPlain(rt, reqId, `Orca Bot「${bot.name}」当前已暂停，请先恢复后再提问。`);
        }
        return;
      }
    } catch { /* Bot 状态读取失败时放行 */ }

    // 有等待回答的提问：把这条回复交给 wecom_ask
    const pendingAsk = rt.pendingAsks.get(chatKey);
    if (pendingAsk) {
      if (msgtype !== 'text' && msgtype !== 'voice') {
        await this.#respondPlain(rt, reqId, '请用文字或点击按钮回复当前的问题。');
        return;
      }
      if (!rawText.trim()) {
        await this.#respondPlain(rt, reqId, '请用文字或点击按钮回复当前的问题。');
        return;
      }
      this.#settleAsk(rt, chatKey, pendingAsk, rawText);
      await this.#respondPlain(rt, reqId, '已收到，正在继续处理…');
      return;
    }

    // 组装文本 / 入站附件
    let text = '';
    let attachments = [];
    let incomingKind = 'text';
    if (msgtype === 'text') {
      text = textOf(body);
    } else {
      const parts = mediaPartsOf(body);
      if (!parts || parts.kind === 'unsupported') {
        this.log.info(`[${rt.meta.name}] 收到暂不支持的消息类型（${msgtype}），已提示忽略。`);
        await this.#respondPlain(rt, reqId, TEXT_ONLY_REPLY);
        return;
      }
      if (parts.kind === 'voice') {
        text = parts.text;
      } else {
        incomingKind = parts.kind;
        const dir = path.join(
          this.attachmentsRoot,
          String(rt.meta.id).slice(0, 8),
          `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
        );
        const saved = await saveInboundAttachments(parts.items, dir, { fetchImpl: this.fetchImpl });
        if (saved.notice) {
          this.log.warn(`[${rt.meta.name}] 附件提示：${redact(saved.notice)}`);
          await this.#sendToChat(rt, chatKey, saved.notice);
        }
        attachments = saved.files;
        const lines = [];
        if (parts.text) lines.push(parts.text);
        if (saved.promptLines.length) lines.push(saved.promptLines.join('\n'));
        text = lines.join('\n\n').trim();
      }
    }
    if (chatTypeOf(chatKey) === 'group' && text.startsWith('@')) {
      text = stripGroupMention(text);
    }
    if (!text.trim() && attachments.length === 0) {
      await this.#respondPlain(rt, reqId, '消息内容为空，请发送要处理的问题。');
      return;
    }
    if (!rt.webhookUrl) {
      this.log.error(`[${rt.meta.name}] 未配置 Webhook URL，无法派发。`);
      await this.#respondPlain(rt, reqId, '⚠️ 该连接还没有配置 Orca Bot Webhook，请在 Orca 面板里重新扫码或补齐。');
      return;
    }

    const context = this.#takeContext(rt, chatKey);
    const { item, position } = rt.queue.enqueue({
      text: text.trim() || `[${incomingKind} messages]`,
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
    // 注意：queue.enqueue 已触发持久化（异步、不阻塞），这里不再重复 await 写入

    this.log.info(`[${rt.meta.name}] 入队 ${item.request_id.slice(0, 12)}… · ${chatKey} · 排队 ${position}${attachments.length ? ` · 附件 ${attachments.length}` : ''}`);

    // 立即派发，不等流式回执的 ACK（回执与派发并行，缩短首字节延迟）
    if (reqId) {
      const streamId = `stream-${item.request_id}`;
      const stopTaskId = `stop_${item.request_id}`;
      const stream = { reqId, streamId, supported: null, startedAt: this.now(), ack: null, steps: [], stopTaskId };
      item.stream = stream;
      rt.stopCards.set(stopTaskId, { request_id: item.request_id, chatKey });
      if (rt.stopCards.size > 200) rt.stopCards.delete(rt.stopCards.keys().next().value);
      const stopCard = buildStopCard({ taskId: stopTaskId, name: rt.meta.orcaBotName || rt.meta.name });
      stream.ack = (async () => {
        let ack = await rt.conn?.respondStreamWithCard(reqId, streamId, receiptText(position), false, stopCard);
        const cardDelivered = Boolean(ack?.ok);
        if (!ack?.ok) {
          ack = await rt.conn?.respondStream(reqId, streamId, receiptText(position), false);
        }
        if (ack?.ok) {
          stream.supported = true;
        } else {
          stream.supported = false;
          await this.#respondPlain(rt, reqId, receiptText(position));
        }
        if (!cardDelivered && rt.conn?.online) {
          // 旧网关不支持 stream_with_template_card：单独发 Stop 卡片
          await rt.conn.sendTemplateCard(chatIdOf(chatKey), stopCard).catch(() => {});
        }
      })().catch(() => { stream.supported = false; });
    }

    this.drain(rt).catch((err) => this.log.error(`[${rt.meta.name}] 派发异常：${formatError(err)}`));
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
    if (r && !r.ok) this.log.warn(`[${rt.meta.name}] 发送欢迎语失败：${r.errmsg ?? r.errcode}`);
  }

  async #handleTemplateCardEvent(rt, body, headers) {
    const reqId = callbackReqId(headers);
    const ev = body?.event?.template_card_event ?? body?.template_card_event ?? {};
    const eventKey = String(ev.event_key ?? body?.event?.event_key ?? '').trim();
    const taskId = String(ev.task_id ?? body?.event?.task_id ?? '').trim();
    const sender = senderOf(body);
    const allowed = Boolean(sender.id) && isAllowedSender(rt.meta, sender.id);

    // 提问卡片
    const askEntry = rt.asksByTask?.get(taskId);
    if (askEntry) {
      const { chatKey, ask } = askEntry;
      if (!allowed) {
        if (reqId) await rt.conn?.updateTemplateCard(reqId, buildResultCard({ taskId, title: '无权限', desc: '只有所有者或被邀请的人可以回答' }));
        return;
      }
      const m = /^opt_(\d+)$/.exec(eventKey);
      const index = m ? Number(m[1]) : -1;
      if (index < 0 || index >= ask.options.length) {
        if (reqId) await rt.conn?.updateTemplateCard(reqId, buildResultCard({ taskId, title: '无效操作', desc: '该选项不存在' }));
        return;
      }
      rt.pendingAsks.delete(chatKey);
      rt.asksByTask.delete(taskId);
      this.timers.clearTimeout(ask.timer);
      const answer = ask.options[index];
      this.log.info(`[${rt.meta.name}] 收到卡片选择：选项 ${index + 1}`);
      if (reqId) {
        await rt.conn?.updateTemplateCard(reqId, buildResultCard({
          taskId,
          title: '已回复',
          desc: `选择：${answer}`,
          color: 3,
        }));
      }
      ask.resolve({ ok: true, answer, optionIndex: index });
      return;
    }

    // Stop 卡片
    if (taskId.startsWith('stop_') || rt.stopCards?.has(taskId)) {
      const requestId = rt.stopCards?.get(taskId)?.request_id ?? taskId.slice('stop_'.length);
      if (!allowed) {
        if (reqId) await rt.conn?.updateTemplateCard(reqId, buildResultCard({ taskId, title: '无权限', desc: '只有所有者或被邀请的人可以停止' }));
        return;
      }
      const had = this.#stopRequest(rt, requestId);
      if (reqId) {
        await rt.conn?.updateTemplateCard(reqId, buildResultCard({
          taskId,
          title: had ? '已停止' : '已结束',
          desc: had ? '本次任务已停止' : '该任务已经结束',
        }));
      }
      return;
    }

    // 过期/未知卡片
    if (reqId && taskId) {
      await rt.conn?.updateTemplateCard(reqId, buildResultCard({ taskId, title: '已失效', desc: '该操作已过期' }));
    }
    this.log.info(`[${rt.meta.name}] 收到未知卡片事件（task=${maskId(taskId, 6, 4)}）。`);
  }

  #stopRequest(rt, requestId) {
    const item = rt.queue.byRequestId(requestId);
    if (!item) return false;
    rt.queue.remove(requestId);
    this.#cancelPendingAskForRequest(rt, requestId, '任务已停止');
    const stopTaskId = item.stream?.stopTaskId;
    if (stopTaskId) rt.stopCards?.delete(stopTaskId);
    this.#rememberTombstone(requestId);
    rt.progressAt.delete(requestId);
    this.log.info(`[${rt.meta.name}] 用户停止了任务 ${requestId.slice(0, 12)}…`);
    this.#broadcastStatus();
    // 后台尽力取消对应的 Orca 自动化运行（不阻塞卡片更新，按 request_id 精确匹配）
    this.#cancelAutomationRunBestEffort(rt, requestId).catch(() => {});
    this.drain(rt).catch(() => {});
    return true;
  }

  async #cancelAutomationRunBestEffort(rt, requestId) {
    try { await this.cancelRunImpl(rt, requestId); } catch { /* 尽力而为 */ }
  }

  async #cancelAutomationRunDefault(rt, requestId) {
    const automationId = rt.meta.automationId;
    if (!automationId || typeof cliApiDefault.runOrcaCli !== 'function') return;
    const parsed = await cliApiDefault.runOrcaCli(this.cliPath, ['automations', 'runs', '--id', automationId, '--limit', '10', '--json'], { timeoutMs: 8000 });
    const runs = parsed?.result?.runs ?? parsed?.runs ?? [];
    const activeStates = /^(running|queued|starting|dispatched|in_progress)$/i;
    const active = runs.find((r) =>
      activeStates.test(String(r?.status ?? r?.state ?? '')) &&
      (r?.event?.subject === requestId || String(r?.event?.text ?? '').includes(requestId))
    );
    if (!active?.id) return;
    await this.rpcCall('automation.cancelRun', { automationId, runId: active.id }).catch(() => {});
  }

  async #seenOnce(rt, msgid) {
    if (!msgid) return true;
    await this.loadDedupe(rt);
    if (rt.dedupe.has(msgid)) return false;
    rt.dedupe.set(msgid, this.now());
    // 持久化不阻塞热路径；内存表已生效，崩溃最多丢失最近未落盘的去重记录
    const t = this.now();
    for (const [key, ts] of rt.dedupe) if (t - ts > DEDUPE_RETENTION_MS) rt.dedupe.delete(key);
    const rows = [...rt.dedupe.entries()].slice(-MAX_DEDUPE_ENTRIES);
    this.#enqueueStorageWrite(
      this.dedupePersistChains,
      rt.meta.id,
      K.DEDUPE_PREFIX + rt.meta.id,
      rows,
      () => this.conns.has(rt.meta.id) && !rt.removing,
    ).catch((err) => {
      this.log.warn(`[${rt.meta.name}] 去重表持久化失败：${formatError(err)}`);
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

  // ------------------------------------------------------------ 派发

  async drain(rt) {
    if (this.stopped) return;
    if (!rt.conn?.online) return;
    rt.queue.concurrency = this.settings.queueConcurrency;
    await this.loadDedupe(rt);
    const items = rt.queue.takeDispatchable(undefined, rt.queue.activeChatKeys());
    for (const item of items) {
      this.dispatchOne(rt, item.request_id).catch((err) => {
        this.log.error(`[${rt.meta.name}] 派发 ${item.request_id.slice(0, 12)}… 异常：${formatError(err)}`);
        this.finishItem(rt, item.request_id, { notifyText: `⚠️ 无法把消息交给 Orca Bot：${formatError(err)}` });
      });
    }
  }

  async dispatchOne(rt, requestId) {
    const item = rt.queue.byRequestId(requestId);
    if (!item || item.state !== 'pending') return;
    if (!rt.webhookUrl) {
      this.log.error(`[${rt.meta.name}] Webhook URL 缺失，${requestId.slice(0, 12)}… 直接失败。`);
      await this.finishItem(rt, requestId, { notifyText: '⚠️ 无法把消息交给 Orca Bot：该连接没有配置 Webhook URL' });
      return;
    }
    rt.queue.markDispatching(requestId);
    item.bot_label = item.bot_label || rt.meta.orcaBotName || rt.meta.name;
    const payload = buildDispatchPayload(item, await this.#historyFor(rt, item.chat_key));
    const result = await postToBotWebhook(rt.webhookUrl, payload, {
      fetchImpl: this.fetchImpl,
      onAttempt: (n, total) => {
        if (n > 1) this.log.warn(`[${rt.meta.name}] webhook 第 ${n}/${total} 次尝试（${requestId.slice(0, 12)}…）`);
      },
    });
    if (result.ok) {
      rt.queue.markDispatched(requestId);
      this.log.info(`[${rt.meta.name}] 已派发给 Orca Bot「${rt.meta.orcaBotName || '—'}」：${requestId.slice(0, 12)}…（${item.chat_key}）`);
      this.#broadcastStatus();
      return;
    }
    this.log.error(`[${rt.meta.name}] ${describeDispatchResult(result, rt.webhookUrl)}`);
    await this.finishItem(rt, requestId, {
      notifyText: `⚠️ 无法把消息交给 Orca Bot：${redact(result.error)}`,
    });
  }

  async finishItem(rt, requestId, { notifyText = '', logText = '' } = {}) {
    const item = rt.queue.byRequestId(requestId);
    if (!item) return;
    rt.queue.remove(requestId);
    this.#clearStopCard(rt, item);
    this.#cancelPendingAskForRequest(rt, requestId, '请求已结束');
    if (logText) this.log.info(`[${rt.meta.name}] ${logText}`);
    if (notifyText) await this.#sendToChat(rt, item.chat_key, notifyText);
    this.#broadcastStatus();
    this.drain(rt).catch(() => {});
  }

  // ------------------------------------------------------------ 会话历史

  async #historyTable(rt) {
    if (rt.history instanceof Map) return rt.history;
    const table = new Map();
    try {
      const saved = await this.orca.storage.get(K.HISTORY_PREFIX + rt.meta.id);
      if (saved && typeof saved === 'object' && !Array.isArray(saved)) {
        for (const [chatKey, rounds] of Object.entries(saved)) table.set(chatKey, normalizeRounds(rounds));
      }
    } catch (err) {
      this.log.warn(`[${rt.meta.name}] 读取会话历史失败：${formatError(err)}`);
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
    table.set(chatKey, appendRound(table.get(chatKey) ?? [], { user, assistant, at: at || isoNow(this.now()) }));
    // 只保留最近活跃的 200 个会话，避免历史表无限增长
    if (table.size > 200) {
      for (const key of table.keys()) {
        if (table.size <= 200) break;
        table.delete(key);
      }
    }
    // 持久化不阻塞回传热路径（内存表已更新）
    this.#enqueueStorageWrite(
      this.historyPersistChains,
      rt.meta.id,
      K.HISTORY_PREFIX + rt.meta.id,
      jsonSafe(Object.fromEntries(table)),
      () => this.conns.has(rt.meta.id) && !rt.removing,
    ).catch((err) => {
      this.log.warn(`[${rt.meta.name}] 保存会话历史失败：${formatError(err)}`);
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

  // ------------------------------------------------------------ MCP 回调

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

  async onProgress({ request_id, text, stage }) {
    const hit = this.#itemByRequestId(request_id);
    if (!hit) {
      if (this.#isTombstoned(request_id)) return { ok: true, extra: { duplicate: true, pushed: false } };
      return { ...UNKNOWN_REQUEST };
    }
    const { rt, item } = hit;
    const label = stage ? `[${String(stage).slice(0, 40)}] ` : '';
    const snippet = String(text ?? '').trim().slice(0, 3200);
    this.log.info(`[${rt.meta.name}] 进度 ${request_id.slice(0, 12)}…：${label}${redact(snippet.slice(0, 300))}`);
    if (!this.settings.pushProgress) return { ok: true, extra: { pushed: false } };

    const now = this.now();
    const elapsedSec = Math.max(0, Math.round((now - (item.stream?.startedAt || now)) / 1000));
    if (item.stream) {
      item.stream.steps ??= [];
      item.stream.steps.push(`${label}${snippet.slice(0, 160)}`);
      if (item.stream.steps.length > 8) item.stream.steps.splice(0, item.stream.steps.length - 8);
    }
    const stepLines = item.stream?.steps?.length
      ? ['', ...item.stream.steps.slice(-8).map((s) => `- ${s}`)]
      : [];
    const content = `⏳ ${label}${snippet}${stepLines.join('\n')}\n\n_已用时 ${elapsedSec}s_`;
    const last = rt.progressAt.get(request_id) ?? 0;
    if (item.stream?.ack) await item.stream.ack;
    const streamFresh = item.stream?.startedAt && now - item.stream.startedAt < STREAM_SAFE_MS;

    // 优先用流式占位更新（原地刷新，不刷屏）
    if (item.stream?.reqId && item.stream.supported === true && streamFresh) {
      if (now - last < PROGRESS_THROTTLE_STREAM_MS) return { ok: true, extra: { pushed: false, throttled: true } };
      rt.progressAt.set(request_id, this.now());
      const r = await rt.conn?.respondStream(item.stream.reqId, item.stream.streamId, content, false);
      if (r?.ok) return { ok: true, extra: { pushed: true, stream: true } };
      item.stream.supported = false;
      this.log.warn(`[${rt.meta.name}] 流式进度更新失败（${r?.errmsg ?? r?.errcode ?? 'unknown'}），改用主动推送。`);
    } else if (item.stream && !streamFresh) {
      item.stream.supported = false;
    }

    // 降级：主动推送 markdown（20 秒节流）
    if (now - last < PROGRESS_THROTTLE_MS) return { ok: true, extra: { pushed: false, throttled: true } };
    rt.progressAt.set(request_id, this.now());
    const res = await this.#sendToChat(rt, item.chat_key, content);
    return { ok: true, extra: { pushed: res.ok } };
  }

  #clearStopCard(rt, item) {
    const taskId = item?.stream?.stopTaskId;
    if (taskId) rt.stopCards?.delete(taskId);
  }

  async #replyFinal(rt, item, content) {
    if (item.stream?.ack) await item.stream.ack;
    const streamFresh = item.stream?.startedAt && this.now() - item.stream.startedAt < STREAM_SAFE_MS;
    if (item.stream?.reqId && item.stream.supported === true && streamFresh) {
      const r = await rt.conn?.respondStream(item.stream.reqId, item.stream.streamId, content, true);
      if (r?.ok) { this.#clearStopCard(rt, item); return { ok: true, via: 'stream' }; }
      item.stream.supported = false;
      this.log.warn(`[${rt.meta.name}] 流式最终回复失败（${r?.errmsg ?? r?.errcode ?? 'unknown'}），改用主动推送。`);
    }
    const out = await this.#sendToChat(rt, item.chat_key, content);
    if (out.ok) this.#clearStopCard(rt, item);
    return out;
  }

  async onComplete({ request_id, answer, files }) {
    const hit = this.#itemByRequestId(request_id);
    if (!hit) {
      if (this.#isTombstoned(request_id)) return { ok: true, extra: { duplicate: true } };
      return { ...UNKNOWN_REQUEST };
    }
    const { rt, item } = hit;
    if (!this.#claimSettlement(rt, request_id)) return { ok: true, extra: { duplicate: true, pending: true } };
    const raw = String(answer ?? '').trim() || '（Bot 没有返回内容）';
    const filePaths = Array.isArray(files)
      ? files.map((f) => String(f ?? '').trim()).filter(Boolean).slice(0, 10)
      : [];
    for (const p of filePaths) {
      const sentFile = await this.#sendFileToChat(rt, item.chat_key, p);
      if (!sentFile.ok) {
        const reason = redact(sentFile.error || '未知原因');
        this.log.error(`[${rt.meta.name}] 发送文件失败：${reason}`);
        this.#releaseSettlement(rt, request_id);
        return { ok: false, status: 502, error: `发送文件失败：${reason}` };
      }
    }
    let text = raw;
    if (raw.length > MAX_ANSWER_CHARS || Buffer.byteLength(raw, 'utf8') > MAX_STREAM_BYTES) {
      // 长回复：发送 reply.md 附件 + 摘要文本（对标飞书 >24KB 的处理），避免流式字节上限截断
      const fres = await this.#sendFileBuffer(rt, item.chat_key, Buffer.from(raw, 'utf8'), 'reply.md');
      if (!fres.ok) {
        const reason = redact(fres.error || '未知原因');
        this.log.error(`[${rt.meta.name}] 发送 reply.md 失败：${reason}`);
        this.#releaseSettlement(rt, request_id);
        return { ok: false, status: 502, error: `发送长回复附件失败：${reason}` };
      }
      text = `${raw.slice(0, 1200)}\n\n…（完整答复较长，已作为 reply.md 附件发送）`;
    }
    this.log.info(`[${rt.meta.name}] 回传结果 ${request_id.slice(0, 12)}…（${raw.length} 字${filePaths.length ? ` + ${filePaths.length} 个文件` : ''}）`);
    const r = await this.#replyFinal(rt, item, text);
    if (!r.ok) {
      const reason = redact(r.error || '未知原因');
      this.log.error(`[${rt.meta.name}] 回传企微失败，答案已保留在队列里等超时处理：${reason}（${item.chat_key}）`);
      this.#releaseSettlement(rt, request_id);
      return { ok: false, status: 502, error: `回传企微失败：${reason}` };
    }
    rt.queue.remove(request_id);
    rt.progressAt.delete(request_id);
    this.#clearStopCard(rt, item);
    this.#cancelPendingAskForRequest(rt, request_id, '请求已完成');
    this.#rememberTombstone(request_id);
    this.#releaseSettlement(rt, request_id);
    await this.#appendHistory(rt, item.chat_key, { user: item.text, assistant: text, at: item.received_at });
    this.#broadcastStatus();
    this.drain(rt).catch(() => {});
    return { ok: true };
  }

  async onSendFile({ request_id, path: filePath, name }) {
    const hit = this.#itemByRequestId(request_id);
    if (!hit) {
      if (this.#isTombstoned(request_id)) return { ok: true, extra: { duplicate: true } };
      return { ...UNKNOWN_REQUEST };
    }
    const { rt, item } = hit;
    const res = await this.#sendFileToChat(rt, item.chat_key, filePath, name);
    if (!res.ok) return { ok: false, status: 502, error: `发送文件失败：${redact(res.error || '未知原因')}` };
    this.log.info(`[${rt.meta.name}] 已发送文件（${res.type}，${res.name}）`);
    return { ok: true, extra: { type: res.type, name: res.name } };
  }

  async onFail({ request_id, error }) {
    const hit = this.#itemByRequestId(request_id);
    if (!hit) {
      if (this.#isTombstoned(request_id)) return { ok: true, extra: { duplicate: true } };
      return { ...UNKNOWN_REQUEST };
    }
    const { rt, item } = hit;
    if (!this.#claimSettlement(rt, request_id)) return { ok: true, extra: { duplicate: true, pending: true } };
    const msg = `❌ 处理失败：${redact(String(error ?? '未知错误').slice(0, 2000))}`;
    this.log.warn(`[${rt.meta.name}] 请求失败 ${request_id.slice(0, 12)}…：${redact(String(error ?? ''))}`);
    const r = await this.#replyFinal(rt, item, msg);
    if (!r.ok) {
      const reason = redact(r.error || '未知原因');
      this.log.error(`[${rt.meta.name}] 失败提示发送失败，队列项保留等超时处理：${reason}（${item.chat_key}）`);
      this.#releaseSettlement(rt, request_id);
      return { ok: false, status: 502, error: `回传企微失败：${reason}` };
    }
    rt.queue.remove(request_id);
    rt.progressAt.delete(request_id);
    this.#clearStopCard(rt, item);
    this.#cancelPendingAskForRequest(rt, request_id, '请求已失败结束');
    this.#rememberTombstone(request_id);
    this.#releaseSettlement(rt, request_id);
    await this.#appendHistory(rt, item.chat_key, { user: item.text, at: item.received_at });
    this.#broadcastStatus();
    this.drain(rt).catch(() => {});
    return { ok: true };
  }

  // ------------------------------------------------------------ 提问（wecom_ask）

  async onAsk({ request_id, question, options }) {
    const hit = this.#itemByRequestId(request_id);
    if (!hit) {
      if (this.#isTombstoned(request_id)) return { ok: true, extra: { closed: true, error: '请求已结束' } };
      return { ...UNKNOWN_REQUEST };
    }
    const { rt, item } = hit;
    const q = String(question ?? '').trim();
    if (!q) return { ok: false, status: 400, error: 'question is required' };
    const opts = Array.isArray(options)
      ? options.map((o) => String(o ?? '').trim()).filter(Boolean).slice(0, 10)
      : [];
    if (rt.pendingAsks.has(item.chat_key)) {
      return { ok: false, status: 409, error: '当前会话已有一个待回答的问题，请等待用户回复' };
    }

    const lines = [`❓ ${q}`];
    if (opts.length > 0) {
      lines.push('');
      opts.forEach((o, i) => lines.push(`${i + 1}. ${o}`));
      lines.push('');
      lines.push('请回复序号，或直接输入你的答案。');
    } else {
      lines.push('');
      lines.push('请直接回复你的答案。');
    }
    const useCard = opts.length >= 1 && opts.length <= 6;
    let taskId = null;
    let sent;
    if (useCard) {
      taskId = newTaskId('ask');
      const card = buildAskCard({ taskId, question: q, options: opts });
      sent = await rt.conn?.sendTemplateCard(chatIdOf(item.chat_key), card);
      if (!sent?.ok) {
        taskId = null;
        sent = await this.#sendToChat(rt, item.chat_key, lines.join('\n'));
      }
    } else {
      sent = await this.#sendToChat(rt, item.chat_key, lines.join('\n'));
    }
    if (!sent?.ok) {
      this.log.error(`[${rt.meta.name}] 提问消息发送失败：${redact(sent?.error || sent?.errmsg || '未知原因')}`);
      return { ok: false, status: 502, error: `发送问题失败：${redact(sent?.error || sent?.errmsg || '未知原因')}` };
    }
    this.log.info(`[${rt.meta.name}] 已向会话提问 ${request_id.slice(0, 12)}…（选项 ${opts.length} 个${taskId ? '，卡片' : ''}）`);

    return await new Promise((resolve) => {
      const timeoutMs = this.settings.askTimeoutSec * 1000;
      const ask = {
        request_id,
        options: opts,
        askedAt: this.now(),
        taskId,
        chatKey: item.chat_key,
        resolve: (result) => {
          if (result?.ok) resolve({ ok: true, extra: { answer: result.answer, ...(result.optionIndex !== undefined ? { optionIndex: result.optionIndex } : {}) } });
          else resolve({ ok: false, status: result?.status ?? 408, error: result?.error ?? '用户未回答' });
        },
        timer: null,
      };
      ask.timer = this.timers.setTimeout(() => {
        if (rt.pendingAsks.get(item.chat_key) === ask) {
          rt.pendingAsks.delete(item.chat_key);
          if (taskId) rt.asksByTask?.delete(taskId);
          this.log.warn(`[${rt.meta.name}] 提问等待超时（${this.settings.askTimeoutSec}s）：${request_id.slice(0, 12)}…`);
          ask.resolve({ ok: false, status: 408, error: `用户未在 ${this.settings.askTimeoutSec} 秒内回答` });
        }
      }, timeoutMs);
      ask.timer?.unref?.();
      rt.pendingAsks.set(item.chat_key, ask);
      if (taskId) rt.asksByTask?.set(taskId, { chatKey: item.chat_key, ask });
    });
  }

  #settleAsk(rt, chatKey, ask, text) {
    const entry = rt.pendingAsks.get(chatKey);
    if (!entry || entry !== ask) return;
    rt.pendingAsks.delete(chatKey);
    if (ask.taskId) rt.asksByTask?.delete(ask.taskId);
    this.timers.clearTimeout(ask.timer);
    const parsed = parseAskReply(text, ask.options);
    this.log.info(`[${rt.meta.name}] 收到用户对提问的回答（${parsed.optionIndex !== undefined ? `选项 ${parsed.optionIndex + 1}` : `${parsed.answer.length} 字`}）`);
    ask.resolve({ ok: true, answer: parsed.answer, optionIndex: parsed.optionIndex });
  }

  #cancelPendingAskForRequest(rt, requestId, reason) {
    for (const [chatKey, ask] of rt.pendingAsks) {
      if (ask.request_id !== requestId) continue;
      rt.pendingAsks.delete(chatKey);
      if (ask.taskId) rt.asksByTask?.delete(ask.taskId);
      this.timers.clearTimeout(ask.timer);
      try { ask.resolve({ ok: false, status: 410, error: reason }); } catch { /* ignore */ }
    }
  }

  // ------------------------------------------------------------ 巡检

  async sweep() {
    const timeoutMs = this.settings.requestTimeoutSec * 1000;
    for (const rt of this.conns.values()) {
      const pendingAskReqIds = new Set([...rt.pendingAsks.values()].map((a) => a.request_id));
      for (const it of rt.queue.expired(timeoutMs)) {
        // 正在等待用户回答问题时不判超时（ask 自己有时限）
        if (pendingAskReqIds.has(it.request_id)) continue;
        this.log.warn(`[${rt.meta.name}] 请求超时（${this.settings.requestTimeoutSec}s）：${it.request_id.slice(0, 12)}…`);
        await this.finishItem(rt, it.request_id, { notifyText: '⏱️ 处理超时，请重试' });
      }
      const t = this.now();
      for (const [id, ts] of rt.dedupe) if (t - ts > DEDUPE_RETENTION_MS) rt.dedupe.delete(id);
      // 高流量保护：内存去重表只保留最近 5000 条
      while (rt.dedupe.size > MAX_DEDUPE_ENTRIES) rt.dedupe.delete(rt.dedupe.keys().next().value);
      for (const [id, ts] of rt.progressAt) if (t - ts > timeoutMs) rt.progressAt.delete(id);
      for (const [id, ts] of rt.refusalAt) if (t - ts > REFUSAL_THROTTLE_MS) rt.refusalAt.delete(id);
      // 清理已不存在的 stop 卡片映射，避免无限增长
      for (const [taskId, entry] of rt.stopCards) {
        if (!rt.queue.byRequestId(entry.request_id)) rt.stopCards.delete(taskId);
      }
      // Map 容量保护（群/会话很多时避免内存缓涨）
      if (rt.contextLines.size > MAX_CONTEXT_CHATS) {
        for (const key of rt.contextLines.keys()) {
          if (rt.contextLines.size <= MAX_CONTEXT_CHATS) break;
          rt.contextLines.delete(key);
        }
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
      this.cleanupAttachments({ now }).catch((err) => this.log.warn(`清理附件失败：${formatError(err)}`));
    }
    for (const [scode, sess] of this.qrSessions) {
      if (sess.status === 'success' && sess.successAt && now - sess.successAt > QR_CREDENTIAL_TTL_MS) {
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

  // ------------------------------------------------------------ 扫码绑定

  async startQr(input = {}) {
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
    if (!r.ok) return { ok: false, error: r.error };
    let svg;
    try {
      svg = qrToSvg(r.authUrl);
    } catch (err) {
      return { ok: false, error: `本地生成二维码失败：${formatError(err)}` };
    }
    this.cancelQr(undefined, { silent: true });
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
      steps: [],
      connection: null,
      error: '',
      timer: null,
      polling: false,
    };
    sess.timer = this.timers.setInterval(() => { this.tickQr(r.scode).catch(() => {}); }, QR_POLL_INTERVAL_MS);
    sess.timer?.unref?.();
    this.qrSessions.set(r.scode, sess);
    this.log.info(`已为 Orca Bot「${bot.name}」生成扫码二维码（有效期 5 分钟）。`);
    return this.#qrPayload(sess);
  }

  async pollQr(scode) {
    const sess = this.qrSessions.get(String(scode ?? ''));
    if (!sess) return { ok: false, error: '扫码会话不存在或已过期，请重新生成二维码。' };
    return this.#qrPayload(sess);
  }

  cancelQr(scode, { silent = false } = {}) {
    const ids = scode ? [String(scode)] : [...this.qrSessions.keys()];
    let cancelled = 0;
    for (const id of ids) {
      const sess = this.qrSessions.get(id);
      if (!sess) continue;
      if (sess.status === 'provisioning' || sess.status === 'connected') continue;
      this.timers.clearInterval(sess.timer);
      sess.status = 'cancel';
      sess.secret = '';
      this.qrSessions.delete(id);
      cancelled += 1;
    }
    if (!silent && cancelled) this.log.info('已取消扫码会话。');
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
        this.log.info(`扫码成功：机器人 ${sess.botIdMasked}（Secret 不会回显），开始自动配置 Orca Bot「${sess.orcaBotName}」。`);
        this.#completeQrProvision(sess).catch((err) => this.log.error(`自动配置异常：${formatError(err)}`));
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
      const result = await this.provisionImpl({
        cli: this.cliPath,
        rpcCall: this.rpcCall,
        mcpPath: this.mcpPath,
        bot: { id: sess.orcaBotId, name: sess.orcaBotName },
        connectionName: sess.orcaBotName,
        cliApi: this.cliApi,
        sleepImpl: this.sleepImpl,
        onStep: (steps) => {
          sess.steps = steps;
          const running = steps.find((s) => s.state === 'running');
          if (running) sess.message = `正在${running.label}…`;
        },
      });
      sess.steps = result.steps;
      try {
        const id = await this.#addConnection({
          name: sess.orcaBotName,
          botId: sess.botId,
          secret: sess.secret,
          webhookUrl: result.webhookUrl,
          orcaBotId: sess.orcaBotId,
          orcaBotName: sess.orcaBotName,
          automationId: result.automationId,
          hookId: result.hookId,
          toolName: result.toolName || MCP_TOOL_NAME,
        });
        sess.connection = { id, name: this.conns.get(id)?.meta.name ?? sess.orcaBotName };
        sess.status = 'connected';
        sess.message = '已连接';
        sess.secret = '';
        this.log.info(`[${sess.connection.name}] 扫码绑定完成，已连接 Orca Bot「${sess.orcaBotName}」。`);
        this.notify('企业微信已连接', `${sess.connection.name} → ${sess.orcaBotName}`);
        this.#broadcastStatus();
      } catch (err) {
        // 配置已完成但保存失败：尽量清理刚创建的自动化
        if (result?.automationId) {
          this.cliApi.removeAutomation?.(this.cliPath, result.automationId).catch(() => {});
        }
        throw err;
      }
    } catch (err) {
      sess.status = 'error';
      sess.error = redact(err?.message || formatError(err));
      sess.message = `配置失败：${sess.error}`;
      if (Array.isArray(err?.steps)) sess.steps = err.steps;
      sess.secret = '';
      this.log.error(`自动配置 Orca Bot「${sess.orcaBotName}」失败：${sess.error}`);
    }
  }

  #qrPayload(sess) {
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
      connection: sess.connection,
      error: sess.error || '',
      orcaBotName: sess.orcaBotName,
    };
  }

  // ------------------------------------------------------------ 手动绑定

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
    if ([...this.conns.values()].some((rt) => rt.meta.botId === botId)) {
      return { ok: false, error: '已存在使用同一 BotID 的连接。同一个企微机器人不能同时连在两处。' };
    }
    const connectionName = customName || bot.name;
    let result = null;
    try {
      result = await this.provisionImpl({
        cli: this.cliPath,
        rpcCall: this.rpcCall,
        mcpPath: this.mcpPath,
        bot: { id: bot.id, name: bot.name },
        connectionName,
        cliApi: this.cliApi,
        sleepImpl: this.sleepImpl,
      });
      const id = await this.#addConnection({
        name: connectionName,
        botId,
        secret,
        webhookUrl: result.webhookUrl,
        orcaBotId: bot.id,
        orcaBotName: bot.name,
        automationId: result.automationId,
        hookId: result.hookId,
        toolName: result.toolName || MCP_TOOL_NAME,
      });
      return { ok: true, id, name: this.conns.get(id)?.meta.name ?? connectionName };
    } catch (err) {
      // 本次新建了自动化但连接保存失败：清理孤儿自动化（复用的旧自动化不能删）
      if (result?.automationId && !result.reusedAutomation) {
        try { await this.cliApi.removeAutomation?.(this.cliPath, result.automationId); } catch { /* best effort */ }
      }
      return { ok: false, error: redact(err?.message || formatError(err)), steps: err?.steps || [] };
    }
  }

  async #addConnection({ name, botId, secret, webhookUrl, orcaBotId, orcaBotName, automationId, hookId, toolName }) {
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
      automationId,
      hookId,
      toolName: toolName || MCP_TOOL_NAME,
      webhookHint: maskUrl(webhookUrl),
      hasSecret: true,
      hasWebhook: Boolean(webhookUrl),
      ownerUserId: '',
      ownerName: '',
      allowedUsers: [],
      pairingCode: newPairingCode(),
      seenPeople: [],
      detail: '',
      createdAt: isoNow(this.now()),
      updatedAt: isoNow(this.now()),
    };
    await this.orca.secrets.set(K.SECRET_PREFIX + id, secret);
    await this.orca.secrets.set(K.WEBHOOK_PREFIX + id, webhookUrl);
    this.#secretCache.set(id, secret);
    const rt = this.#newRuntime({ meta, secret, webhookUrl });
    rt.dedupeLoaded = true;
    this.conns.set(id, rt);
    await this.#persistConnections();
    this.log.info(`[${finalName}] 已创建连接：机器人 ${maskId(botId)} → Orca Bot「${orcaBotName}」`);
    this.#broadcastStatus();
    await this.connect(id);
    return id;
  }

  async updateConnection(input = {}) {
    const rt = this.conns.get(input.id);
    if (!rt) return { ok: false, error: '连接不存在' };
    if (typeof input.name === 'string' && input.name.trim()) {
      rt.meta.name = uniqueName(input.name.trim().slice(0, 60), [...this.conns.values()].filter((o) => o.meta.id !== rt.meta.id).map((o) => o.meta.name));
    }
    if (input.allowedUsers !== undefined) {
      rt.meta.allowedUsers = normalizeAllowedUsers(input.allowedUsers);
    }
    if (input.resetOwner === true) {
      rt.meta.ownerUserId = '';
      rt.meta.ownerName = '';
      rt.meta.pairingCode = newPairingCode();
    }
    if (input.regeneratePairing === true) {
      rt.meta.pairingCode = newPairingCode();
    }
    if (typeof input.ownerUserId === 'string') {
      rt.meta.ownerUserId = input.ownerUserId.trim().slice(0, 128);
      if (rt.meta.ownerUserId && !rt.meta.ownerName) rt.meta.ownerName = rt.meta.ownerUserId;
      if (!rt.meta.ownerUserId) rt.meta.ownerName = '';
    }
    rt.meta.updatedAt = isoNow(this.now());
    await this.#persistConnections();
    this.log.info(`[${rt.meta.name}] 连接配置已更新。`);
    this.#broadcastStatus();
    return { ok: true, id: rt.meta.id };
  }

  async removeConnection(id) {
    const rt = this.conns.get(id);
    if (!rt) return { ok: false, error: '连接不存在' };
    rt.removing = true;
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
    await this.orca.secrets.delete(K.WEBHOOK_PREFIX + id).catch(() => {});
    await this.orca.storage.delete(K.QUEUE_PREFIX + id).catch(() => {});
    await this.orca.storage.delete(K.DEDUPE_PREFIX + id).catch(() => {});
    await this.orca.storage.delete(K.HISTORY_PREFIX + id).catch(() => {});
    await fs.rm(path.join(this.attachmentsRoot, String(id).slice(0, 8)), { recursive: true, force: true }).catch(() => {});
    this.#secretCache.delete(id);
    this.conns.delete(id);
    if (rt.meta.automationId) {
      try {
        await this.cliApi.removeAutomation?.(this.cliPath, rt.meta.automationId);
        this.log.info(`[${rt.meta.name}] 已移除对应的 Orca 自动化。`);
      } catch (err) {
        this.log.warn(`[${rt.meta.name}] 移除 Orca 自动化失败（可在 Orca 自动化页手动删除）：${formatError(err)}`);
      }
    }
    await this.#persistConnections();
    this.log.info(`[${rt.meta.name}] 连接已删除（同时清除 Secret 与 Webhook URL）。`);
    this.#broadcastStatus();
    return { ok: true };
  }

  async testConnection(id) {
    const rt = this.conns.get(id);
    if (!rt) return { ok: false, error: '连接不存在' };
    if (!rt.webhookUrl) return { ok: false, error: '该连接还没有 Webhook URL' };
    const payload = {
      request_id: `req_test_${this.now().toString(36)}`,
      connection_id: rt.meta.id,
      bot_label: rt.meta.orcaBotName || rt.meta.name,
      chat_key: 'single:__test__',
      chat_type: 'single',
      sender_id: '__test__',
      sender_name: 'Orca 面板测试',
      msgtype: 'text',
      text: '这是一条来自 Orca 企业微信连接器面板的连通性测试消息，无需回复。',
      received_at: new Date(this.now()).toISOString(),
      history: [],
    };
    const result = await postToBotWebhook(rt.webhookUrl, payload, { fetchImpl: this.fetchImpl });
    if (result.ok) this.#rememberTombstone(payload.request_id, TEST_TOMBSTONE_TTL_MS);
    const message = describeDispatchResult(result, rt.webhookUrl);
    this.log[result.ok ? 'info' : 'warn'](`[${rt.meta.name}] 测试：${message}`);
    return { ok: result.ok, message, error: result.ok ? '' : message };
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
      this.log.warn(`保存设置 autoConnect 失败，仅本次运行有效：${formatError(err)}`);
    }
    this.log.info(`自动重连（autoConnect）已切换为${on ? '开' : '关'}` + (persisted ? '（已保存）' : '（未保存）'));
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

  // ------------------------------------------------------------ 面板数据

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
        webhookHint: rt.meta.webhookHint || '',
        automationIdMasked: rt.meta.automationId ? maskId(rt.meta.automationId, 6, 4) : '',
        hookIdMasked: rt.meta.hookId ? maskId(rt.meta.hookId, 4, 4) : '',
        hasSecret: Boolean(rt.secret ?? rt.meta.hasSecret),
        hasWebhook: Boolean(rt.webhookUrl),
        status: snap.status,
        statusLabel: snap.statusLabel,
        detail: [snap.detail, rt.meta.detail].filter(Boolean).join(' · '),
        ownerUserId: rt.meta.ownerUserId ? maskId(rt.meta.ownerUserId) : '',
        ownerUserIdFull: rt.meta.ownerUserId || '',
        ownerName: rt.meta.ownerName || '',
        hasOwner: Boolean(rt.meta.ownerUserId),
        pairingCode: rt.meta.pairingCode || '',
        seenPeople: Array.isArray(rt.meta.seenPeople)
          ? rt.meta.seenPeople.slice(-20).map((p) => ({ id: p.id, name: p.name || '' }))
          : [],
        allowedUsers: Array.isArray(rt.meta.allowedUsers) ? [...rt.meta.allowedUsers] : [],
        queue: rt.queue.pendingCount,
        inflight: rt.queue.inflightCount,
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
        detail: redact(snap.detail || ''),
        lastError: redact(snap.lastError || ''),
        queue: rt.queue.pendingCount,
        inflight: rt.queue.inflightCount,
        hasWebhook: Boolean(rt.webhookUrl),
        hookIdMasked: rt.meta.hookId ? maskId(rt.meta.hookId, 4, 4) : '',
        automationIdMasked: rt.meta.automationId ? maskId(rt.meta.automationId, 6, 4) : '',
        hasOwner: Boolean(rt.meta.ownerUserId),
        allowedCount: Array.isArray(rt.meta.allowedUsers) ? rt.meta.allowedUsers.length : 0,
        transitions: (snap.transitions || []).slice(-20).map((t) => ({
          at: new Date(t.at).toISOString(),
          status: t.status,
          detail: redact(t.detail || ''),
        })),
      };
    });
    return {
      plugin: 'wecom-connector',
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
    } catch { /* 无面板 */ }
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
    const text = s.total === 0 ? '企业微信: 离线' : `企业微信: ${s.online}/${s.total} 在线`;
    const tone = s.online > 0 ? 'success' : (s.total > 0 ? 'warning' : 'neutral');
    try {
      const p = this.orca?.host?.call?.('statusBar.update', { id: 'wecom-status', text, tone });
      if (p && typeof p.catch === 'function') p.catch(() => {});
    } catch { /* 老宿主没有该 API */ }
  }

  notify(title, body) {
    try {
      const p = this.orca?.host?.call?.('notifications.show', { title: `企业微信 ${title}`, body: redact(String(body ?? '')) });
      if (p && typeof p.catch === 'function') p.catch(() => {});
    } catch { /* 忽略 */ }
  }

  // ------------------------------------------------------------ 面板操作入口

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
        const settings = await this.reloadSettings('网关地址已更新', { reconnectOnGatewayChange: false });
        let reconnected = 0;
        for (const rt of this.conns.values()) {
          if (!rt.meta.hasSecret && !rt.secret) continue;
          this.disconnect(rt.meta.id);
          await this.connect(rt.meta.id).catch(() => {});
          reconnected += 1;
        }
        this.log.info(`已按新的 gatewayUrl（${settings.gatewayUrl || GATEWAY_DEFAULT}）重连 ${reconnected} 条连接。`);
        return { ok: true, gatewayUrl: settings.gatewayUrl || GATEWAY_DEFAULT, reconnected };
      }
      case 'wecom.settings.reload': {
        const settings = await this.reloadSettings('面板请求重读设置');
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
      const rows = s.connections.map((c) => `${c.name}: ${c.statusLabel}（队列 ${c.queue}）`).join('；');
      return `${s.statusText} · 回调端口 ${s.callbackPort ?? '未启动'} · ${rows || '还没有连接'} · MCP=${s.mcpPath}`;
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
    bridge.log.warn(`注册命令失败：${formatError(err)}`);
  }

  try {
    await bridge.start();
  } catch (err) {
    bridge.log.error(`插件启动失败：${formatError(err)}`);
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
