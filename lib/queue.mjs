// One persistent FIFO queue per WeCom connection, with bounded in-flight concurrency.
//
// States:
//   pending     - queued and awaiting dispatch
//   dispatching - CLI handoff in progress
//   dispatched  - waiting for an MCP callback
// Remove requests once completed.

import { newRequestId, isoNow } from './util.mjs';

export class Deduper {
  constructor(ttlMs = 24 * 60 * 60 * 1000, now = () => Date.now()) {
    this.ttlMs = ttlMs;
    this.now = now;
    this.map = new Map();
  }

  seenOnce(msgid) {
    const id = String(msgid ?? '').trim();
    if (!id) return true;
    const t = this.now();
    this.#sweep(t);
    if (this.map.has(id)) return false;
    this.map.set(id, t);
    return true;
  }

  #sweep(t) {
    for (const [k, ts] of this.map) {
      if (t - ts > this.ttlMs) this.map.delete(k);
    }
  }
}

export class Queue {
  // One slot per distinct chat, regardless of how many tasks it has waiting.
  #chatCounts = new Map();

  constructor({ connectionId, concurrency = 1, now = () => Date.now(), newId = newRequestId, persist = null } = {}) {
    this.connectionId = connectionId;
    this.concurrency = Math.max(1, Math.trunc(Number(concurrency)) || 1);
    this.now = now;
    this.newId = newId;
    this.persist = persist;
    this.items = [];
  }

  restore(items, { resume = false } = {}) {
    this.items = (Array.isArray(items) ? items : [])
      .filter((it) => it && typeof it === 'object' && it.request_id)
      .map((it) => ({
        ...it,
        // A crash during dispatch is ambiguous. Wait for its callback, never repeat it.
        state: resume && (it.delivery || ['dispatching', 'dispatched'].includes(it.state)) ? 'dispatched' : 'pending',
        stream: resume && it.stream ? { ...it.stream, steps: [] } : null,
      }));
    this.#chatCounts.clear();
    for (const { chat_key } of this.items) {
      this.#chatCounts.set(chat_key, (this.#chatCounts.get(chat_key) ?? 0) + 1);
    }
    return this;
  }

  get pendingCount() {
    return this.items.filter((it) => it.state === 'pending').length;
  }

  get inflightCount() {
    return this.items.filter((it) => it.state === 'dispatching' || it.state === 'dispatched').length;
  }



  enqueue({ text, chatKey, chatType, senderId, senderName, msgid, receivedAt, reqId, msgtype = 'text', attachments = [], context = [] }) {
    const item = {
      request_id: this.newId(),
      connection_id: this.connectionId,
      chat_key: chatKey,
      chat_type: chatType,
      sender_id: senderId || '',
      sender_name: senderName || '',
      text: String(text ?? ''),
      msgtype: String(msgtype || 'text'),
      attachments: Array.isArray(attachments) ? attachments : [],
      context: Array.isArray(context) ? context : [],
      received_at: receivedAt || isoNow(this.now()),
      msgid: msgid || '',
      req_id: reqId || '',
      state: 'pending',
      enqueued_at: this.now(),
      dispatched_at: 0,
      attempts: 0,
      stream: null,
    };
    const position = this.#chatCounts.get(chatKey) ?? 0;
    const waitForSlot = position === 0 && this.#chatCounts.size >= this.concurrency;
    this.#chatCounts.set(chatKey, position + 1);
    this.items.push(item);
    this.#save();
    return { item, position, waitForSlot };
  }

  byRequestId(requestId) {
    return this.items.find((it) => it.request_id === requestId) || null;
  }

  takeDispatchable(limit = this.concurrency, activeChatKeys = null) {
    const out = [];
    let inflight = this.inflightCount;
    const busy = new Set(activeChatKeys ?? []);
    for (const it of this.items) {
      if (inflight >= this.concurrency || out.length >= limit) break;
      if (it.state !== 'pending') continue;
      if (busy.has(it.chat_key)) continue;
      busy.add(it.chat_key);
      out.push(it);
      inflight++;
    }
    return out;
  }

  /** Active chat keys enforce serial execution within a chat and concurrency across chats. */
  activeChatKeys() {
    const set = new Set();
    for (const it of this.items) {
      if (it.state === 'dispatching' || it.state === 'dispatched') set.add(it.chat_key);
    }
    return set;
  }

  markDispatching(requestId) {
    const it = this.byRequestId(requestId);
    if (!it) return null;
    it.state = 'dispatching';
    it.dispatched_at = this.now();
    it.attempts = (it.attempts || 0) + 1;
    this.#save();
    return it;
  }

  markDispatched(requestId) {
    const it = this.byRequestId(requestId);
    if (!it) return null;
    it.state = 'dispatched';
    this.#save();
    return it;
  }


  remove(requestId) {
    const idx = this.items.findIndex((it) => it.request_id === requestId);
    if (idx < 0) return null;
    const [it] = this.items.splice(idx, 1);
    const remaining = this.#chatCounts.get(it.chat_key) - 1;
    if (remaining > 0) this.#chatCounts.set(it.chat_key, remaining);
    else this.#chatCounts.delete(it.chat_key);
    this.#save();
    return it;
  }

  expired(timeoutMs) {
    const t = this.now();
    return this.items.filter((it) => this.isExpired(it, timeoutMs, t));
  }

  isExpired(it, timeoutMs, t = this.now()) {
    const activity = Math.max((it.dispatched_at || 0) + (it.waitedMs || 0), it.lastActivityAt || 0);
    return it.state === 'dispatched' && t - activity > timeoutMs;
  }

  snapshot() {
    return {
      queued: this.pendingCount,
      inflight: this.inflightCount,
      items: this.items.slice(0, 20).map((it) => ({
        request_id: it.request_id,
        chat_key: it.chat_key,
        state: it.state,
        enqueued_at: it.enqueued_at,
        dispatched_at: it.dispatched_at,
        sender_name: it.sender_name,
      })),
    };
  }

  save() {
    return this.persist ? Promise.resolve(this.persist(this.items)) : Promise.resolve();
  }

  #save() {
    this.lastSave = this.save();
    this.lastSave.catch(() => {}); // Non-blocking callers rely on Bridge's persistence warning.
  }
}
