// Ring buffer of up to 200 log entries. The 50 recent entries shown in the panel are redacted.

import { redact, clockText } from './util.mjs';

export const LOG_CAPACITY = 200;

export class LogRing {
  constructor({ sink = null, extraSecrets = () => [] } = {}) {
    this.items = [];
    this.sink = sink;
    this.extraSecrets = extraSecrets;
  }

  push(level, text) {
    const entry = {
      ts: Date.now(),
      level,
      text: redact(text, this.#secrets()),
    };
    this.items.push(entry);
    if (this.items.length > LOG_CAPACITY) this.items.splice(0, this.items.length - LOG_CAPACITY);
    if (this.sink) {
      try { this.sink(`[${level}] ${entry.text}`); } catch { /* Worker unloaded */ }
    }
    return entry;
  }

  info(text) { return this.push('info', text); }
  warn(text) { return this.push('warn', text); }
  error(text) { return this.push('error', text); }

  recent(n = 50) {
    return this.items.slice(-n).map((e) => ({ time: clockText(e.ts), level: e.level, text: e.text }));
  }

  clear() { this.items.length = 0; }

  #secrets() {
    try { return this.extraSecrets() ?? []; } catch { return []; }
  }
}
