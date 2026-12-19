// 环形日志缓冲：最多 200 条，给面板的 50 条全部脱敏。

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
      try { this.sink(`[${level}] ${entry.text}`); } catch { /* worker 已卸载 */ }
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
