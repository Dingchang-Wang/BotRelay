// Dependency-free helpers for redaction, IDs, time, text segmentation, and errors.

import { randomUUID } from 'node:crypto';

// ---------------------------------------------------------------------------
// Redaction
// ---------------------------------------------------------------------------

/** Keep only a few characters at each end of an identifier such as a bot ID. */
export function maskId(id, head = 4, tail = 3) {
  const s = String(id ?? '');
  if (!s) return '';
  if (s.length <= head + tail + 2) return `${s.slice(0, 1)}***`;
  return `${s.slice(0, head)}…${s.slice(-tail)}`;
}

/** Keep the URL scheme and host. Remove paths and query strings that may contain secrets. */
export function maskUrl(url) {
  const s = String(url ?? '').trim();
  if (!s) return '';
  try {
    const u = new URL(s);
    return `${u.protocol}//${u.host}/…`;
  } catch {
    return '[invalid-url]';
  }
}

/**
 * Redact HTTP(S) URLs, token-like strings, and bot credentials.
 * Shared by logs, the panel, and error messages.
 */
export function redact(text, extraSecrets = []) {
  let s = String(text ?? '');
  for (const secret of extraSecrets) {
    if (typeof secret === 'string' && secret.length >= 6) {
      s = s.split(secret).join('[redacted-secret]');
    }
  }
  s = s.replace(/https?:\/\/[^\s"'<>）)]+/gi, (m) => maskUrl(m));
  s = s.replace(/\b(?:sk-|ak-|bot_|secret[_-]?)[A-Za-z0-9_-]{12,}\b/gi, '[redacted-secret]');
  s = s.replace(/\b[A-Za-z0-9_-]{32,}\b/g, '[redacted-token]');
  s = s.replace(/\b(secret|token|password|passwd|webhook[_a-z]*)\s*[=:]\s*["']?[^"'\s,;]+/gi, '$1=[redacted]');
  return s;
}

export function formatError(err, extraSecrets = []) {
  if (!err) return 'unknown error';
  const parts = [];
  let cur = err;
  const seen = new Set();
  for (let d = 0; d < 4 && cur; d++) {
    if (seen.has(cur)) break;
    seen.add(cur);
    if (typeof cur === 'object') {
      const bits = [];
      if (cur.name === 'AbortError' || cur.name === 'TimeoutError') bits.push('timeout');
      if (typeof cur.code === 'string' && cur.code) bits.push(`code=${cur.code}`);
      if (typeof cur.message === 'string' && cur.message.trim()) bits.push(redact(cur.message.trim(), extraSecrets));
      const label = bits.join(' ');
      if (label && !parts.includes(label)) parts.push(d === 0 ? label : `cause: ${label}`);
      cur = cur.cause;
    } else {
      parts.push(redact(String(cur), extraSecrets));
      break;
    }
  }
  return parts.join(' | ') || 'unknown error';
}

// ---------------------------------------------------------------------------
// IDs and timestamps
// ---------------------------------------------------------------------------

export function newConnectionId() {
  return `c_${randomUUID()}`;
}

export function newRequestId() {
  return `req_${randomUUID()}`;
}

export function isoNow(now = Date.now()) {
  return new Date(now).toISOString();
}

/** Local time as HH:mm:ss for display. */
export function clockText(ts) {
  if (!ts) return '—';
  const d = new Date(ts);
  const p = (n) => String(n).padStart(2, '0');
  return `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

// ---------------------------------------------------------------------------
// Split proactive messages by UTF-8 byte length, preserving blank lines and Unicode code points.
// ---------------------------------------------------------------------------

export const WECOM_STREAM_MAX_BYTES = 20480;
export const WECOM_TEXT_MAX = 4000;
export const WECOM_TEXT_MAX_SEGMENTS = 5;

export function splitText(raw, { maxLen = WECOM_TEXT_MAX, maxSegments = WECOM_TEXT_MAX_SEGMENTS } = {}) {
  const text = String(raw ?? '');
  if (!text || !text.trim()) return [];
  if (Buffer.byteLength(text) <= maxLen) return [text];
  const tail = '\n…（内容过长已截断）';
  const budget = Math.max(4, maxLen - 12 - Buffer.byteLength(tail));
  const chunks = [];
  let current = '', bytes = 0, truncated = false;
  for (const ch of text) {
    const size = Buffer.byteLength(ch);
    if (bytes + size > budget) {
      chunks.push(current);
      if (chunks.length >= maxSegments) { truncated = true; break; }
      current = '';
      bytes = 0;
    }
    current += ch;
    bytes += size;
  }
  if (!truncated && current) chunks.push(current);
  return chunks.map((s, i) => s + `\n(${i + 1}/${chunks.length})` +
    (truncated && i === chunks.length - 1 ? tail : ''));
}

/** Truncate a single message by character count for compatibility. */
export function clipText(raw, maxLen = 3800) {
  const s = String(raw ?? '');
  if (s.length <= maxLen) return s;
  return `${s.slice(0, Math.max(0, maxLen - 1))}…`;
}

/** Truncate at a UTF-8 byte limit without splitting code points (WeCom streams allow 20480 bytes). */
export function clipTextBytes(raw, maxBytes = WECOM_STREAM_MAX_BYTES) {
  const s = String(raw ?? '');
  if (Buffer.byteLength(s, 'utf8') <= maxBytes) return s;
  let bytes = 0;
  let out = '';
  const budget = Math.max(1, maxBytes - 3); // Reserve bytes for the ellipsis.
  for (const ch of s) {
    const b = Buffer.byteLength(ch, 'utf8');
    if (bytes + b > budget) break;
    out += ch;
    bytes += b;
  }
  return out ? `${out}…` : '…';
}

// ---------------------------------------------------------------------------
// Miscellaneous helpers
// ---------------------------------------------------------------------------

export function jsonSafe(value) {
  try {
    return JSON.parse(JSON.stringify(value ?? null));
  } catch {
    return null;
  }
}

export function splitList(raw) {
  return String(raw ?? '')
    .split(/[,\n，;；\s]+/)
    .map((s) => s.trim())
    .filter(Boolean);
}

export function clampInt(v, min, max, fallback) {
  const n = Number(v);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.min(max, Math.trunc(n)));
}

/** Quote a path with spaces when building a simple CLI command string. */
export function quoteArg(s) {
  const v = String(s ?? '');
  if (!v) return '""';
  if (/^[A-Za-z0-9_./:@%+=,-]+$/.test(v) && !/\s/.test(v)) return v;
  return `"${v.replace(/"/g, '\\"')}"`;
}
