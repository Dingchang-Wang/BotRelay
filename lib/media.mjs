// WeCom smart bot media: AES-256-CBC decryption, downloading, saving attachments, and type detection.
// Protocol follows the official @wecom/aibot-node-sdk (src/crypto.ts, src/api.ts).

import crypto from 'node:crypto';
import { promises as fs } from 'node:fs';
import path from 'node:path';

// The local 200 MiB attachment cache budget also bounds one incoming message.
export const MAX_INBOUND_FILE_BYTES = 200 * 1024 * 1024;
export const MAX_IMAGE_BYTES = 10 * 1024 * 1024;
export const MAX_OUTBOUND_FILE_BYTES = 20 * 1024 * 1024;
/** Finish streams within ten minutes of the callback, then use proactive messages. */
export const STREAM_SAFE_MS = 8 * 60 * 1000;

export function decryptFile(encryptedBuffer, aesKey) {
  if (!encryptedBuffer || encryptedBuffer.length === 0) throw new Error('encrypted buffer is empty');
  const decipher = mediaDecipher(aesKey);
  return unpadMedia(Buffer.concat([decipher.update(encryptedBuffer), decipher.final()]));
}

function mediaDecipher(aesKey) {
  if (!aesKey || typeof aesKey !== 'string') throw new Error('aesKey is required');
  const key = Buffer.from(aesKey.trim(), 'base64');
  if (key.length !== 32) throw new Error(`invalid aesKey length: ${key.length}`);
  const iv = key.subarray(0, 16);
  const decipher = crypto.createDecipheriv('aes-256-cbc', key, iv);
  decipher.setAutoPadding(false);
  return decipher;
}

function unpadMedia(decrypted) {
  if (!decrypted.length) throw new Error('encrypted buffer is empty');
  const padLen = decrypted[decrypted.length - 1];
  if (padLen < 1 || padLen > 32 || padLen > decrypted.length) throw new Error('invalid PKCS#7 padding');
  for (let i = decrypted.length - padLen; i < decrypted.length; i++) {
    if (decrypted[i] !== padLen) throw new Error('invalid PKCS#7 padding bytes');
  }
  return decrypted.subarray(0, decrypted.length - padLen);
}

export function filenameFromDisposition(header) {
  const raw = String(header ?? '');
  if (!raw) return '';
  const utf8 = /filename\*=UTF-8''([^;\s]+)/i.exec(raw);
  if (utf8) {
    try { return decodeURIComponent(utf8[1]); } catch { return utf8[1]; }
  }
  const plain = /filename\s*=\s*(?:"([^"]+)"|([^;]+))/i.exec(raw);
  if (plain) {
    const filename = (plain[1] || plain[2]).trim();
    try { return decodeURIComponent(filename); } catch { return filename; }
  }
  return '';
}

export function sanitizeFileName(name, fallback = 'file') {
  const base = path.basename(String(name ?? '').replace(/\\/g, '/'));
  const cleaned = base.replace(/[\p{Cc}<>:"|?*\[\]]+/gu, ' ').trim();
  return (cleaned || fallback).slice(0, 120);
}

export function sniffFileType(buffer) {
  const b = buffer;
  if (b.length >= 8 && b[0] === 0x89 && b[1] === 0x50 && b[2] === 0x4e && b[3] === 0x47) return { mime: 'image/png', ext: 'png' };
  if (b.length >= 3 && b[0] === 0xff && b[1] === 0xd8 && b[2] === 0xff) return { mime: 'image/jpeg', ext: 'jpg' };
  if (b.length >= 6 && b.subarray(0, 4).toString('ascii') === 'GIF8') return { mime: 'image/gif', ext: 'gif' };
  if (b.length >= 12 && b.subarray(0, 4).toString('ascii') === 'RIFF' && b.subarray(8, 12).toString('ascii') === 'WEBP') return { mime: 'image/webp', ext: 'webp' };
  if (b.length >= 4 && b.subarray(0, 4).toString('ascii') === '%PDF') return { mime: 'application/pdf', ext: 'pdf' };
  if (b.length >= 4 && b[0] === 0x50 && b[1] === 0x4b && (b[2] === 0x03 || b[2] === 0x05)) return { mime: 'application/zip', ext: 'zip' };
  if (b.length >= 12 && b.subarray(4, 8).toString('ascii') === 'ftyp') return { mime: 'video/mp4', ext: 'mp4' };
  return null;
}

export function isImageName(name) {
  return /\.(png|jpe?g|gif|webp|bmp)$/i.test(String(name ?? ''));
}

/** Parse media in a WeCom callback. Return null for plain text or unsupported types. */
export function mediaPartsOf(body) {
  if (!body || typeof body !== 'object') return null;
  const msgtype = String(body.msgtype ?? '').toLowerCase();
  if (msgtype === 'image' && body.image) {
    return { kind: 'image', text: '', items: [{ kind: 'image', url: body.image.url, aeskey: body.image.aeskey }] };
  }
  if (msgtype === 'file' && body.file) {
    const name = body.file.name ?? body.file.filename ?? body.file.file_name ?? '';
    return { kind: 'file', text: '', items: [{ kind: 'file', url: body.file.url, aeskey: body.file.aeskey, name }] };
  }
  if (msgtype === 'video' && body.video) {
    return { kind: 'video', text: '', items: [{ kind: 'file', url: body.video.url, aeskey: body.video.aeskey, name: 'video.mp4' }] };
  }
  if (msgtype === 'voice' && body.voice) {
    return { kind: 'voice', text: String(body.voice.content ?? ''), items: [] };
  }
  if (msgtype === 'mixed' && Array.isArray(body.mixed?.msg_item)) {
    const texts = [];
    const items = [];
    for (const part of body.mixed.msg_item) {
      if (part?.msgtype === 'text' && typeof part.text?.content === 'string') texts.push(part.text.content);
      else if (part?.msgtype === 'image' && part.image?.url) {
        items.push({ kind: 'image', url: part.image.url, aeskey: part.image.aeskey });
      }
    }
    return { kind: 'mixed', text: texts.join('\n').trim(), items };
  }
  if (msgtype === 'text') return null;
  return { kind: 'unsupported', text: '', items: [] };
}

async function fetchMedia(fetchImpl, url, signal) {
  let target = new URL(url);
  for (let redirects = 0; redirects <= 3; redirects++) {
    if (target.protocol !== 'https:' || target.username || target.password) throw new Error('invalid media URL');
    const res = await fetchImpl(target.href, { method: 'GET', redirect: 'manual', signal });
    if (res.ok) return res;
    try { await res.body?.cancel?.(); } catch { /* closed */ }
    const next = res.headers?.get?.('location');
    if (![301, 302, 303, 307, 308].includes(res.status) || !next) throw new Error(`HTTP ${res.status}`);
    target = new URL(next, target);
  }
  throw new Error('too many redirects');
}

async function* responseChunks(res) {
  if (!res.body?.getReader) {
    yield Buffer.from(await res.arrayBuffer());
    return;
  }
  const reader = res.body.getReader();
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      yield Buffer.from(value);
    }
  } finally {
    try { await reader.cancel(); } catch { /* already closed */ }
    reader.releaseLock?.();
  }
}

// Stream downloads directly to a private staging file when receiving messages. Keep
// only the final padding block until the SDK-compatible plaintext has been checked.
export async function downloadAttachment(item, {
  fetchImpl = globalThis.fetch, maxBytes = MAX_INBOUND_FILE_BYTES, timeoutMs = 120000, onChunk,
} = {}) {
  const url = String(item.url ?? '');
  if (!url) throw new Error('missing url');
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  const chunks = [];
  let size = 0;
  const write = async (chunk) => {
    if (!chunk.length) return;
    size += chunk.length;
    if (size > maxBytes) throw new Error('too_large');
    if (onChunk) await onChunk(chunk);
    else chunks.push(chunk);
  };
  try {
    const res = await fetchMedia(fetchImpl, url, ctrl.signal);
    const wireLimit = maxBytes + (item.aeskey ? 32 : 0);
    const headerName = res.headers?.get?.('content-disposition');
    if (Number(res.headers?.get?.('content-length')) > wireLimit) {
      try { await res.body?.cancel?.(); } catch { /* closed */ }
      throw new Error('too_large');
    }
    const decipher = item.aeskey ? mediaDecipher(item.aeskey) : null;
    let tail = Buffer.alloc(0), bytes = 0;
    for await (const chunk of responseChunks(res)) {
      bytes += chunk.length;
      if (bytes > wireLimit) throw new Error('too_large');
      if (!decipher) {
        await write(chunk);
        continue;
      }
      const decoded = Buffer.concat([tail, decipher.update(chunk)]);
      const end = Math.max(0, decoded.length - 32);
      await write(decoded.subarray(0, end));
      tail = Buffer.from(decoded.subarray(end));
    }
    if (decipher) await write(unpadMedia(Buffer.concat([tail, decipher.final()])));
    if (!size) throw new Error('empty');
    return {
      ...(onChunk ? {} : { buffer: Buffer.concat(chunks, size) }),
      filename: filenameFromDisposition(headerName) || item.name || '',
    };
  } finally {
    clearTimeout(timer);
  }
}

// An OOXML office document is a ZIP container. Preserve its extension and filename.
function attachmentName(rawName, fallback, sig) {
  const name = sanitizeFileName(rawName, fallback);
  if (!sig || path.extname(name)) return name;
  return name + '.' + sig.ext;
}

export async function saveInboundAttachments(items, dir, {
  fetchImpl, maxBytes = MAX_INBOUND_FILE_BYTES, maxTotalBytes = MAX_INBOUND_FILE_BYTES,
  downloadImpl = downloadAttachment,
} = {}) {
  if (!Array.isArray(items) || !items.length) return { promptLines: [], files: [], notice: null };
  await fs.mkdir(dir, { recursive: true, mode: 0o700 });
  const outcomes = new Array(items.length);
  let next = 0, total = 0;
  async function saveOne(item, i) {
    const staging = path.join(dir, '.incoming-' + crypto.randomUUID());
    let handle, size = 0, head = Buffer.alloc(0);
    try {
      if (total >= maxTotalBytes) throw new Error('batch_full');
      handle = await fs.open(staging, 'wx', 0o600);
      const onChunk = async (chunk) => {
        if (size + chunk.length > maxBytes) throw new Error('too_large');
        if (total + chunk.length > maxTotalBytes) throw new Error('batch_full');
        total += chunk.length;
        size += chunk.length;
        if (head.length < 64) head = Buffer.concat([head, chunk.subarray(0, 64 - head.length)]);
        await handle.writeFile(chunk);
      };
      const { buffer, filename } = await downloadImpl(item, { fetchImpl, maxBytes, onChunk });
      if (buffer) await onChunk(buffer);
      if (!size) throw new Error('empty');
      await handle.close();
      handle = null;
      const sig = sniffFileType(head);
      const type = item.kind === 'image' ? 'image' : 'file';
      const name = attachmentName(item.name || filename, type, sig);
      const filePath = path.join(dir, String(i).padStart(2, '0') + '-' + name);
      await fs.rename(staging, filePath);
      return { type, name, path: filePath, mime: sig?.mime ?? 'application/octet-stream', size,
        ...(item.quoted && { quoted: true }) };
    } catch (err) {
      total -= size;
      await handle?.close().catch(() => {});
      await fs.unlink(staging).catch(() => {});
      if (err?.message === 'too_large') return '超过大小限制';
      if (err?.message === 'batch_full') return '超出本条消息的附件存储预算';
      if (err?.message === 'empty') return '文件为空';
      return '下载、解密或保存失败';
    }
  }
  const worker = async () => {
    while (next < items.length) {
      const i = next++;
      outcomes[i] = await saveOne(items[i], i);
    }
  };
  await Promise.all(Array.from({ length: Math.min(4, items.length) }, worker));
  const notices = [], files = [], promptLines = [];
  for (const [i, entry] of outcomes.entries()) {
    if (typeof entry === 'string') {
      notices.push(`第 ${i + 1} 个附件${entry}，已跳过。`);
      promptLines.push(`[附件 ${i + 1} 未保存，${entry}]`);
      continue;
    }
    files.push(entry);
    promptLines.push(`[${entry.quoted ? 'quoted ' : ''}${entry.type}: ${entry.name} (${entry.mime}, ${entry.size} bytes), saved at ${entry.path}]`);
  }
  return { promptLines, files, notice: notices.length ? notices.join('\n') : null };
}
