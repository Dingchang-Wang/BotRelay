// 企业微信智能机器人媒体处理：AES-256-CBC 解密、下载、附件落盘与类型识别。
// 协议参考官方 @wecom/aibot-node-sdk（src/crypto.ts、src/api.ts）。

import crypto from 'node:crypto';
import { promises as fs } from 'node:fs';
import path from 'node:path';

export const MAX_INBOUND_ATTACHMENTS = 10;
export const MAX_INBOUND_FILE_BYTES = 20 * 1024 * 1024;
export const MAX_IMAGE_BYTES = 10 * 1024 * 1024;
export const MAX_OUTBOUND_FILE_BYTES = 20 * 1024 * 1024;
/** 流式 finish 必须在回调后 10 分钟内完成：超过该时长改用主动推送。 */
export const STREAM_SAFE_MS = 8 * 60 * 1000;

export function decryptFile(encryptedBuffer, aesKey) {
  if (!encryptedBuffer || encryptedBuffer.length === 0) throw new Error('encrypted buffer is empty');
  if (!aesKey || typeof aesKey !== 'string') throw new Error('aesKey is required');
  const key = Buffer.from(aesKey.trim(), 'base64');
  if (key.length !== 32) throw new Error(`invalid aesKey length: ${key.length}`);
  const iv = key.subarray(0, 16);
  const decipher = crypto.createDecipheriv('aes-256-cbc', key, iv);
  decipher.setAutoPadding(false);
  const decrypted = Buffer.concat([decipher.update(encryptedBuffer), decipher.final()]);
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
  const plain = /filename="?([^";\s]+)"?/i.exec(raw);
  if (plain) {
    try { return decodeURIComponent(plain[1]); } catch { return plain[1]; }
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

/** 解析企微回调里的媒体内容；返回 null 表示纯文本/未知。 */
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

export async function downloadAttachment(item, { fetchImpl = globalThis.fetch, maxBytes = MAX_INBOUND_FILE_BYTES, timeoutMs = 30000 } = {}) {
  const url = String(item.url ?? '');
  if (!url) throw new Error('missing url');
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetchImpl(url, { method: 'GET', signal: ctrl.signal });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const headerName = typeof res.headers?.get === 'function' ? res.headers.get('content-disposition') : '';
    const lengthHeader = typeof res.headers?.get === 'function' ? Number(res.headers.get('content-length')) : NaN;
    if (Number.isFinite(lengthHeader) && lengthHeader > maxBytes) throw new Error('too_large');
    let arrayBuf;
    if (res.body && typeof res.body.getReader === 'function') {
      const reader = res.body.getReader();
      const chunks = [];
      let total = 0;
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        total += value.byteLength;
        if (total > maxBytes) {
          try { await reader.cancel(); } catch { /* ignore */ }
          throw new Error('too_large');
        }
        chunks.push(Buffer.from(value));
      }
      arrayBuf = Buffer.concat(chunks, total);
    } else {
      arrayBuf = await res.arrayBuffer();
      if (arrayBuf.byteLength > maxBytes) throw new Error('too_large');
    }
    let buf = Buffer.isBuffer(arrayBuf) ? arrayBuf : Buffer.from(arrayBuf);
    if (buf.length > maxBytes) throw new Error('too_large');
    if (item.aeskey) buf = decryptFile(buf, item.aeskey);
    if (buf.length === 0) throw new Error('empty');
    return { buffer: buf, filename: filenameFromDisposition(headerName) || item.name || '' };
  } finally {
    clearTimeout(timer);
  }
}

/**
 * 下载并保存入站媒体到 dir。返回类似飞书的提示行与附件数组。
 */
export async function saveInboundAttachments(items, dir, { fetchImpl, maxBytes = MAX_INBOUND_FILE_BYTES, downloadImpl = downloadAttachment } = {}) {
  const list = (Array.isArray(items) ? items : []).slice(0, MAX_INBOUND_ATTACHMENTS);
  const notices = [];
  if (!list.length) return { promptLines: [], files: [], notice: null };
  await fs.mkdir(dir, { recursive: true, mode: 0o700 });
  const allItems = Array.isArray(items) ? items : [];
  if (allItems.length > MAX_INBOUND_ATTACHMENTS) notices.push(`Only the first ${MAX_INBOUND_ATTACHMENTS} attachments were attached.`);
  const outcomes = new Array(list.length);
  let next = 0;
  const worker = async () => {
    for (;;) {
      const i = next++;
      if (i >= list.length) return;
      const item = list[i];
      const fallback = item.kind === 'image' ? 'image' : 'file';
      try {
        const limit = item.kind === 'image' ? Math.min(maxBytes, MAX_IMAGE_BYTES) : maxBytes;
        const result = await downloadImpl(item, { fetchImpl, maxBytes: limit });
        outcomes[i] = { ok: true, item, fallback, ...result };
      } catch (err) { outcomes[i] = { ok: false, item, fallback, err }; }
    }
  };
  await Promise.all(Array.from({ length: Math.min(4, list.length) }, () => worker()));
  const files = [];
  const promptLines = [];
  let used = 0;
  for (let i = 0; i < outcomes.length; i++) {
    const outcome = outcomes[i];
    const { item, fallback } = outcome;
    if (!outcome.ok) {
      const err = outcome.err;
      const reason = err?.message === 'too_large' ? 'over the size limit' : (err?.message === 'empty' ? 'empty file' : 'could not be downloaded');
      notices.push(`Could not attach ${fallback}: ${reason}.`);
      promptLines.push(`[file: ${fallback}, not attached: ${reason}]`);
      continue;
    }
    try {
      const { buffer, filename } = outcome;
      if (!Buffer.isBuffer(buffer) || buffer.length === 0) throw new Error('empty');
      const sig = sniffFileType(buffer);
      let name = sanitizeFileName(item.name || filename || `${fallback}-${i + 1}`, fallback);
      if (sig && !new RegExp(`\\.${sig.ext}$`, 'i').test(name)) name = `${name.replace(/\.[^.]{1,8}$/, '') || fallback}.${sig.ext}`;
      const finalName = `${String(used++).padStart(2, '0')}-${name}`;
      const filePath = path.join(dir, finalName);
      await fs.writeFile(filePath, buffer, { mode: 0o600 });
      const mime = sig?.mime ?? 'application/octet-stream';
      const entry = { type: item.kind === 'image' ? 'image' : 'file', name, path: filePath, mime, size: buffer.length };
      files.push(entry);
      promptLines.push(`[${entry.type}: ${name} (${mime}, ${buffer.length} bytes), saved at ${filePath}]`);
    } catch (err) {
      const reason = err?.message === 'empty' ? 'empty file' : 'could not be saved';
      notices.push(`Could not attach ${fallback}: ${reason}.`);
      promptLines.push(`[file: ${fallback}, not attached: ${reason}]`);
    }
  }
  return { promptLines, files, notice: notices.length ? notices.join('\n') : null };
}
