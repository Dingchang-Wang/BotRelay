// Loopback callback server for the MCP bridge to return Bot results to the worker.
//
//   POST /callback/request   {request_id}
//   POST /callback/send_file {request_id, path, name?}
//   POST /callback/progress  {request_id, text, stage?}
//   POST /callback/complete  {request_id, answer}
//   POST /callback/fail      {request_id, error}
//   POST /callback/ask       {request_id, question, options?}
//
// Authentication: Authorization: Bearer <token>. A new random token is generated at startup.

import http from 'node:http';
import { randomBytes, timingSafeEqual } from 'node:crypto';

export const CALLBACK_HOST = '127.0.0.1';
export const ROUTES = Object.freeze({
  '/callback/request': 'readRequest',
  '/callback/progress': 'progress',
  '/callback/complete': 'complete',
  '/callback/fail': 'fail',
  '/callback/ask': 'ask',
  '/callback/send_file': 'sendFile',
});
const BODY_LIMIT = 4 * 1024 * 1024;

export function newToken() {
  return randomBytes(32).toString('base64url');
}

function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

function tokenMatches(given, expected) {
  const a = Buffer.from(String(given ?? ''));
  const b = Buffer.from(String(expected ?? ''));
  if (a.length !== b.length || b.length === 0) return false;
  return timingSafeEqual(a, b);
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (c) => {
      size += c.length;
      if (size > BODY_LIMIT) { reject(new Error('body too large')); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

export async function startCallbackServer({ port = 0, token = newToken(), handler, log = { warn() {} } }) {
  const server = http.createServer(async (req, res) => {
    const pathname = String(req.url ?? '').split('?')[0];
    const route = ROUTES[pathname];
    if (!route) { sendJson(res, 404, { ok: false, error: 'not found' }); return; }
    if (req.method !== 'POST') { sendJson(res, 405, { ok: false, error: 'method not allowed' }); return; }

    const auth = String(req.headers.authorization ?? '');
    const m = /^Bearer\s+(.+)$/i.exec(auth);
    if (!m || !tokenMatches(m[1].trim(), token)) {
      sendJson(res, 401, { ok: false, error: 'unauthorized' });
      return;
    }

    let raw;
    try { raw = await readBody(req); } catch {
      sendJson(res, 413, { ok: false, error: 'payload too large' });
      return;
    }
    let payload;
    try { payload = JSON.parse(raw || '{}'); } catch {
      sendJson(res, 400, { ok: false, error: 'invalid JSON' });
      return;
    }
    if (!payload || typeof payload !== 'object' || typeof payload.request_id !== 'string' || !payload.request_id) {
      sendJson(res, 400, { ok: false, error: 'request_id is required' });
      return;
    }

    let out;
    try {
      out = await handler[route]?.(payload);
      if (!out) out = { ok: false, status: 404, error: 'not supported' };
    } catch {
      log.warn(`Local callback failed (${route})`);
      out = { ok: false, status: 500, error: 'internal error' };
    }
    if (out?.ok) { sendJson(res, 200, { ok: true, ...(out.extra ?? {}) }); return; }
    sendJson(res, out?.status ?? 500, { ok: false, error: out?.error ?? 'internal error' });
  });

  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, CALLBACK_HOST, () => { server.removeListener('error', reject); resolve(); });
  });

  const actualPort = server.address().port;
  return {
    port: actualPort,
    token,
    url: `http://${CALLBACK_HOST}:${actualPort}`,
    close: () => new Promise((resolve) => {
      server.closeAllConnections?.();
      server.close(() => resolve());
    }),
  };
}
