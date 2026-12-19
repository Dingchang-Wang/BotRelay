// 直接调用本机 Orca runtime 的本地 RPC（与 `orca` CLI 相同的命名管道 / Unix socket 协议）。
// 仅用于官方 CLI 故意不暴露的能力：webhooks.reveal（取回自动化 webhook URL，供自动配置使用）。
// 所有请求带 authToken，只连接本机 runtime metadata 声明的本地 transport。

import net from 'node:net';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { randomUUID } from 'node:crypto';

export function defaultUserDataPath(env = process.env, platform = process.platform, home = os.homedir()) {
  if (env.ORCA_USER_DATA_PATH) return env.ORCA_USER_DATA_PATH;
  if (platform === 'win32') return path.join(env.APPDATA || path.join(home, 'AppData', 'Roaming'), 'orca');
  if (platform === 'darwin') return path.join(home, 'Library', 'Application Support', 'orca');
  return path.join(env.XDG_CONFIG_HOME || path.join(home, '.config'), 'orca');
}

export function runtimeMetadataPath(env = process.env, platform = process.platform, home = os.homedir()) {
  return path.join(defaultUserDataPath(env, platform, home), 'orca-runtime.json');
}

export function readRuntimeMetadata(env = process.env, platform = process.platform, home = os.homedir()) {
  const file = runtimeMetadataPath(env, platform, home);
  if (!fs.existsSync(file)) {
    throw new Error(`找不到 Orca 运行时信息（${file}）。请确认 Orca 正在运行。`);
  }
  const meta = JSON.parse(fs.readFileSync(file, 'utf8'));
  if (!meta || typeof meta !== 'object' || !meta.authToken) {
    throw new Error('Orca 运行时信息不完整，请确认 Orca 已登录并在运行。');
  }
  return meta;
}

export function pickTransport(meta, platform = process.platform) {
  const transports = Array.isArray(meta.transports)
    ? meta.transports
    : meta.transport ? [meta.transport] : [];
  const preferred = platform === 'win32' ? 'named-pipe' : 'unix';
  return transports.find((t) => t?.kind === preferred) || transports.find((t) => t?.kind === 'named-pipe' || t?.kind === 'unix') || null;
}

function parseFrames(buf) {
  const out = [];
  let start = 0;
  for (;;) {
    const i = buf.indexOf('\n', start);
    if (i < 0) break;
    const line = buf.slice(start, i).trim();
    start = i + 1;
    if (!line) continue;
    try { out.push(JSON.parse(line)); } catch { /* ignore malformed line */ }
  }
  return { frames: out, rest: buf.slice(start) };
}

export function callRuntimeRpc(method, params, { timeoutMs = 15000, env = process.env, platform = process.platform, home = os.homedir() } = {}) {
  const meta = readRuntimeMetadata(env, platform, home);
  const transport = pickTransport(meta, platform);
  if (!transport || !transport.endpoint) {
    throw new Error('未找到可用的本机 Orca runtime 传输端点（named-pipe/unix socket）。');
  }
  return new Promise((resolve, reject) => {
    const id = randomUUID();
    const socket = net.createConnection(transport.endpoint);
    let buf = '';
    let settled = false;
    const finish = (fn, value) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try { socket.end(); } catch { /* ignore */ }
      try { socket.destroy(); } catch { /* ignore */ }
      fn(value);
    };
    const timer = setTimeout(() => finish(reject, new Error(`Orca 运行时 RPC 超时（${method}）`)), timeoutMs);
    socket.setEncoding('utf8');
    socket.on('connect', () => {
      try {
        socket.write(JSON.stringify({ id, authToken: meta.authToken, method, params }) + '\n');
      } catch (err) {
        finish(reject, err);
      }
    });
    socket.on('data', (chunk) => {
      buf += chunk;
      const { frames, rest } = parseFrames(buf);
      buf = rest;
      for (const frame of frames) {
        if (!frame || typeof frame !== 'object') continue;
        if (frame._keepalive !== undefined) continue;
        if (frame.id !== id) continue;
        if (frame.ok === true) {
          finish(resolve, frame.result);
        } else {
          const err = new Error(frame.error?.message || frame.error?.code || `Orca RPC 失败（${method}）`);
          err.code = frame.error?.code;
          finish(reject, err);
        }
        return;
      }
    });
    socket.on('error', (err) => finish(reject, err));
    socket.on('close', () => {
      if (!settled) finish(reject, new Error(`Orca 运行时连接已关闭（${method}）`));
    });
  });
}
