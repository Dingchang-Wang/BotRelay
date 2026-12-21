// Stable runtime directory: ~/.orca-wecom-connector.
//   runtime.json     {callbackUrl, token, version}, mode 0600, atomic write.
//   mcp-bridge.mjs   Stable MCP stdio script, mode 0644, written when content changes.
//
// The plugin installation path changes with releases. Bot MCP commands use this stable path.
// ORCA_WECOM_CONNECTOR_RUNTIME / ORCA_WECOM_CONNECTOR_HOME override locations for tests or separate instances.

import os from 'node:os';
import path from 'node:path';
import { promises as fs } from 'node:fs';

export const RUNTIME_DIR_NAME = '.orca-wecom-connector';
export const RUNTIME_FILE_NAME = 'runtime.json';
export const MCP_FILE_NAME = 'mcp-bridge.mjs';

export function defaultHome(env = process.env) {
  return env.ORCA_WECOM_CONNECTOR_HOME || env.HOME || env.USERPROFILE || os.homedir();
}

export function runtimeDir(env = process.env) {
  return path.join(defaultHome(env), RUNTIME_DIR_NAME);
}

export function runtimePath(env = process.env) {
  return env.ORCA_WECOM_CONNECTOR_RUNTIME || path.join(runtimeDir(env), RUNTIME_FILE_NAME);
}

export function mcpBridgePath(env = process.env) {
  return path.join(runtimeDir(env), MCP_FILE_NAME);
}

async function writeAtomic(file, content, mode) {
  await fs.mkdir(path.dirname(file), { recursive: true, mode: 0o700 });
  const tmp = `${file}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`;
  await fs.writeFile(tmp, content, { mode });
  try { await fs.chmod(tmp, mode); } catch { /* Windows may ignore modes */ }
  await fs.rename(tmp, file);
}

export async function writeRuntimeDescriptor({ callbackUrl, token, version }, env = process.env) {
  const file = runtimePath(env);
  const body = JSON.stringify({ callbackUrl, token, version }, null, 2);
  await writeAtomic(file, body, 0o600);
  return file;
}

export async function readRuntimeDescriptor(env = process.env) {
  try {
    const raw = await fs.readFile(runtimePath(env), 'utf8');
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed.callbackUrl !== 'string' || typeof parsed.token !== 'string') return null;
    return parsed;
  } catch {
    return null;
  }
}

export async function removeRuntimeDescriptor(env = process.env) {
  try { await fs.unlink(runtimePath(env)); } catch { /* Already absent */ }
}

export async function installMcpBridge(sourceFile, env = process.env) {
  const target = mcpBridgePath(env);
  const content = await fs.readFile(sourceFile, 'utf8');
  let existing = null;
  try { existing = await fs.readFile(target, 'utf8'); } catch { /* First install */ }
  if (existing !== content) {
    await writeAtomic(target, content, 0o644);
    return { path: target, written: true };
  }
  try { await fs.chmod(target, 0o644); } catch { /* ignore */ }
  return { path: target, written: false };
}
