// Only target the local Orca desktop via the public CLI.
import { execFile } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { handoffBody } from './provision.mjs';
import { formatError } from './util.mjs';

export function cliCandidates(env = process.env, platform = process.platform, execPath = process.execPath) {
  const list = [];
  if (env.ORCA_CLI_PATH) list.push(env.ORCA_CLI_PATH);
  if (env.ORCA_CLI) list.push(env.ORCA_CLI);
  const exe = platform === 'win32' ? 'orca.exe' : 'orca';
  const execDir = path.dirname(execPath || '');
  list.push(path.join(execDir, 'resources', 'bin', exe));
  list.push(path.join(execDir, '..', 'resources', 'bin', exe));
  if (platform === 'win32') {
    if (env.LOCALAPPDATA) list.push(path.join(env.LOCALAPPDATA, 'Programs', 'orca', 'resources', 'bin', exe));
    if (env.ProgramFiles) list.push(path.join(env.ProgramFiles, 'Orca', 'resources', 'bin', exe));
  } else if (platform === 'darwin') {
    list.push('/Applications/Orca.app/Contents/Resources/bin/orca');
  } else if (env.HOME) {
    list.push(path.join(env.HOME, '.local', 'bin', 'orca'));
  }
  return [...new Set(list.filter(Boolean))];
}

export function resolveCliPath(env = process.env, platform = process.platform, execPath = process.execPath) {
  for (const candidate of cliCandidates(env, platform, execPath)) {
    try {
      if (fs.existsSync(candidate)) return candidate;
    } catch { /* ignore */ }
  }
  return 'orca';
}

function parseJsonLoose(text) {
  const trimmed = String(text ?? '').trim();
  if (!trimmed) throw new Error('Orca CLI 没有输出 JSON');
  try { return JSON.parse(trimmed); } catch { /* fall through */ }
  const start = trimmed.indexOf('{');
  const end = trimmed.lastIndexOf('}');
  if (start >= 0 && end > start) {
    try { return JSON.parse(trimmed.slice(start, end + 1)); } catch { /* fall through */ }
  }
  throw new Error(`Orca CLI 输出不是合法 JSON：${trimmed.slice(0, 120)}`);
}

export function runOrcaCli(cli, args, { timeoutMs = 30000, env = process.env, cwd, input, signal } = {}) {
  return new Promise((resolve, reject) => {
    const child = execFile(cli, [...args, '--environment', 'local'], {
      signal,
      timeout: timeoutMs,
      windowsHide: true,
      maxBuffer: 4 * 1024 * 1024,
      env: { ...env, ORCA_BACKGROUND_LAUNCH: '1' },
      cwd,
    }, (error, stdout, stderr) => {
      if (error) {
        let detail = '', code;
        try {
          const parsed = parseJsonLoose(stdout || stderr);
          code = parsed?.error?.code;
          detail = parsed?.error?.message || parsed?.message || '';
        } catch {
          detail = String(stderr || stdout || '').trim().slice(0, 400);
        }
        const wrapped = new Error(`Orca CLI 失败（${args.slice(0, 2).join(' ')}）：${detail || formatError(error)}`);
        wrapped.code = code || error.code;
        wrapped.uncertain = Boolean(error.killed || error.signal || error.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' ||
          /timeout|timed_out|unknown_outcome/i.test(String(code ?? '')));
        reject(wrapped);
        return;
      }
      try {
        resolve(parseJsonLoose(stdout));
      } catch (err) {
        err.uncertain = true;
        reject(err);
      }
    });
    // An early CLI exit may close stdin before the write finishes.
    child.stdin?.on('error', () => {});
    child.stdin?.end(input);
  });
}

function unwrap(parsed) {
  if (parsed && typeof parsed === 'object' && 'ok' in parsed) {
    if (parsed.ok === false) {
      const err = new Error(parsed.error?.message || parsed.error?.code || 'Orca CLI 返回失败');
      err.code = parsed.error?.code;
      err.uncertain = /timeout|timed_out|unknown_outcome/i.test(String(err.code ?? ''));
      throw err;
    }
    return parsed.result;
  }
  return parsed;
}

export async function listBots(cli, opts = {}) {
  const raw = unwrap(await runOrcaCli(cli, ['bot', 'list', '--json'], opts));
  const bots = Array.isArray(raw?.bots) ? raw.bots : [];
  return bots.map((b) => ({
    id: String(b.id ?? ''),
    name: String(b.name ?? ''),
    agent: String(b.agent ?? ''),
    paused: b.paused === true,
  })).filter((b) => b.id && b.name);
}

export async function listBotTools(cli, botSelector, opts = {}) {
  const raw = unwrap(await runOrcaCli(cli, ['bot', 'tools', '--bot', botSelector, '--json'], opts));
  return {
    own: Array.isArray(raw?.own) ? raw.own : [],
    inherited: Array.isArray(raw?.inherited) ? raw.inherited : [],
  };
}

export async function addBotTool(cli, botSelector, name, source, opts = {}) {
  const raw = unwrap(await runOrcaCli(cli, ['bot', 'tools', 'add', source, '--name', name, '--bot', botSelector, '--json'], opts));
  return raw?.tool ?? raw;
}

// Only a random reference and the fixed tool protocol cross the CLI boundary.
export async function sendHandoff(cli, botId, requestId, opts = {}) {
  if (!botId || !/^[a-zA-Z0-9_.-]+$/.test(botId)) throw new Error('无效的 Orca Bot ID');
  const result = unwrap(await runOrcaCli(cli, [
    'orchestration', 'send', '--to', 'bot:' + botId, '--chat', 'new', '--type', 'handoff',
    '--from', 'plugin:botrelay', '--subject', 'BotRelay · ' + requestId.slice(4, 12),
    '--body-file', '-', '--json', '--full',
  ], { ...opts, input: handoffBody(requestId) }));
  if (result?.blocked || result?.sent === false) throw new Error('Orca 未接受任务，请检查 Bot 状态。');
  if (!result?.message?.id) {
    throw Object.assign(new Error('未能确认 Orca 的派发回执。'), { uncertain: true });
  }
  return result.message.id;
}
