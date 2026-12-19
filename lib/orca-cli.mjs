// 通过本机 `orca` CLI（官方命令接口）自动配置 Orca Bot：
//   · bot list / bot tools / bot tools add / bot tools rm
//   · automations list / automations create / automations remove
//   · webhooks list
// 不修改 Orca 源码；所有调用都是官方 CLI 子命令 + --json。

import { execFile } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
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

export function runOrcaCli(cli, args, { timeoutMs = 30000, env = process.env, cwd } = {}) {
  return new Promise((resolve, reject) => {
    execFile(cli, args, {
      timeout: timeoutMs,
      windowsHide: true,
      maxBuffer: 4 * 1024 * 1024,
      env,
      cwd,
    }, (error, stdout, stderr) => {
      if (error) {
        let detail = '';
        try {
          const parsed = parseJsonLoose(stdout || stderr);
          detail = parsed?.error?.message || parsed?.message || '';
        } catch {
          detail = String(stderr || stdout || '').trim().slice(0, 400);
        }
        const wrapped = new Error(`Orca CLI 失败（${args.slice(0, 2).join(' ')}）：${detail || formatError(error)}`);
        wrapped.code = error.code;
        wrapped.stdout = String(stdout ?? '');
        wrapped.stderr = String(stderr ?? '');
        reject(wrapped);
        return;
      }
      try {
        resolve(parseJsonLoose(stdout));
      } catch (err) {
        reject(err);
      }
    });
  });
}

function unwrap(parsed) {
  if (parsed && typeof parsed === 'object' && 'ok' in parsed) {
    if (parsed.ok === false) {
      const err = new Error(parsed.error?.message || parsed.error?.code || 'Orca CLI 返回失败');
      err.code = parsed.error?.code;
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

export async function removeBotTool(cli, botSelector, name, opts = {}) {
  return unwrap(await runOrcaCli(cli, ['bot', 'tools', 'rm', name, '--bot', botSelector, '--json'], opts));
}

export async function listAutomations(cli, opts = {}) {
  const raw = unwrap(await runOrcaCli(cli, ['automations', 'list', '--json'], opts));
  return Array.isArray(raw?.automations) ? raw.automations : [];
}

export async function createWebhookAutomation(cli, { botSelector, name, prompt, triggerSpec }, opts = {}) {
  const raw = unwrap(await runOrcaCli(cli, [
    'automations', 'create',
    '--bot', botSelector,
    '--name', name,
    '--runs-in', 'new',
    '--results-to', 'none',
    '--on', triggerSpec,
    '--prompt', prompt,
    '--json',
  ], opts));
  return raw?.automation ?? raw;
}

export async function removeAutomation(cli, automationId, opts = {}) {
  return unwrap(await runOrcaCli(cli, ['automations', 'remove', automationId, '--json'], opts));
}

export async function listWebhooks(cli, botSelector, opts = {}) {
  const raw = unwrap(await runOrcaCli(cli, ['webhooks', 'list', '--bot', botSelector, '--json'], opts));
  return Array.isArray(raw?.hooks) ? raw.hooks : [];
}

// ---------------------------------------------------------------------------
// RPC-first 外观：优先直连本机 Orca runtime（毫秒级），失败时退回官方 CLI。
// 读取类始终可退回；写入类仅在「方法不存在 / 参数不匹配」这类明确未执行时退回，避免重复创建。
// ---------------------------------------------------------------------------

export const EVENT_ONLY_SCHEDULE = Object.freeze({
  rrule: 'FREQ=DAILY;BYHOUR=0;BYMINUTE=0',
  dtstart: Date.UTC(9999, 0, 1),
});

function shouldFallbackToCli(err) {
  const code = String(err?.code ?? '').toLowerCase();
  const msg = String(err?.message ?? '').toLowerCase();
  if (code === 'unknown_method' || code === 'invalid_params' || code === 'not_permitted' || code === 'unavailable') return true;
  return /unknown method|unknown_method|invalid params|invalid_params|no such method|not supported/.test(msg);
}

function mapBot(b) {
  return {
    id: String(b.id ?? ''),
    name: String(b.name ?? ''),
    agent: String(b.agent ?? ''),
    paused: b.paused === true,
  };
}

export function createOrcaApi({ cli, rpcCall, raw = null, log = null }) {
  const fallbackCli = raw ?? {
    listBots, listBotTools, addBotTool, removeBotTool,
    listAutomations, createWebhookAutomation, removeAutomation, listWebhooks,
  };
  const warn = (msg) => { try { log?.warn?.(msg); } catch { /* ignore */ } };
  const rpc = async (method, params) => {
    if (typeof rpcCall !== 'function') throw new Error('unknown_method');
    return rpcCall(method, params);
  };

  return {
    async listBots() {
      try {
        const res = await rpc('bots.list', {});
        if (Array.isArray(res?.bots)) {
          return res.bots.map(mapBot).filter((b) => b.id && b.name);
        }
      } catch (err) {
        warn(`RPC bots.list 失败，改用 CLI：${err?.message ?? err}`);
      }
      return fallbackCli.listBots(cli);
    },

    async listBotTools(_cli, botSelector, opts = {}) {
      try {
        const res = await rpc('bots.tools.list', { botId: botSelector });
        if (res && Array.isArray(res.own)) {
          return { own: res.own, inherited: Array.isArray(res.inherited) ? res.inherited : [] };
        }
      } catch (err) {
        if (!shouldFallbackToCli(err)) throw err;
        warn(`RPC bots.tools.list 不可用，改用 CLI：${err?.message ?? err}`);
      }
      return fallbackCli.listBotTools(cli, botSelector, opts);
    },

    async addBotTool(_cli, botSelector, name, source, opts = {}) {
      try {
        const res = await rpc('bots.tools.add', { botId: botSelector, name, source });
        return res?.tool ?? res;
      } catch (err) {
        if (!shouldFallbackToCli(err)) throw err;
        warn(`RPC bots.tools.add 不可用，改用 CLI：${err?.message ?? err}`);
      }
      return fallbackCli.addBotTool(cli, botSelector, name, source, opts);
    },

    async removeBotTool(_cli, botSelector, name, opts = {}) {
      try {
        return await rpc('bots.tools.remove', { botId: botSelector, name });
      } catch (err) {
        if (!shouldFallbackToCli(err)) throw err;
        warn(`RPC bots.tools.remove 不可用，改用 CLI：${err?.message ?? err}`);
      }
      return fallbackCli.removeBotTool(cli, botSelector, name, opts);
    },

    async listAutomations(_cli, opts = {}) {
      try {
        const res = await rpc('automation.list', {});
        if (Array.isArray(res?.automations)) return res.automations;
      } catch (err) {
        warn(`RPC automation.list 失败，改用 CLI：${err?.message ?? err}`);
      }
      return fallbackCli.listAutomations(cli, opts);
    },

    async createWebhookAutomation(_cli, input, opts = {}) {
      const trigger = input.trigger;
      const botId = input.bot?.id ?? input.botSelector;
      const agentId = input.bot?.agent;
      if (trigger && botId && agentId) {
        try {
          const res = await rpc('automation.create', {
            name: input.name,
            prompt: input.prompt,
            agentId,
            bot: { botId, runsIn: 'new', resultsTo: 'none' },
            workspaceMode: 'existing',
            ...EVENT_ONLY_SCHEDULE,
            enabled: true,
            on: [trigger],
          });
          if (res?.automation) return res.automation;
        } catch (err) {
          if (!shouldFallbackToCli(err)) throw err;
          warn(`RPC automation.create 不可用，改用 CLI：${err?.message ?? err}`);
        }
      }
      return fallbackCli.createWebhookAutomation(cli, input, opts);
    },

    async removeAutomation(_cli, automationId, opts = {}) {
      try {
        return await rpc('automation.delete', { id: automationId });
      } catch (err) {
        if (!shouldFallbackToCli(err)) throw err;
        warn(`RPC automation.delete 不可用，改用 CLI：${err?.message ?? err}`);
      }
      return fallbackCli.removeAutomation(cli, automationId, opts);
    },

    async listWebhooks(_cli, botSelector, opts = {}) {
      try {
        const res = await rpc('webhooks.list', { botId: botSelector });
        if (Array.isArray(res?.hooks)) return res.hooks;
      } catch (err) {
        warn(`RPC webhooks.list 失败，改用 CLI：${err?.message ?? err}`);
      }
      return fallbackCli.listWebhooks(cli, botSelector, opts);
    },

    /**
     * 升级旧连接对应的自动化：当 prompt 或 webhook 的 pick 字段缺失时，用 CLI 编辑更新
     * （保留自动化 id / webhook id 不变）。返回 true 表示做了更新。
     */
    async syncAutomation(automationId, { prompt, triggerSpec, requiredPick = [] } = {}) {
      if (!automationId || !prompt || !triggerSpec) return false;
      try {
        const res = await rpc('automation.show', { id: automationId });
        const automation = res?.automation;
        if (!automation) return false;
        const rule = (automation.on ?? []).find((t) => t && t.source === 'webhook');
        const pick = Array.isArray(rule?.pick) ? rule.pick : [];
        const missing = requiredPick.filter((p) => !pick.includes(p));
        if (missing.length === 0 && automation.prompt === prompt) return false;
        await runOrcaCli(cli, [
          'automations', 'edit', automationId,
          '--on', triggerSpec,
          '--prompt', prompt,
          '--json',
        ], { timeoutMs: 25000 });
        return true;
      } catch (err) {
        warn(`同步自动化配置失败：${err?.message ?? err}`);
        return false;
      }
    },
  };
}
