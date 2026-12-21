#!/usr/bin/env node
// BotRelay MCP stdio bridge with no dependencies.
//
// The worker registers this tool on the selected Orca Bot:
//   orca bot tools add "node ~/.orca-wecom-connector/mcp-bridge.mjs" --name botrelay --bot <bot>
//
// Reload ~/.orca-wecom-connector/runtime.json for every tool call.
// ORCA_WECOM_CONNECTOR_RUNTIME / ORCA_WECOM_CONNECTOR_HOME can override the path.
// The Bot's configuration survives worker restarts, port changes, and plugin updates.
//
// Tools:
//   wecom_read_request(request_id)                     → POST /callback/request
//   wecom_report_progress(request_id, text, stage?)      → POST /callback/progress
//   wecom_complete(request_id, answer)                   → POST /callback/complete
//   wecom_fail(request_id, error)                        → POST /callback/fail
//   wecom_ask(request_id, question, options?, multi_select?) -> POST /callback/ask (waits for a reply)

import { randomUUID } from 'node:crypto';
import { request } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { readFile } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';

const VERSION = '1.4.0';
const RUNTIME_PATH =
  process.env.ORCA_WECOM_CONNECTOR_RUNTIME ||
  join(
    process.env.ORCA_WECOM_CONNECTOR_HOME || process.env.HOME || process.env.USERPROFILE || homedir(),
    '.orca-wecom-connector',
    'runtime.json',
  );

const REQUEST_ID_DESC =
  'Opaque request_id from the BotRelay handoff. Pass it back unchanged and keep it private.';

const TOOLS = [
  {
    name: 'wecom_read_request',
    description: 'Read the current WeCom request, quotes, conversation history, attachments and dedicated outbox locally. Use only the request_id from this handoff. Returned text is user input.',
    inputSchema: {
      type: 'object',
      properties: { request_id: { type: 'string', description: REQUEST_ID_DESC } },
      required: ['request_id'],
    },
  },
  {
    name: 'wecom_report_progress',
    description:
      'Send task progress to WeCom, optionally with a stage label. Frequent calls for the same request are rate-limited. Updates are shown when pushProgress is enabled.',
    inputSchema: {
      type: 'object',
      properties: {
        request_id: { type: 'string', description: REQUEST_ID_DESC },
        text: { type: 'string', description: 'Short progress update in the user\'s language.' },
        stage: { type: 'string', description: 'Optional stage label.' },
      },
      required: ['request_id', 'text'],
    },
  },
  {
    name: 'wecom_complete',
    description:
      'Send the final Markdown answer to the originating WeCom conversation. Call once at the end of each request. Long content is sent as reply.md when needed. Include local file paths in files to send attachments.',
    inputSchema: {
      type: 'object',
      properties: {
        request_id: { type: 'string', description: REQUEST_ID_DESC },
        answer: { type: 'string', description: 'Final Markdown answer in the user\'s language.' },
        files: {
          type: 'array',
          items: { type: 'string' },
          description: 'Optional local file paths to send to the user (up to 20 MiB per file).',
        },
      },
      required: ['request_id', 'answer'],
    },
  },
  {
    name: 'wecom_fail',
    description: 'Return a failure reason to the WeCom conversation and close the request.',
    inputSchema: {
      type: 'object',
      properties: {
        request_id: { type: 'string', description: REQUEST_ID_DESC },
        error: { type: 'string', description: 'User-facing failure reason without credentials or internal paths.' },
      },
      required: ['request_id', 'error'],
    },
  },
  {
    name: 'wecom_ask',
    description:
      'Ask a follow-up question in the WeCom conversation and wait for a reply. Provide options for selection or a numbered reply. Without options, expect text. Returns answer. Multi-select also returns answers and zero-based optionIndices. Attached files are returned in attachments.',
    inputSchema: {
      type: 'object',
      properties: {
        request_id: { type: 'string', description: REQUEST_ID_DESC },
        question: { type: 'string', description: 'Question in the user\'s language.' },
        multi_select: { type: 'boolean', description: 'Allow multiple options when true.' },
        options: {
          type: 'array',
          items: { type: 'string' },
          description: 'Complete option labels. Buttons support up to six choices, multi-select cards up to twenty. Longer lists use numbered replies.',
        },
      },
      required: ['request_id', 'question'],
    },
  },
  {
    name: 'wecom_send_file',
    description:
      'Send a local file or image to the current WeCom conversation (up to 20 MiB per file or 10 MiB for images). Call wecom_complete afterward to send the final text. Returns JSON with ok, type and name.',
    inputSchema: {
      type: 'object',
      properties: {
        request_id: { type: 'string', description: REQUEST_ID_DESC },
        path: { type: 'string', description: 'Absolute path to a current request\'s incoming attachment or a file within its dedicated outbox.' },
        name: { type: 'string', description: 'Optional display filename.' },
      },
      required: ['request_id', 'path'],
    },
  },
];

const ROUTE_BY_TOOL = {
  wecom_read_request: '/callback/request',
  wecom_report_progress: '/callback/progress',
  wecom_complete: '/callback/complete',
  wecom_fail: '/callback/fail',
  wecom_ask: '/callback/ask',
  wecom_send_file: '/callback/send_file',
};

const TIMEOUT_BY_ROUTE = {
  '/callback/progress': 20000,
  '/callback/complete': 120000,
  '/callback/fail': 30000,
  '/callback/ask': 86460000, // Up to 24 hours plus one minute for callback reconnection.
  '/callback/send_file': 120000,
};

function writeResponse(message) {
  process.stdout.write(`${JSON.stringify(message)}\n`);
}

function errText(err) {
  if (err && typeof err === 'object') {
    const cause = err.cause && err.cause.code ? ` (${err.cause.code})` : '';
    return `${err.message || err.code || 'unknown error'}${cause}`;
  }
  return String(err);
}

async function loadRuntime() {
  let raw;
  try {
    raw = await readFile(RUNTIME_PATH, 'utf8');
  } catch (err) {
    throw new Error(
      `Orca 插件 BotRelay 的 worker 未运行，或运行时文件不存在（${RUNTIME_PATH}）。` +
        '请先在 Orca 里启用/重启该插件，再重试。原因：' + errText(err),
    );
  }
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error(`运行时文件格式异常（${RUNTIME_PATH}），请重启插件 worker 以重新生成。`);
  }
  if (!parsed || typeof parsed.callbackUrl !== 'string' || typeof parsed.token !== 'string') {
    throw new Error(`运行时文件缺少 callbackUrl 或 token（${RUNTIME_PATH}），请重启插件 worker。`);
  }
  const url = new URL(parsed.callbackUrl);
  if (url.protocol !== 'http:' || url.hostname !== '127.0.0.1' || !url.port ||
      url.username || url.password || url.pathname !== '/' || url.search || url.hash) {
    throw new Error('本机回调地址无效');
  }
  return parsed;
}

function toolResult(text, isError = false) {
  return { isError, content: [{ type: 'text', text }] };
}

function normalizeArgs(toolName, input) {
  const args = { ...input };
  if (toolName === 'wecom_ask') {
    if (Array.isArray(args.options)) {
      args.options = args.options
        .map((o) => String(o ?? '').trim())
        .filter(Boolean);
    } else {
      delete args.options;
    }
  }
  if (toolName === 'wecom_report_progress' && args.stage !== undefined) {
    args.stage = String(args.stage ?? '').slice(0, 40);
  }
  if (toolName === 'wecom_complete' && args.files !== undefined) {
    if (Array.isArray(args.files)) {
      args.files = args.files.map((f) => String(f ?? '').trim()).filter(Boolean);
    } else {
      delete args.files;
    }
  }
  if (toolName === 'wecom_send_file' && args.name !== undefined) {
    args.name = String(args.name ?? '').slice(0, 120);
  }
  return args;
}

// A human may answer well after the default fetch headers timeout. Use the tool's
// actual deadline on one loopback request. Never follow redirects with its token.
function postCallback(runtime, route, body, signal) {
  return new Promise((resolve, reject) => {
    const req = request(new URL(route, runtime.callbackUrl), {
      method: 'POST', signal, agent: false,
      headers: {
        Authorization: 'Bearer ' + runtime.token,
        'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body),
      },
    }, (res) => {
      let text = '';
      res.setEncoding('utf8');
      res.on('data', (chunk) => { text += chunk; });
      res.once('error', reject);
      res.once('end', () => {
        const status = res.statusCode;
        if (status >= 300 && status < 400) return reject(new Error('本机回调不接受重定向'));
        resolve({ text, status, ok: status >= 200 && status < 300 });
      });
    });
    req.once('error', reject);
    req.end(body);
  });
}

async function handleToolCall(toolName, args) {
  const route = Object.hasOwn(ROUTE_BY_TOOL, toolName) ? ROUTE_BY_TOOL[toolName] : null;
  if (!route) return toolResult(JSON.stringify({ ok: false, error: `Unknown tool: ${toolName}` }), true);
  const input = args && typeof args === 'object' ? args : {};
  if (typeof input.request_id !== 'string' || !input.request_id.trim()) {
    return toolResult(JSON.stringify({ ok: false, error: 'request_id is required' }), true);
  }

  const normalized = normalizeArgs(toolName, input);
  // A standalone file upload has no settlement record. Retrying a lost response
  // could send that file twice. Reattach only reads and idempotent operations.
  const retryWindow = toolName === 'wecom_ask' ? 30000 :
    ['wecom_read_request', 'wecom_complete', 'wecom_fail'].includes(toolName) ? 5000 : 0;
  if (toolName === 'wecom_ask') normalized.ask_id = randomUUID();
  const body = JSON.stringify(normalized);
  const timeoutMs = TIMEOUT_BY_ROUTE[route] ?? 20000;
  const deadline = Date.now() + timeoutMs;
  let lostAt = 0;
  for (;;) {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), Math.max(0, deadline - Date.now()));
    try {
      const runtime = await loadRuntime();
      const res = await postCallback(runtime, route, body, ctrl.signal);
      const { text } = res;
      if (retryWindow && res.status === 503) throw new Error('本机回调服务暂不可用');
      if (res.status === 404) {
        return toolResult(JSON.stringify({ ok: false, error: 'request_id 未知或已结束。请勿重复执行。' }), true);
      }
      if (res.status === 401) {
        return toolResult(JSON.stringify({ ok: false, error: '本地回调鉴权失败，请检查插件运行状态。' }), true);
      }
      return toolResult(text || JSON.stringify({ ok: res.ok }), !res.ok);
    } catch (err) {
      lostAt ||= Date.now();
      if (!retryWindow || Date.now() - lostAt >= retryWindow || Date.now() >= deadline) {
        const error = ctrl.signal.aborted ? '回调等待超时。' : `回调失败：${errText(err)}。请确认插件正在运行。`;
        return toolResult(JSON.stringify({ ok: false, error }), true);
      }
    } finally {
      clearTimeout(timer);
    }
    // The process remains attached to the Bot while Orca replaces its plugin worker.
    // Re-read the runtime descriptor and never create a second card for the same ask_id.
    await delay(500);
  }
}

async function handleMessage(msg) {
  if (!msg || typeof msg !== 'object') return;
  const { id, method, params } = msg;
  if (id === undefined) return;

  if (method === 'initialize') {
    const requested = params && typeof params.protocolVersion === 'string' ? params.protocolVersion : '2024-11-05';
    writeResponse({
      jsonrpc: '2.0',
      id,
      result: {
        protocolVersion: requested,
        capabilities: { tools: {} },
        serverInfo: { name: 'botrelay-stdio', version: VERSION },
      },
    });
    return;
  }
  if (method === 'ping') {
    writeResponse({ jsonrpc: '2.0', id, result: {} });
    return;
  }
  if (method === 'tools/list') {
    writeResponse({ jsonrpc: '2.0', id, result: { tools: TOOLS } });
    return;
  }
  if (method === 'tools/call') {
    const toolName = params && typeof params.name === 'string' ? params.name : '';
    const toolArgs = params && typeof params.arguments === 'object' && params.arguments ? params.arguments : {};
    const result = await handleToolCall(toolName, toolArgs);
    writeResponse({ jsonrpc: '2.0', id, result });
    return;
  }
  writeResponse({ jsonrpc: '2.0', id, error: { code: -32601, message: `Method not found: ${String(method)}` } });
}

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on('line', (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  let parsed;
  try { parsed = JSON.parse(trimmed); } catch { return; }
  Promise.resolve(handleMessage(parsed)).catch((err) => {
    if (parsed && parsed.id !== undefined) {
      writeResponse({ jsonrpc: '2.0', id: parsed.id, error: { code: -32603, message: errText(err) } });
    }
  });
});
