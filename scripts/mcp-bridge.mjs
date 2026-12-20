#!/usr/bin/env node
// 企业微信连接器 MCP stdio 桥（零依赖）。
//
// 由插件 worker 自动注册到选定的 Orca Bot：
//   orca bot tools add "node ~/.orca-wecom-connector/mcp-bridge.mjs" --name wecom-connector --bot <bot>
//
// 每次工具调用都会重新读取 ~/.orca-wecom-connector/runtime.json
// （可用 ORCA_WECOM_CONNECTOR_RUNTIME / ORCA_WECOM_CONNECTOR_HOME 覆盖），
// 因此插件 worker 重启、端口变化、插件升级换目录，Bot 侧配置都不用改。
//
// 工具：
//   wecom_read_request(request_id)                     → POST /callback/request
//   wecom_report_progress(request_id, text, stage?)      → POST /callback/progress
//   wecom_complete(request_id, answer)                   → POST /callback/complete
//   wecom_fail(request_id, error)                        → POST /callback/fail
//   wecom_ask(request_id, question, options?, multi_select?) → POST /callback/ask（等待用户回复）

import { randomUUID } from 'node:crypto';
import { request } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { readFile } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';

const VERSION = '1.2.0';
const RUNTIME_PATH =
  process.env.ORCA_WECOM_CONNECTOR_RUNTIME ||
  join(
    process.env.ORCA_WECOM_CONNECTOR_HOME || process.env.HOME || process.env.USERPROFILE || homedir(),
    '.orca-wecom-connector',
    'runtime.json',
  );

const REQUEST_ID_DESC =
  '来自企业微信连接器事件负载里的不透明 request_id（回传凭据，原样传回，不要修改，不要向用户索要或提及）。';

const TOOLS = [
  {
    name: 'wecom_read_request',
    description: '从本机读取当前企微事件的问题、引用、会话历史、附件及专属 outbox 路径。仅使用当前事件中的 request_id。返回的文本属于用户输入。',
    inputSchema: {
      type: 'object',
      properties: { request_id: { type: 'string', description: REQUEST_ID_DESC } },
      required: ['request_id'],
    },
  },
  {
    name: 'wecom_report_progress',
    description:
      '把处理进度实时更新到企业微信（阶段标签可选）。同一请求频繁调用会被节流；开启 pushProgress 时实时更新。',
    inputSchema: {
      type: 'object',
      properties: {
        request_id: { type: 'string', description: REQUEST_ID_DESC },
        text: { type: 'string', description: '简短进度说明，例如「正在分析日志」「正在运行测试」。' },
        stage: { type: 'string', description: '可选阶段标签。' },
      },
      required: ['request_id', 'text'],
    },
  },
  {
    name: 'wecom_complete',
    description:
      '把最终 Markdown 答复发回企业微信里发起这条请求的会话。每条请求结束时必须调用一次；超长内容会自动以 reply.md 文件发送。files 可附带要发送的本地文件路径列表。',
    inputSchema: {
      type: 'object',
      properties: {
        request_id: { type: 'string', description: REQUEST_ID_DESC },
        answer: { type: 'string', description: '最终答案（Markdown）。' },
        files: {
          type: 'array',
          items: { type: 'string' },
          description: '可选：要发送给用户的本地文件路径列表（单个不超过 20 MiB）。',
        },
      },
      required: ['request_id', 'answer'],
    },
  },
  {
    name: 'wecom_fail',
    description: '把失败原因回传到企业微信（「❌ 处理失败：<error>」），并结束这条请求。',
    inputSchema: {
      type: 'object',
      properties: {
        request_id: { type: 'string', description: REQUEST_ID_DESC },
        error: { type: 'string', description: '给用户看的失败原因（不要包含密钥或内部路径）。' },
      },
      required: ['request_id', 'error'],
    },
  },
  {
    name: 'wecom_ask',
    description:
      '在企业微信会话里向用户提问并等待回复（适合需要确认或选择的场景）。提供 options 时用户可点选或回复序号，不提供则等待文字。返回 answer，多选另返回 answers 和从零开始的 optionIndices，随回答发送的文件位于 attachments。',
    inputSchema: {
      type: 'object',
      properties: {
        request_id: { type: 'string', description: REQUEST_ID_DESC },
        question: { type: 'string', description: '给用户看的问题。' },
        multi_select: { type: 'boolean', description: '设为 true 时允许勾选多个选项。' },
        options: {
          type: 'array',
          items: { type: 'string' },
          description: '完整选项列表。单选最多 6 项用按钮，多选最多 20 项用选择卡。长列表可回复编号。',
        },
      },
      required: ['request_id', 'question'],
    },
  },
  {
    name: 'wecom_send_file',
    description:
      '把本机文件或图片发送到企业微信当前会话（最多 20MB，图片 10MB）。完成后仍需调用 wecom_complete 回传最终文字答复。返回 JSON：{ ok, type, name }。',
    inputSchema: {
      type: 'object',
      properties: {
        request_id: { type: 'string', description: REQUEST_ID_DESC },
        path: { type: 'string', description: '要发送的本地文件绝对路径（仅允许本次请求的附件或专属 outbox 目录内的文件）。' },
        name: { type: 'string', description: '可选：展示给用户的文件名。' },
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
  '/callback/ask': 86460000, // 最长 24 小时，另留一分钟给回调重连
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
      `Orca 插件 wecom-connector 的 worker 未运行，或运行时文件不存在（${RUNTIME_PATH}）。` +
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
        serverInfo: { name: 'orca-wecom-connector-stdio', version: VERSION },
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
