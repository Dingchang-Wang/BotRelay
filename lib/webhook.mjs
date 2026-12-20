// 把一条请求 POST 到 Orca Bot 的 webhook.call 自动化。

import { formatError, maskUrl } from './util.mjs';

export const DEFAULT_RETRY_DELAYS_MS = [0, 600, 1800];
export const DEFAULT_TIMEOUT_MS = 15000;

export function isRetryableStatus(status) {
  return status === 408 || status === 429 || (status >= 500 && status <= 599);
}

export function buildDispatchPayload(item, history = []) {
  return {
    request_id: item.request_id,
    connection_id: item.connection_id,
    bot_label: item.bot_label,
    chat_key: item.chat_key,
    chat_type: item.chat_type,
    sender_id: item.sender_id,
    sender_name: item.sender_name,
    msgtype: item.msgtype || 'text',
    text: item.text,
    received_at: item.received_at,
    history: Array.isArray(history) ? history : [],
    attachments: Array.isArray(item.attachments) ? item.attachments : [],
    context: Array.isArray(item.context) ? item.context : [],
  };
}

export async function postToBotWebhook(
  url,
  payload,
  {
    fetchImpl = globalThis.fetch,
    sleep = (ms) => new Promise((r) => setTimeout(r, ms)),
    retryDelays = DEFAULT_RETRY_DELAYS_MS,
    timeoutMs = DEFAULT_TIMEOUT_MS,
    onAttempt = null,
    signal,
  } = {},
) {
  if (typeof fetchImpl !== 'function') {
    return { ok: false, attempts: 0, retryable: false, error: '当前运行环境没有 fetch，无法调用 Orca Bot webhook。' };
  }
  if (!/^https?:\/\//i.test(String(url ?? ''))) {
    return { ok: false, attempts: 0, retryable: false, error: 'Webhook URL 未配置或格式不正确。' };
  }
  const attempts = Math.max(1, retryDelays.length);
  let last = { ok: false, attempts: 0, retryable: false, error: 'unknown error' };

  for (let i = 0; i < attempts; i++) {
    if (signal?.aborted) break;
    const delay = retryDelays[i] ?? 0;
    if (delay > 0) await sleep(delay);
    if (signal?.aborted) break;
    const attempt = i + 1;
    onAttempt?.(attempt, attempts);

    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    try {
      const res = await fetchImpl(url, {
        method: 'POST', redirect: 'error',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
        signal: signal ? AbortSignal.any([signal, ctrl.signal]) : ctrl.signal,
      });
      const status = Number(res?.status) || 0;
      // Webhook response bodies may contain private event data. Only the status is needed.
      try { await res.body?.cancel?.(); } catch { /* already closed */ }
      if (status >= 200 && status < 300) return { ok: true, attempts: attempt, status };
      const retryable = isRetryableStatus(status);
      last = {
        ok: false,
        attempts: attempt,
        status,
        retryable,
        error: `Orca Bot webhook 返回 HTTP ${status}`,
      };
      if (!retryable) return last;
    } catch (err) {
      const aborted = err?.name === 'AbortError';
      last = {
        ok: false,
        attempts: attempt,
        retryable: true,
        error: aborted
          ? `调用 Orca Bot webhook 超时（${Math.round(timeoutMs / 1000)}s）`
          : `调用 Orca Bot webhook 失败：${formatError(err)}`,
      };
    } finally {
      clearTimeout(timer);
    }
  }
  return last;
}

export function describeDispatchResult(result, url) {
  const target = maskUrl(url);
  if (result.ok) return `已成功投递到 ${target}（HTTP ${result.status}，第 ${result.attempts} 次尝试）`;
  const retry = result.retryable ? '（可重试类错误，正式派发时会重试 3 次）' : '（不可重试类错误）';
  return `投递到 ${target} 失败${retry}：${result.error}`;
}
