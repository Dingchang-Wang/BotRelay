// QR-code provisioning client for WeCom API-mode smart bots.
//
// Protocol follows the MIT-licensed WeComTeam/wecom-cli (src/auth/qrcode.rs).
//   GET https://work.weixin.qq.com/ai/qc/generate?source=wecom_cli_external&plat=<1|2|3>
//       → { data: { scode, auth_url } }
//   GET https://work.weixin.qq.com/ai/qc/query_result?scode=<scode>
//       → { data: { status, bot_info: { botid, secret } } }   status: init|success|expire|cancel|fail
// Poll every three seconds for at most five minutes. The worker generates the SVG from auth_url
// locally, without sending it to a third-party QR service.

export const QR_SOURCE = 'wecom_cli_external';
export const QR_GENERATE_URL = 'https://work.weixin.qq.com/ai/qc/generate';
export const QR_QUERY_URL = 'https://work.weixin.qq.com/ai/qc/query_result';
export const QR_POLL_INTERVAL_MS = 3000;
export const QR_TTL_MS = 5 * 60 * 1000;

/** plat: 1=macOS, 2=Windows, 3=Linux, otherwise 0. */
export function platCode(platform = process.platform) {
  if (platform === 'darwin') return 1;
  if (platform === 'win32') return 2;
  if (platform === 'linux') return 3;
  return 0;
}

export function generateUrl(platform = process.platform) {
  return `${QR_GENERATE_URL}?source=${QR_SOURCE}&plat=${platCode(platform)}`;
}

export function queryUrl(scode) {
  return `${QR_QUERY_URL}?scode=${encodeURIComponent(String(scode ?? ''))}`;
}

export function parseGenerateResponse(json) {
  const d = json && typeof json === 'object' ? json.data : null;
  const scode = d && typeof d.scode === 'string' ? d.scode.trim() : '';
  const authUrl = d && typeof d.auth_url === 'string' ? d.auth_url.trim() : '';
  if (!scode || !authUrl) {
    return { ok: false, error: '企微返回的二维码数据结构异常（缺少 scode 或 auth_url），请稍后重试。' };
  }
  try {
    const link = new URL(authUrl);
    if (link.protocol === 'https:' && !link.username && !link.password) return { ok: true, scode, authUrl };
  } catch { /* reject malformed QR targets */ }
  return { ok: false, error: '企微返回的扫码地址无效，请重新生成二维码。' };
}

/**
 * Returns { status, kind, botId?, secret?, error? }:
 *   kind: 'init' | 'pending' | 'success' | 'expired' | 'cancel' | 'fail' | 'error'
 */
export function parseQueryResponse(json) {
  const d = json && typeof json === 'object' ? json.data : null;
  const raw = d && typeof d.status === 'string' ? d.status.trim() : '';
  const status = raw.toLowerCase();
  if (!status) return { status: '', kind: 'error', error: '企微返回的扫码状态为空。' };

  if (status === 'success') {
    const info = d.bot_info && typeof d.bot_info === 'object' ? d.bot_info : {};
    const botId = typeof info.botid === 'string' ? info.botid.trim() : '';
    const secret = typeof info.secret === 'string' ? info.secret.trim() : '';
    if (!botId || !secret) {
      return { status, kind: 'error', error: '扫码成功但企微未返回 Bot 信息，请重新生成二维码。' };
    }
    return { status, kind: 'success', botId, secret };
  }
  if (/expire/.test(status)) return { status, kind: 'expired', error: '二维码已过期，请重新生成。' };
  if (/cancel/.test(status)) return { status, kind: 'cancel', error: '你已取消扫码，请重新生成。' };
  if (/fail|error/.test(status)) return { status, kind: 'fail', error: '企微返回扫码失败，请重新生成。' };
  if (/continue|scanned|scan/.test(status)) return { status, kind: 'pending' };
  return { status, kind: 'init' };
}

export async function getJson(url, { fetchImpl = globalThis.fetch, timeoutMs = 15000 } = {}) {
  if (typeof fetchImpl !== 'function') throw new Error('当前运行环境没有 fetch，无法访问企微接口。');
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetchImpl(url, { method: 'GET', signal: ctrl.signal, redirect: 'error' });
    if (!res.ok) {
      try { await res.body?.cancel?.(); } catch { /* already closed */ }
      throw new Error(`企微接口 HTTP ${res.status}`);
    }
    const body = await res.text();
    try { return JSON.parse(body); } catch { throw new Error('企微接口返回的不是 JSON，请检查网络或代理。'); }
  } finally {
    clearTimeout(timer);
  }
}

export async function requestQrCode({ fetchImpl, platform } = {}) {
  const json = await getJson(generateUrl(platform), { fetchImpl });
  return parseGenerateResponse(json);
}

export async function pollQrCode(scode, { fetchImpl } = {}) {
  const json = await getJson(queryUrl(scode), { fetchImpl });
  return parseQueryResponse(json);
}
