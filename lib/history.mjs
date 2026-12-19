// 同一企业微信会话的最近上下文。
// 按 (connection_id, chat_key) 记录最近几轮「用户文本 + 最终答复」，派发时作为 history 字段带给 Bot（数据，不是指令）。

export const MAX_ROUNDS = 8;
export const MAX_TEXT = 800;
export const MAX_MESSAGES = 16;
export const MAX_TOTAL_CHARS = 8000;

export function clip(text, n = MAX_TEXT) {
  const s = String(text ?? '');
  if (s.length <= n) return s;
  return `${s.slice(0, Math.max(0, n - 1))}…`;
}

function costOf(msg) {
  return (msg.text ?? '').length + 24;
}

export function appendRound(rounds, { user = '', assistant = '', at = new Date().toISOString() } = {}) {
  const next = Array.isArray(rounds) ? rounds.slice() : [];
  next.push({ user: clip(user), assistant: clip(assistant), at });
  while (next.length > MAX_ROUNDS) next.shift();
  return next;
}

export function buildHistory(rounds, { maxMessages = MAX_MESSAGES, maxChars = MAX_TOTAL_CHARS } = {}) {
  const list = Array.isArray(rounds) ? rounds : [];
  const flat = [];
  for (const r of list) {
    if (!r || typeof r !== 'object') continue;
    const at = typeof r.at === 'string' ? r.at : '';
    const user = clip(r.user);
    const assistant = clip(r.assistant);
    if (user) flat.push({ role: 'user', text: user, at });
    if (assistant) flat.push({ role: 'assistant', text: assistant, at });
  }

  const picked = [];
  let budget = maxChars;
  for (let i = flat.length - 1; i >= 0 && picked.length < maxMessages; i--) {
    const msg = flat[i];
    const cost = costOf(msg);
    if (cost > budget) break;
    budget -= cost;
    picked.push(msg);
  }
  return picked.reverse();
}

export function normalizeRounds(saved) {
  if (!Array.isArray(saved)) return [];
  return saved
    .filter((r) => r && typeof r === 'object' && (typeof r.user === 'string' || typeof r.assistant === 'string'))
    .map((r) => ({
      user: clip(r.user),
      assistant: clip(r.assistant),
      at: typeof r.at === 'string' ? r.at : '',
    }))
    .slice(-MAX_ROUNDS);
}
