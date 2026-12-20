// Local history is shared only within the original connection and chat. Favor
// recent complete messages, budgeting the whole conversation instead of 800 chars per turn.
export const MAX_ROUNDS = 16;
export const MAX_MESSAGES = MAX_ROUNDS * 2;
export const MAX_TOTAL_CHARS = 32768;
export const LEGACY_HISTORY = { maxMessages: 16, maxChars: 8000, maxText: 800 };

export function clip(text, n = MAX_TOTAL_CHARS) {
  const s = String(text ?? '');
  if (s.length <= n) return s;
  if (n < 2) return n === 1 ? '…' : '';
  const left = Math.floor((n - 1) / 2);
  const right = n - left - 1;
  return s.slice(0, left).replace(/[\uD800-\uDBFF]$/, '') + '…' +
    s.slice(-right).replace(/^[\uDC00-\uDFFF]/, '');
}

export function appendRound(rounds, { user = '', assistant = '', at = new Date().toISOString() } = {}) {
  return normalizeRounds([...(Array.isArray(rounds) ? rounds : []), { user, assistant, at }]);
}

export function normalizeRounds(saved) {
  if (!Array.isArray(saved)) return [];
  const out = [];
  let budget = MAX_TOTAL_CHARS;
  for (let i = saved.length - 1; i >= 0 && out.length < MAX_ROUNDS && budget > 48; i--) {
    const r = saved[i];
    if (!r || (typeof r.user !== 'string' && typeof r.assistant !== 'string')) continue;
    const rawUser = typeof r.user === 'string' ? r.user : '';
    const rawReply = typeof r.assistant === 'string' ? r.assistant : '';
    // A very long answer should not displace the question that prompted it.
    budget -= 48;
    const reserve = Math.min(rawReply.length, Math.floor(budget / 2));
    const user = clip(rawUser, budget - reserve);
    const assistant = clip(rawReply, budget - user.length);
    out.push({ user, assistant, at: typeof r.at === 'string' ? r.at : '' });
    budget -= user.length + assistant.length;
  }
  return out.reverse();
}

export function buildHistory(rounds, { maxMessages = MAX_MESSAGES, maxChars = MAX_TOTAL_CHARS, maxText = maxChars } = {}) {
  const picked = [];
  let budget = maxChars;
  for (let i = (rounds?.length ?? 0) - 1; i >= 0 && picked.length < maxMessages; i--) {
    const r = rounds[i];
    if (!r || typeof r !== 'object') continue;
    const at = typeof r.at === 'string' ? r.at : '';
    for (const role of ['assistant', 'user']) {
      if (picked.length >= maxMessages || budget <= 24) break;
      const text = clip(r[role], Math.min(budget - 24, maxText));
      if (!text) continue;
      picked.push({ role, text, at });
      budget -= text.length + 24;
    }
  }
  return picked.reverse();
}
