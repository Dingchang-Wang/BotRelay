// Local IPC boundary for the automation created for this connector.
// Never select a session by timestamp, free text, Bot name, or "most recent chat".
import { createHash, randomUUID } from 'node:crypto';
import { AUTO_PROMPT, hookIdFromAutomation } from './provision.mjs';

const ACTIVE = new Set(['pending', 'dispatching', 'dispatched']);
const nonempty = (s) => typeof s === 'string' && s.trim() !== '';

export function matchRun(runs, meta, requestId) {
  if (!Array.isArray(runs) || !meta.automationId || !meta.hookId || !requestId) return null;
  const matches = runs.filter((run) => {
    const event = run?.event;
    return nonempty(run?.id) && run.automationId === meta.automationId && run.trigger === 'event' &&
      event?.source === 'webhook' && event.event === 'call' && event.subject === requestId &&
      event.webhook?.hookId === meta.hookId && nonempty(event.webhook.callId) && !event.webhook.sample;
  });
  return matches.length === 1 ? matches[0] : null;
}

export async function lookupRun(rpc, meta, requestId, runId, receivedAt) {
  if (!meta.automationId || !meta.hookId || !requestId) return null;
  const automationId = meta.automationId;
  if (runId) {
    const result = await rpc('automation.runs', { automationId, runId });
    if (result?.run?.id !== runId) return null;
    return matchRun([result.run], meta, requestId);
  }
  // During a disconnect this request may have scrolled off the latest page.
  // Time bounds the search only. Identity always comes from the exact Webhook event.
  const candidates = [], seen = new Set();
  const start = typeof receivedAt === 'number' ? receivedAt : Date.parse(receivedAt);
  let cursor;
  do {
    const page = await rpc('automation.runs', { automationId, limit: 20, ...(cursor && { cursor }) });
    if (!Array.isArray(page?.runs)) return null;
    for (const run of page.runs) if (run?.event?.subject === requestId) candidates.push(run);
    if (page.runs.at(-1)?.createdAt < start) break;
    cursor = page.nextCursor;
    if (seen.has(cursor)) return null;
    seen.add(cursor);
  } while (nonempty(cursor));
  return matchRun(candidates, meta, requestId);
}

// A run can end while its chat is being used for something else. Match the actual
// automation submission that opened this turn, even when it is older than the tail page.
// See Orca automationRunOperationId(run, 'run-message') and agentJournalSubmissionKey.
function runTurn(run, page, forPrompt) {
  const { itemId, turn } = page?.latestTurn ?? {};
  if (run?.sessionKind !== 'chat' || !nonempty(run.chatSessionId) || page?.sessionId !== run.chatSessionId ||
      !nonempty(page.epoch) || !Number.isSafeInteger(page.fence) || !nonempty(itemId) ||
      !nonempty(turn?.turnId) || (turn.state !== 'running' && !(forPrompt && turn.state === 'completed')) || !Number.isSafeInteger(run.createdAt)) return null;
  const hash = createHash('sha256').update(JSON.stringify({
    domain: 'automation:run-message', runId: run.id,
  })).digest('hex').slice(0, 32);
  const messageId = `${run.createdAt}-${hash}`;
  const sub = page.submissions?.find((s) => s.clientMessageId === messageId);
  const linked = turn.userItemId === 'orca:' + messageId ||
    (nonempty(sub?.providerItemId) && turn.userItemId === sub.providerItemId) ||
    (sub?.answeredInTurn?.via === 'start' && sub.answeredInTurn.turnItemId === itemId);
  return linked ? turn.turnId : null;
}

async function readRunPage(rpc, meta, run, forPrompt = false) {
  if (!ACTIVE.has(run?.status) || run.sessionKind !== 'chat' || !nonempty(run.chatSessionId)) return null;
  const { automation } = await rpc('automation.show', { id: meta.automationId });
  if (automation?.id !== meta.automationId || !meta.orcaBotId || automation.bot?.botId !== meta.orcaBotId ||
      automation.bot?.runsIn !== 'new' || hookIdFromAutomation(automation) !== meta.hookId) return null;
  const history = await rpc('agentSession.history', { sessionId: run.chatSessionId, direction: 'tail', limit: 20 });
  const tail = history?.ok && history.page;
  if (!tail || tail.sessionId !== run.chatSessionId || !tail.latestTurn?.turn) return null;
  if (runTurn(run, tail, forPrompt)) return tail;
  // Orca filters "submissions" to the current page, even for an active long turn.
  // Only use an older submission if the host still reports this exact turn as latest.
  let page = tail, previous = Infinity;
  while (page.hasOlder) {
    const cursor = page.window?.oldest ?? page.window?.nextCursor;
    if (cursor?.epoch !== tail.epoch || !Number.isSafeInteger(cursor.sequence) || cursor.sequence >= previous) break;
    previous = cursor.sequence;
    const result = await rpc('agentSession.history', {
      sessionId: run.chatSessionId, direction: 'before', limit: 200, cursor,
    });
    page = result?.ok && result.page;
    if (!page || page.sessionId !== tail.sessionId || page.epoch !== tail.epoch || page.fence !== tail.fence ||
        page.latestTurn?.itemId !== tail.latestTurn.itemId ||
        page.latestTurn?.turn?.turnId !== tail.latestTurn.turn.turnId ||
        page.latestTurn.turn.state !== tail.latestTurn.turn.state ||
        page.latestTurn.turn.userItemId !== tail.latestTurn.turn.userItemId) return null;
    if (runTurn(run, page, forPrompt)) return tail;
  }
  return null;
}

export async function isRunningTurn(rpc, meta, run) {
  // A live turn can legitimately outlast the WeCom stream. A quiet or stuck run
  // still obeys the configured inactivity timeout.
  if (run?.status !== 'dispatched' || run.waiting?.on === 'quiet') return false;
  return Boolean(await readRunPage(rpc, meta, run));
}

// automation.cancelRun closes a bookkeeping record while the Agent keeps running.
// Only interrupt a named turn. Never fall back to cancelling the whole conversation.
export async function cancelRun(rpc, meta, requestId, { retry, active = () => true, receivedAt, runId } = {}) {
  for (let i = 0; active(); i++) {
    const run = await lookupRun(rpc, meta, requestId, runId, receivedAt);
    if (run && !ACTIVE.has(run.status)) return false;
    const page = run && await readRunPage(rpc, meta, run);
    if (page) {
      const turnId = page.latestTurn.turn.turnId;
      if (!active()) return false;
      const fields = { turnId };
      const envelope = mutation('agentSession.cancel', page.sessionId, page.fence, fields);
      const result = await rpc('agentSession.cancel', { envelope, ...fields });
      return result?.ok === true && result.value?.turnId === turnId && result.value?.cancelled === true;
    }
    // A click can beat Webhook delivery and the first published turn.
    if (!retry || i >= 2 || !active()) return false;
    await retry(i === 0 ? 400 : 1200);
  }
  return false;
}

// Orca's bot-run-results publishes a run-scoped final answer on successful, unshared
// Bot turns. Never scrape chat history, provider output or a terminal as a substitute.
export async function finalRunReply(rpc, meta, run, requestId) {
  if (matchRun([run], meta, requestId) !== run || run.status !== 'completed' || run.error ||
      run.errorCode || run.sessionKind !== 'chat' || !nonempty(run.chatSessionId) || run.handledInTurn) return null;
  const snapshot = run.outputSnapshot;
  if (snapshot?.format !== 'plain_text' || snapshot.truncated !== false || !nonempty(snapshot.content)) return null;
  const text = snapshot.content.trim();
  // Log redaction removes every URL and long identifier, even public documentation
  // and commit links. Restrict only credential-like material and connector internals.
  if (text.includes(requestId) ||
      /(?:\b(?:secret|token|password|passwd|webhook[_a-z]*|access_token|api[_-]?key|signature|auth)\s*[=:]\s*["']?[^\s"']+|\b(?:sk-|ak-|bot_)[A-Za-z0-9_-]{12,}\b|\bBearer\s+\S+|https?:\/\/[^/\s]+@)/i.test(text) ||
      /(?:\breq_[a-f0-9-]{32,}|\.orca-wecom-connector|wecom_(?:read_request|ask|report_progress|send_file|complete|fail)\b|\b[A-Za-z]:[\\/]|(?:^|\s)\/(?:Users|home|private|tmp)\/)/i.test(text)) return null;
  const { automation } = await rpc('automation.show', { id: meta.automationId });
  if (automation?.id !== meta.automationId || automation.prompt !== AUTO_PROMPT || !meta.orcaBotId ||
      automation.bot?.botId !== meta.orcaBotId || automation.bot?.runsIn !== 'new' ||
      automation.bot.resultsTo !== 'none' || automation.on?.length !== 1 ||
      hookIdFromAutomation(automation) !== meta.hookId) return null;
  return text;
}

export function waitingKey(run) {
  const w = run?.waiting;
  if (!ACTIVE.has(run?.status) || !['permission', 'question'].includes(w?.on)) return null;
  return JSON.stringify([run.id, run.chatSessionId, w.on, w.since]);
}

const INTENT_LABELS = {
  allow_once: '允许一次', reject_once: '拒绝一次',
  allow_always: '始终允许', reject_always: '始终拒绝',
};

function promptOptions(raw, approval = false) {
  if (!Array.isArray(raw) || new Set(raw.map((o) => o?.id)).size !== raw.length) return null;
  const options = [];
  for (const o of raw) {
    if (!nonempty(o?.id)) return null;
    const label = nonempty(o.label) ? o.label : approval && INTENT_LABELS[o.intent];
    if (!nonempty(label)) return null;
    options.push({
      id: o.id, label, description: o.description, preview: o.preview,
      ...(approval && { intent: o.intent, sessionOnly: o.sessionOnly === true }),
    });
  }
  return options;
}

function approvalFields(body) {
  const options = promptOptions(body.options, true);
  if (!options?.length) return null;
  const parts = [...new Set([body.title, body.displayName, body.toolName, body.description,
    body.blockedPath, body.decisionReason, body.detail].filter(nonempty))];
  const rule = body.matchedAskRule;
  if (rule) parts.push('匹配规则 · ' + [rule.source, rule.toolName, rule.ruleContent].filter(nonempty).join(' · '));
  const subject = body.subject;
  if (subject?.kind === 'plan' && nonempty(subject.text)) {
    parts.push(...[subject.filePath, subject.text].filter(nonempty));
  } else if (subject?.kind === 'url' && /^https?:\/\//i.test(subject.url)) {
    parts.push(subject.url);
    if (subject.completedAt != null) parts.push('页面操作已完成');
  } else if (subject) {
    // A subject from a newer host cannot be interpreted or approved by this client.
    return null;
  }
  if (!parts.length) return null;
  return { question: parts.join('\n'), options,
    personOnly: body.personOnly === true, declineFeedback: body.declineFeedback === true };
}

function questionFields(body) {
  // Same legacy id and limits as agentSessionPromptQuestions / RespondToQuestionParams.
  const raw = body.questions ?? [{ ...body, id: body.freeTextQuestionId ?? 'q1' }];
  if (!Array.isArray(raw) || raw.length < 1 || raw.length > 4 ||
      new Set(raw.map((q) => q?.id)).size !== raw.length) return null;
  const questions = [];
  for (const q of raw) {
    const options = promptOptions(q?.options ?? []);
    if (!nonempty(q?.id) || !nonempty(q.question) || !options ||
        (!options.length && !q.freeTextQuestionId && !q.skippable)) return null;
    questions.push({
      id: q.id, question: [q.header, q.question].filter(nonempty).join('\n'), options,
      multiSelect: q.multiSelect === true, skippable: q.skippable === true,
      freeTextQuestionId: q.freeTextQuestionId, freeTextInput: q.freeTextInput,
    });
  }
  const { id: questionId, question, options } = questions[0];
  return { questions, questionId, question, options };
}

export function promptFromPage(run, page) {
  if (!waitingKey(run) || run.sessionKind !== 'chat' || page?.sessionId !== run.chatSessionId ||
      !nonempty(page?.epoch) || !Number.isSafeInteger(page.fence) ||
      !Array.isArray(page.actionablePromptIds)) return null;
  const kind = run.waiting.on === 'permission' ? 'approval' : 'question';
  const items = new Map(page.items?.map((it) => [it.itemId, it]));
  const pending = page.actionablePromptIds.map((id) => items.get(id)).filter((it) =>
    it?.body?.kind === kind && it.body.resolution?.state === 'pending' &&
    (it.turnScope?.kind !== 'turn' || it.turnScope.turnItemId === page.latestTurn?.itemId));
  // automation-run-waiting derives "since" from the chosen prompt's observedAt.
  const item = pending.find((it) => it.observedAt === run.waiting.since) ?? pending[0];
  if (!nonempty(item?.itemId) || item.shortened || !Number.isSafeInteger(item.revision) || item.revision < 1) return null;
  const fields = kind === 'approval' ? approvalFields(item.body) : questionFields(item.body);
  if (!fields) return null;
  return {
    turnId: page.latestTurn?.turn?.turnId, runId: run.id, sessionId: page.sessionId,
    epoch: page.epoch, fence: page.fence, itemId: item.itemId, revision: item.revision, kind,
    ...fields, ids: fields.options.map((o) => o.id), labels: fields.options.map((o) => o.label),
  };
}

export async function readPrompt(rpc, meta, run) {
  if (!waitingKey(run) || run.sessionKind !== 'chat' || !nonempty(run.chatSessionId)) return null;
  const page = await readRunPage(rpc, meta, run, true);
  if (!Array.isArray(page?.actionablePromptIds)) return null;
  const items = new Map((page.items ?? []).map((it) => [it.itemId, it]));
  for (const itemId of page.actionablePromptIds) {
    if (!nonempty(itemId) || (items.has(itemId) && !items.get(itemId).shortened)) continue;
    const result = await rpc('agentSession.item', { sessionId: page.sessionId, itemId });
    const full = result?.item;
    if (result?.ok !== false && full?.itemId === itemId &&
        (!items.has(itemId) || full.revision === items.get(itemId).revision)) items.set(itemId, full);
  }
  return promptFromPage(run, { ...page, items: [...items.values()] });
}

function fingerprint(method, sessionId, fields) {
  // Canonical JSON required by Orca's agent-session mutation envelope.
  const json = JSON.stringify({ method, sessionId, fields }, (_, value) =>
    value && typeof value === 'object' && !Array.isArray(value)
      ? Object.fromEntries(Object.keys(value).sort().map((key) => [key, value[key]])) : value);
  return createHash('sha256').update(json).digest('hex');
}

function mutation(method, sessionId, fence, fields) {
  return {
    sessionId, expectedRuntimeFence: fence,
    clientOperationId: `${Date.now()}-${randomUUID().replaceAll('-', '')}`,
    payloadFingerprint: fingerprint(method, sessionId, fields),
  };
}

function responseFields(shown, choice) {
  if (shown.kind === 'approval') {
    const option = shown.options.find((o) => o.id === choice?.optionId);
    if (!option) return null;
    if (choice.feedback === undefined) return { optionId: option.id };
    if (!shown.declineFeedback || option.intent !== 'reject_once' ||
        !nonempty(choice.feedback) || choice.feedback.length > 16384) return null;
    return { optionId: option.id, feedback: choice.feedback };
  }
  const answers = choice?.answers;
  if (!Array.isArray(answers) || answers.length !== shown.questions.length) return null;
  let answered = false;
  const clean = [];
  for (const [i, q] of shown.questions.entries()) {
    const { questionId, optionIds, other, attachments } = answers[i] ?? {};
    if (questionId !== q.id || !Array.isArray(optionIds) || optionIds.length > 64 ||
        new Set(optionIds).size !== optionIds.length ||
        optionIds.some((id) => !q.options.some((o) => o.id === id))) return null;
    if (other !== undefined && (!q.freeTextQuestionId || typeof other !== 'string' ||
        (!q.freeTextInput?.allowEmpty && !other.trim()) || Buffer.byteLength(other) > 65536)) return null;
    if (attachments !== undefined && (!q.freeTextQuestionId || q.freeTextInput?.typedValue ||
        !Array.isArray(attachments) || !attachments.length || attachments.length > 10 ||
        new Set(attachments).size !== attachments.length || attachments.some((p) => !nonempty(p)))) return null;
    const count = optionIds.length + Number(other !== undefined || !!attachments);
    const pickWithFile = attachments && optionIds.length === 1 && other === undefined;
    if ((!q.multiSelect && count > 1 && !pickWithFile) || (!q.skippable && !count)) return null;
    if (count) answered = true;
    clean.push({ questionId, optionIds: [...optionIds], ...(other !== undefined && { other }),
      ...(attachments && { attachments: [...attachments] }) });
  }
  return answered ? { answers: clean } : null;
}

// Never forward a callback payload to the host. Reconstruct the exact RPC from the
// displayed options, then recheck the current run, revision, scope and acting user.
export async function submitPrompt(rpc, meta, requestId, shown, choice, stillAllowed) {
  if (!shown || !stillAllowed()) return false;
  const response = responseFields(shown, choice);
  if (!response) return false;
  const run = await lookupRun(rpc, meta, requestId, shown.runId);
  const fresh = await readPrompt(rpc, meta, run);
  if (!fresh || JSON.stringify(fresh) !== JSON.stringify(shown) || !stillAllowed()) return false;
  const { kind, itemId, revision, sessionId, fence } = fresh;
  const fields = { itemId, expectedRevision: revision, ...response };
  const envelope = mutation('agentSession.respondTo:' + kind, sessionId, fence, fields);
  const method = kind === 'approval' ? 'agentSession.respondToApproval' : 'agentSession.respondToQuestion';
  return (await rpc(method, { envelope, ...fields }))?.ok === true;
}

export async function submitChoice(rpc, meta, requestId, shown, index, stillAllowed) {
  if (!Number.isInteger(index) || !shown?.ids?.[index]) return false;
  const optionId = shown.ids[index];
  const choice = shown.kind === 'approval' ? { optionId } :
    { answers: [{ questionId: shown.questionId, optionIds: [optionId] }] };
  return submitPrompt(rpc, meta, requestId, shown, choice, stillAllowed);
}
