import test from 'node:test';
import assert from 'node:assert/strict';
import { Pairing, PAIRING_TTL_MS } from '../lib/pairing.mjs';
import { lookupRun, matchRun, cancelRun, promptFromPage, readPrompt, submitChoice, submitPrompt } from '../lib/orca-runs.mjs';

test('pairing is single-use, expires and limits guesses across code rotations', () => {
  let now = 0;
  const p = new Pairing(() => now);
  assert.ok(p.issue());
  for (let i = 0; i < 5; i++) assert.equal(p.verify('u', '000000'), false);
  assert.equal(p.verify('u', p.snapshot().pairingCode), false);
  assert.ok(p.issue());
  const code = p.snapshot().pairingCode;
  assert.equal(p.verify('u', code), false);
  assert.equal(p.verify('owner', code), true);
  assert.equal(p.verify('owner', code), false);
  assert.ok(p.issue());
  assert.equal(p.issue(), false);
  const expired = p.snapshot().pairingCode;
  now = PAIRING_TTL_MS;
  assert.equal(p.verify('owner', expired), false);
  assert.equal(p.snapshot().pairingCode, '');
  assert.ok(p.issue());
  for (let i = 0; i < 10; i++) assert.equal(p.verify('bad-' + i, '000000'), false);
  assert.equal(p.snapshot().pairingCode, '');
  assert.ok(p.issue());
  assert.ok(p.verify('u', p.snapshot().pairingCode));
});

const meta = { automationId: 'auto1', hookId: 'wh_1', orcaBotId: 'b1' };
const run = {
  id: 'run-1', createdAt: 1000, automationId: 'auto1', trigger: 'event', status: 'dispatched',
  sessionKind: 'chat', chatSessionId: 's1', waiting: { on: 'permission', since: 1000 },
  event: { source: 'webhook', event: 'call', subject: 'r1', webhook: { hookId: 'wh_1', callId: 'c1' } },
};
const page = {
  sessionId: 's1', epoch: 'epoch', fence: 10, actionablePromptIds: ['i1'],
  latestTurn: { itemId: 't1', turn: { turnId: 'turn-1', state: 'running', userItemId: 'orca:1000-b86a79a2a1d52ff06995c4baf254c6d8' } },
  items: [{ itemId: 'i1', revision: 4, body: {
    kind: 'approval', title: 'Run command', detail: 'git status', resolution: { state: 'pending' },
    options: [{ id: 'yes', label: 'Allow', intent: 'allow_once' }, { id: 'always', label: 'Always', intent: 'allow_always' },
      { id: 'no', label: 'Reject', intent: 'reject_once' }],
  } }],
};
function rpcFor(calls, history = page, active = run, mode = 'new') {
  return async (method, params) => {
    calls.push({ method, params });
    if (method === 'automation.runs') return params.runId ? { run: active } : { runs: [active] };
    if (method === 'automation.show') return { automation: {
      id: 'auto1', bot: { botId: 'b1', runsIn: mode }, on: [{ source: 'webhook', id: 'wh-wh_1' }],
    } };
    if (method === 'agentSession.history') return { ok: true, page: history };
    if (method === 'agentSession.cancel') return { ok: true, value: { turnId: params.turnId, cancelled: true } };
    return { ok: true };
  };
}

test('cancel requires a unique exact active webhook run and ignores request IDs in chat text', async () => {
  const calls = [];
  const forged = { ...run, event: { ...run.event, subject: 'r10', text: 'r1' } };
  assert.equal(matchRun([forged], meta, 'r1'), null);
  assert.equal(matchRun([run, run], meta, 'r1'), null);
  assert.equal(matchRun([run], { ...meta, hookId: 'another' }, 'r1'), null);
  assert.equal(await cancelRun(rpcFor(calls, page, forged), meta, 'r1'), false);
  assert.equal(await cancelRun(rpcFor(calls, page, { ...run, status: 'completed' }), meta, 'r1'), false);
  assert.equal(await cancelRun(rpcFor(calls), meta, 'r1'), true);
  const other = structuredClone(page);
  other.latestTurn.turn.userItemId = 'orca:unrelated-turn';
  assert.equal(await cancelRun(rpcFor(calls, other), meta, 'r1'), false);
  assert.equal(await readPrompt(rpcFor(calls, other), meta, run), null);
  assert.equal(await cancelRun(rpcFor(calls, page, run, 'existing'), meta, 'r1'), false);
  assert.equal(await cancelRun(rpcFor(calls, { ...page, latestTurn: null }), meta, 'r1'), false);
  assert.equal(await cancelRun(rpcFor(calls, { ...page, fence: undefined }), meta, 'r1'), false);
  const stops = calls.filter((c) => c.method.includes('cancel'));
  assert.equal(stops.length, 1);
  assert.equal(stops[0].method, 'agentSession.cancel');
  const { turnId, envelope } = stops[0].params;
  assert.equal(turnId, 'turn-1');
  assert.equal(envelope.sessionId, 's1');
  assert.equal(envelope.expectedRuntimeFence, page.fence);
  assert.match(envelope.payloadFingerprint, /^[0-9a-f]{64}$/);
});

test('Orca approval verifies fresh revision, session, scope and all provider options', async () => {
  const calls = [];
  const shown = await readPrompt(rpcFor(calls), meta, run);
  assert.deepEqual(shown.ids, ['yes', 'always', 'no']);
  const changed = structuredClone(page);
  changed.items[0].revision++;
  for (const p of [changed, { ...page, sessionId: 'another' }, { ...page, epoch: 'new' },
    { ...page, fence: 11 }, { ...page, actionablePromptIds: [] }]) {
    assert.equal(await submitChoice(rpcFor(calls, p), meta, 'r1', shown, 1, () => true), false);
  }
  assert.equal(await submitChoice(rpcFor(calls), meta, 'r1', shown, 1, () => false), false);
  assert.equal(await submitChoice(rpcFor(calls, page, run, 'existing'), meta, 'r1', shown, 1, () => true), false);
  assert.ok(await submitChoice(rpcFor(calls), meta, 'r1', shown, 1, () => true));
  const replies = calls.filter((c) => c.method === 'agentSession.respondToApproval');
  assert.equal(replies.length, 1);
  const { expectedRevision, optionId, envelope } = replies[0].params;
  assert.equal(expectedRevision, 4);
  assert.equal(optionId, 'always');
  assert.equal(envelope.expectedRuntimeFence, 10);
  assert.match(envelope.clientOperationId, /^\d{13}-[0-9a-f]{32}$/);
  assert.match(envelope.payloadFingerprint, /^[0-9a-f]{64}$/);
  for (const change of [{ subject: { kind: 'plan' } }, { subject: { kind: 'unknown' } },
    { options: [{ id: 'same', label: 'one' }, { id: 'same', label: 'two' }] },
    { resolution: { state: 'resolved' } }]) {
    const testPage = structuredClone(page);
    Object.assign(testPage.items[0].body, change);
    assert.equal(promptFromPage(run, testPage), null);
  }
});

test('Orca question submits the original question and option IDs, never a button ordinal', async () => {
  const calls = [];
  const active = { ...run, waiting: { on: 'question', since: 1000 } };
  const history = structuredClone(page);
  const q = { id: 'q-7', question: '选哪一个？', options: [{ label: 'A', id: 'first' }, { label: 'B', id: 'second' }] };
  history.items[0].body = { kind: 'question', questions: [q], resolution: { state: 'pending' } };
  const rpc = rpcFor(calls, history, active);
  const shown = await readPrompt(rpc, meta, active);
  assert.ok(await submitChoice(rpc, meta, 'r1', shown, 1, () => true));
  assert.equal(calls.at(-1).method, 'agentSession.respondToQuestion');
  assert.deepEqual(calls.at(-1).params.answers, [{ questionId: 'q-7', optionIds: ['second'] }]);
  q.multiSelect = true;
  const multi = await readPrompt(rpc, meta, active);
  const answers = [{ questionId: q.id, optionIds: ['second', 'first'] }];
  assert.ok(await submitPrompt(rpc, meta, 'r1', multi, { answers }, () => true));
  assert.deepEqual(calls.at(-1).params.answers, answers);
  for (const optionIds of [[], ['unknown'], ['first', 'first']]) {
    assert.equal(await submitPrompt(rpc, meta, 'r1', multi,
      { answers: [{ questionId: q.id, optionIds }] }, () => true), false);
  }
});

test('stop may wait for the matching run to appear, but sends at most one named interrupt', async () => {
  const calls = [];
  const current = rpcFor(calls);
  let retries = 0;
  const rpc = async (method, p) => {
    if (method === 'automation.runs' && !retries) return { runs: [] };
    return current(method, p);
  };
  assert.ok(await cancelRun(rpc, meta, 'r1', { retry: async () => { retries++; } }));
  assert.equal(retries, 1);
  assert.equal(calls.filter((c) => c.method === 'agentSession.cancel').length, 1);
  const unconfirmed = async (method, p) => method === 'agentSession.cancel'
    ? { ok: true, value: { turnId: p.turnId, cancelled: false } } : rpc(method, p);
  assert.equal(await cancelRun(unconfirmed, meta, 'r1'), false);
  const provider = structuredClone(page);
  provider.latestTurn.turn.userItemId = 'provider-key';
  provider.submissions = [{ clientMessageId: '1000-b86a79a2a1d52ff06995c4baf254c6d8', providerItemId: 'provider-key' }];
  assert.ok(await cancelRun(rpcFor([], provider), meta, 'r1'));
});

test('prompt hydration traverses run and history pages and rechecks identity at the page boundary', async () => {
  const calls = [];
  const tail = structuredClone(page);
  tail.latestTurn.turn.userItemId = 'provider-key';
  tail.latestTurn.turn.state = 'completed';
  tail.items = [];
  tail.hasOlder = true;
  tail.window = { oldest: { epoch: 'epoch', sequence: 90 } };
  const older = structuredClone(tail);
  older.hasOlder = false;
  older.submissions = [{ clientMessageId: '1000-b86a79a2a1d52ff06995c4baf254c6d8', providerItemId: 'provider-key' }];
  const rpc = async (method, p) => {
    if (method === 'automation.runs' && !p.runId && !p.cursor) {
      return { runs: [{ ...run, event: { ...run.event, subject: 'another' } }], nextCursor: 'page2' };
    }
    if (method === 'agentSession.history' && p.direction === 'before') {
      assert.deepEqual(p.cursor, tail.window.oldest);
      return { ok: true, page: older };
    }
    if (method === 'agentSession.item') {
      assert.deepEqual(p, { sessionId: page.sessionId, itemId: 'i1' });
      return { item: page.items[0] };
    }
    return rpcFor(calls, tail)(method, p);
  };
  const found = await lookupRun(rpc, meta, 'r1', undefined, 100);
  assert.equal(found.id, run.id);
  assert.ok((await readPrompt(rpc, meta, found))?.ids.includes('always'));
  assert.equal(await cancelRun(rpc, meta, 'r1'), false);
  older.fence++;
  assert.equal(await readPrompt(rpc, meta, run), null);
});

test('the observed timestamp selects the right full prompt from simultaneous pending items', async () => {
  const history = structuredClone(page);
  const first = history.items[0];
  first.observedAt = 999;
  const next = { ...structuredClone(first), itemId: 'i2', observedAt: 1000, shortened: true };
  history.items.push(next);
  history.actionablePromptIds.push('i2');
  assert.equal(promptFromPage(run, history), null);
  const rpc = async (method, p) => method === 'agentSession.item' ?
    { item: { ...next, shortened: false } } : rpcFor([], history)(method, p);
  assert.equal((await readPrompt(rpc, meta, run)).itemId, 'i2');
});
