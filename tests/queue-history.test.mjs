import test from 'node:test';
import assert from 'node:assert/strict';
import { Queue, Deduper } from '../lib/queue.mjs';
import { appendRound, buildHistory, normalizeRounds, MAX_ROUNDS } from '../lib/history.mjs';

test('queue: fifo, concurrency, states, persistence', () => {
  const saved = [];
  const q = new Queue({ connectionId: 'c1', concurrency: 1, persist: (items) => saved.push(JSON.parse(JSON.stringify(items))) });
  const a = q.enqueue({ text: 'a', chatKey: 'single:u', chatType: 'single', senderId: 'u' });
  const b = q.enqueue({ text: 'b', chatKey: 'single:u', chatType: 'single', senderId: 'u' });
  assert.equal(a.position, 0);
  assert.equal(b.position, 1);
  assert.equal(q.pendingCount, 2);
  let d = q.takeDispatchable();
  assert.equal(d.length, 1);
  assert.equal(d[0].request_id, a.item.request_id);
  q.markDispatching(d[0].request_id);
  q.markDispatched(d[0].request_id);
  assert.equal(q.inflightCount, 1);
  d = q.takeDispatchable();
  assert.equal(d.length, 0); // concurrency 1
  assert.equal(q.expired(1000).length, 0);
  q.remove(a.item.request_id);
  d = q.takeDispatchable();
  assert.equal(d[0].request_id, b.item.request_id);
  assert.ok(saved.length >= 3);
  assert.equal(q.snapshot().queued, 1);
});

test('queue: restore resets to pending', () => {
  const q = new Queue({ connectionId: 'c1' });
  q.restore([{ request_id: 'r1', state: 'dispatched' }, { request_id: 'r2', state: 'dispatching' }, { bogus: 1 }]);
  assert.equal(q.items.length, 2);
  assert.ok(q.items.every((it) => it.state === 'pending'));
});

test('queue: deduper', () => {
  let t = 0;
  const d = new Deduper(100, () => t);
  assert.equal(d.seenOnce('m1'), true);
  assert.equal(d.seenOnce('m1'), false);
  assert.equal(d.seenOnce(''), true);
  t = 200;
  assert.equal(d.seenOnce('m1'), true);
});

test('history: rounds, clipping and budget', () => {
  let rounds = [];
  for (let i = 0; i < MAX_ROUNDS + 3; i++) {
    rounds = appendRound(rounds, { user: `u${i}`, assistant: `a${i}`, at: `t${i}` });
  }
  assert.equal(rounds.length, MAX_ROUNDS);
  const hist = buildHistory(rounds);
  assert.equal(hist[0].role, 'user');
  assert.equal(hist[hist.length - 1].role, 'assistant');
  assert.equal(hist.length, MAX_ROUNDS * 2);
  const clipped = normalizeRounds([{ user: 'x'.repeat(2000), assistant: 'y' }, { bad: true }]);
  assert.equal(clipped.length, 1);
  assert.equal(clipped[0].user.length, 2000);
  const long = appendRound([], { user: '为什么', assistant: '🍊'.repeat(40000) + '结论' });
  const rebuilt = buildHistory(long);
  assert.equal(rebuilt[0].text, '为什么');
  assert.ok(rebuilt[1].text.endsWith('结论'));
  assert.equal(rebuilt[1].text.isWellFormed(), true);
  assert.deepEqual(buildHistory(undefined), []);
});

test('queue: per-chat serialization with cross-chat concurrency', () => {
  const q = new Queue({ connectionId: 'c1', concurrency: 2 });
  const a = q.enqueue({ text: 'a', chatKey: 'single:a', chatType: 'single' });
  const b = q.enqueue({ text: 'b', chatKey: 'single:a', chatType: 'single' });
  const c = q.enqueue({ text: 'c', chatKey: 'single:c', chatType: 'single' });
  let items = q.takeDispatchable(undefined, q.activeChatKeys());
  assert.equal(items.length, 2);
  assert.deepEqual(items.map((x) => x.request_id).sort(), [a.item.request_id, c.item.request_id].sort());
  q.markDispatching(a.item.request_id);
  q.markDispatched(a.item.request_id);
  q.markDispatching(c.item.request_id);
  q.markDispatched(c.item.request_id);
  // b shares a chat with a and cannot start while a runs, even with free capacity.
  assert.equal(q.takeDispatchable(undefined, q.activeChatKeys()).length, 0);
  q.remove(a.item.request_id);
  items = q.takeDispatchable(undefined, q.activeChatKeys());
  assert.equal(items.length, 1);
  assert.equal(items[0].request_id, b.item.request_id);
});

test('receipts count only the chat backlog and respect pending and in-flight slots', () => {
  const q = new Queue({ concurrency: 2 });
  const add = (chatKey) => q.enqueue({ chatKey });
  const a = add('a');
  assert.equal(add('a').position, 1);
  const b = add('b');
  assert.equal(b.position, 0);
  assert.equal(b.waitForSlot, false);
  assert.equal(add('c').waitForSlot, true);
  q.markDispatching(a.item.request_id);
  assert.deepEqual(q.takeDispatchable(undefined, q.activeChatKeys()), [b.item]);
  q.markDispatched(b.item.request_id);
  assert.equal(add('a').position, 2);
  assert.equal(add('d').waitForSlot, true);
  q.restore([a.item, b.item], { resume: true });
  assert.equal(add('c').waitForSlot, true);
  q.remove(a.item.request_id);
  q.remove(b.item.request_id);
  assert.equal(add('a').waitForSlot, false);
  assert.equal(add('c').position, 1);
  q.restore([]);
  assert.equal(add('a').position, 0);
});
