import path from 'node:path';
import { promises as fs } from 'node:fs';
import { randomUUID } from 'node:crypto';

// Leave room for the host storage envelope (256 KiB per value).
export const VALUE_BUDGET = 220 * 1024;

export function recentEntries(entries, budget = VALUE_BUDGET) {
  const recent = [];
  let bytes = 2;
  for (let i = entries.length - 1; i >= 0; --i) {
    const size = Buffer.byteLength(JSON.stringify(entries[i])) + 1;
    if (size > budget - 2) continue;
    if (bytes + size > budget) break;
    bytes += size;
    recent.push(entries[i]);
  }
  return recent.reverse();
}

// Persist serializable work only. Never serialize promises, timers or a pending host approval.
export function queueSnapshot(items) {
  return items.map(({ stream, ...item }) => ({
    ...item,
    delivery: item.delivery && { ...item.delivery },
    stream: stream && {
      reqId: stream.reqId, streamId: stream.streamId, startedAt: stream.startedAt,
      supported: stream.supported === true, stopTaskId: stream.stopTaskId,
    },
  }));
}

// Ordinary queues remain in storage:own. A long answer can exceed the host limit.
// Publish a closed, private file before swapping the pointer, then remove the old file.
// Calls for a connection must run on the same serialized storage chain.
export class QueueStore {
  constructor(storage, key, dir) {
    this.storage = storage;
    this.key = key;
    this.dir = dir;
    this.current = null;
  }

  async read() {
    const value = await this.storage.get(this.key);
    if (value == null || Array.isArray(value)) return value ?? [];
    if (value.version !== 1 || !/^pending-[a-f0-9-]{36}\.json$/.test(value.file)) {
      throw new Error('无法识别队列记录');
    }
    this.current = path.join(this.dir, value.file);
    const saved = JSON.parse(await fs.readFile(this.current, 'utf8'));
    if (!Array.isArray(saved)) throw new Error('队列记录不完整');
    return saved;
  }

  async write(snapshot) {
    const json = JSON.stringify(snapshot);
    let next = null;
    try {
      if (Buffer.byteLength(json) <= VALUE_BUDGET) {
        await this.storage.set(this.key, JSON.parse(json));
      } else {
        await fs.mkdir(this.dir, { recursive: true, mode: 0o700 });
        const file = 'pending-' + randomUUID() + '.json';
        next = path.join(this.dir, file);
        await fs.writeFile(next, json, { flag: 'wx', mode: 0o600 });
        await this.storage.set(this.key, { version: 1, file });
      }
    } catch (err) {
      if (next) await fs.unlink(next).catch(() => {});
      throw err;
    }
    const prev = this.current;
    this.current = next;
    if (prev) await fs.unlink(prev).catch(() => {});
  }

  async remove() {
    await this.storage.delete(this.key);
    if (this.current) await fs.unlink(this.current).catch(() => {});
    this.current = null;
  }
}
