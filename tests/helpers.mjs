// Fake WebSocket for tests: acknowledges subscribe and all requests with req_id.
export async function pairOwner(bridge, rt, userid = 'u1') {
  const { pairingCode } = (await bridge.snapshot()).connections.find((c) => c.id === rt.meta.id);
  if (!pairingCode) throw new Error('missing pairing code');
  await bridge.onCallback(rt, 'message', {
    msgid: 'pair-' + pairingCode, chattype: 'single', from: { userid, name: 'Alice' },
    msgtype: 'text', text: { content: 'pair ' + pairingCode },
  }, { req_id: 'cb-owner' });
  if (rt.meta.ownerUserId !== userid) throw new Error('pairing failed');
}

export class FakeSocket {
  static instances = [];
  /** Positive values simulate ACK latency in benchmarks. */
  static ackDelayMs = 0;

  constructor(url) {
    this.url = url;
    this.readyState = 0;
    this.sent = [];
    this.closed = false;
    FakeSocket.instances.push(this);
    setTimeout(() => {
      if (this.closed) return;
      this.readyState = 1;
      this.onopen?.({});
    }, 0);
  }

  send(data) {
    const obj = JSON.parse(data);
    this.sent.push(obj);
    const delay = FakeSocket.ackDelayMs;
    const reply = (frame) => {
      const emit = () => { if (!this.closed) this.onmessage?.({ data: JSON.stringify(frame) }); };
      if (delay > 0) setTimeout(emit, delay);
      else queueMicrotask(emit);
    };
    if (obj.cmd === 'aibot_subscribe') {
      reply({ headers: { req_id: obj.headers.req_id }, errcode: 0, errmsg: 'ok' });
    } else if (obj.cmd === 'aibot_upload_media_init') {
      reply({ headers: { req_id: obj.headers.req_id }, errcode: 0, errmsg: 'ok', body: { upload_id: 'upload-1' } });
    } else if (obj.cmd === 'aibot_upload_media_finish') {
      reply({ headers: { req_id: obj.headers.req_id }, errcode: 0, errmsg: 'ok', body: { type: 'file', media_id: 'media-1', created_at: 'now' } });
    } else if (obj.cmd === 'ping' || obj.cmd === 'pong') {
      reply({ headers: { req_id: obj.headers.req_id }, errcode: 0, errmsg: 'ok' });
    } else if (obj.headers && obj.headers.req_id) {
      reply({ headers: { req_id: obj.headers.req_id }, errcode: 0, errmsg: 'ok' });
    }
    return true;
  }

  close(code = 1000) {
    if (this.closed) return;
    this.closed = true;
    this.readyState = 3;
    this.onclose?.({ code });
  }

  push(frame) {
    this.onmessage?.({ data: JSON.stringify(frame) });
  }
}

export function makeFakeOrca() {
  const storage = new Map();
  const secrets = new Map();
  const settings = new Map();
  const handlers = new Map();
  const posts = [];
  const logs = [];
  const hostCalls = [];
  const commands = new Map();
  const orca = {
    api: { major: 1, minor: 10 },
    log: (line) => logs.push(line),
    storage: {
      get: async (key) => (storage.has(key) ? storage.get(key) : null),
      set: async (key, value) => { storage.set(key, value); return { ok: true }; },
      delete: async (key) => { storage.delete(key); return { ok: true }; },
    },
    secrets: {
      get: async (key) => (secrets.has(key) ? secrets.get(key) : null),
      set: async (key, value) => { secrets.set(key, value); return { ok: true }; },
      delete: async (key) => { secrets.delete(key); return { ok: true }; },
    },
    settings: {
      get: async (key) => (key === undefined ? Object.fromEntries(settings) : settings.get(key)),
      set: async (key, value) => { settings.set(key, value); return { ok: true }; },
    },
    panels: {
      handle: (name, fn) => handlers.set(name, fn),
      post: (name, payload) => posts.push({ name, payload }),
    },
    host: {
      call: async (method, params) => { hostCalls.push({ method, params }); return { ok: true }; },
    },
    commands: { register: (id, fn) => commands.set(id, fn) },
    _storage: storage,
    _secrets: secrets,
    _settings: settings,
    _handlers: handlers,
    _posts: posts,
    _logs: logs,
    _hostCalls: hostCalls,
    _commands: commands,
  };
  return orca;
}

export async function waitFor(fn, { timeoutMs = 3000, intervalMs = 10 } = {}) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await fn();
    if (value) return value;
    if (Date.now() > deadline) throw new Error('waitFor timed out');
    await new Promise((r) => setTimeout(r, intervalMs));
  }
}
