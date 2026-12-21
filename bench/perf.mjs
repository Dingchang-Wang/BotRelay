// In-process benchmark using mocked Bridge dependencies to measure hot-path latency and throughput.
// Usage: node bench/perf.mjs [iterations]

import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { performance } from 'node:perf_hooks';
import { Bridge } from '../main.mjs';
import { makeFakeOrca, FakeSocket, waitFor, pairOwner } from '../tests/helpers.mjs';
import { qrToSvg } from '../lib/qrcode.mjs';

const N = Number(process.argv[2] || 400);
const slowAckArg = process.argv.find((a) => a.startsWith('--slow-ack'));
const SLOW_ACK_MS = slowAckArg ? Number(slowAckArg.split('=')[1] ?? 50) : 0;

function stats(list) {
  const s = [...list].sort((a, b) => a - b);
  const p = (q) => s[Math.min(s.length - 1, Math.floor(q * s.length))];
  const mean = s.reduce((a, b) => a + b, 0) / s.length;
  return { mean: +mean.toFixed(3), p50: +p(0.5).toFixed(3), p95: +p(0.95).toFixed(3), p99: +p(0.99).toFixed(3), max: +s[s.length - 1].toFixed(3) };
}

async function main() {
  const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'wecom-bench-'));
  const prevHome = process.env.ORCA_WECOM_CONNECTOR_HOME;
  process.env.ORCA_WECOM_CONNECTOR_HOME = tmp;
  FakeSocket.ackDelayMs = SLOW_ACK_MS;

  const orca = makeFakeOrca();
  let dispatchResolve = null;
  let dispatchCount = 0;
  const cliApi = {
    listBots: async () => [{ id: 'b1', name: 'Coder', agent: 'claude' }],
    listBotTools: async () => ({ own: [], inherited: [] }),
    addBotTool: async () => ({}),
    sendHandoff: async () => {
      dispatchCount++;
      dispatchResolve?.();
    },
  };
  const bridge = new Bridge({
    orca,
    SocketImpl: FakeSocket,
    cliPath: 'orca',
    cliApi,
    qr: { requestQrCode: async () => ({ ok: true, scode: 'sc', authUrl: 'https://x' }), pollQrCode: async () => ({ kind: 'init' }) },
  });

  try {
    await bridge.start();
    const tStart = performance.now();
    const manual = await bridge.handle('wecom.bind.manual', { orcaBotId: 'b1', botId: 'wb-bench', secret: 'secret-bench' });
    const bindMs = performance.now() - tStart;
    if (!manual.ok) throw new Error(manual.error);
    const rt = bridge.conns.get(manual.id);
    await waitFor(() => rt.conn?.online);
    await pairOwner(bridge, rt);

    const ackLat = [];
    const dispatchLat = [];
    const completeLat = [];
    const progressLat = [];
    const stateLat = [];
    const sock = FakeSocket.instances.at(-1);
    sock.sent.length = 0;

    for (let i = 0; i < N; i++) {
      let dispatched = false;
      const dispatchedP = new Promise((resolve) => { dispatchResolve = () => { dispatched = true; resolve(); }; });
      const before = dispatchCount;
      const t0 = performance.now();
      await bridge.onCallback(rt, 'message', {
        msgid: `m-${i}`, chattype: 'single', from: { userid: 'u1', name: 'Alice' }, msgtype: 'text', text: { content: `hello ${i}` },
      }, { req_id: `cb-${i}` });
      const t1 = performance.now();
      ackLat.push(t1 - t0);
      await dispatchedP;
      dispatchLat.push(performance.now() - t0);
      void dispatched;

      const item = rt.queue.items[0];
      if (i < 50) {
        const p0 = performance.now();
        await bridge.onProgress({ request_id: item.request_id, text: 'working', stage: 's' });
        progressLat.push(performance.now() - p0);
      }
      const c0 = performance.now();
      await bridge.onComplete({ request_id: item.request_id, answer: `answer ${i}` });
      completeLat.push(performance.now() - c0);
      if (dispatchCount === before) throw new Error('dispatch missing');
    }

    for (let i = 0; i < 200; i++) {
      const t0 = performance.now();
      await bridge.handle('wecom.state');
      stateLat.push(performance.now() - t0);
    }

    const svgLat = [];
    for (let i = 0; i < 50; i++) {
      const t0 = performance.now();
      qrToSvg(`https://work.weixin.qq.com/ai/qc/auth?scode=bench-${i}`);
      svgLat.push(performance.now() - t0);
    }

    const mem = process.memoryUsage();
    console.log(JSON.stringify({
      iterations: N,
      slowAckMs: SLOW_ACK_MS,
      bindManualMs: +bindMs.toFixed(2),
      inboundAckMs: stats(ackLat),
      dispatchLatencyMs: stats(dispatchLat),
      progressMs: stats(progressLat),
      completeMs: stats(completeLat),
      stateSnapshotMs: stats(stateLat),
      qrSvgMs: stats(svgLat),
      heapUsedMB: +(mem.heapUsed / 1048576).toFixed(1),
      rssMB: +(mem.rss / 1048576).toFixed(1),
    }, null, 2));
  } finally {
    await bridge.stop();
    if (prevHome === undefined) delete process.env.ORCA_WECOM_CONNECTOR_HOME;
    else process.env.ORCA_WECOM_CONNECTOR_HOME = prevHome;
    await fs.rm(tmp, { recursive: true, force: true });
  }
}

main().catch((e) => { console.error(e); process.exit(1); });
