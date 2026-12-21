// Read-only public CLI latency, without printing bot names or dispatching any messages.
import { performance } from 'node:perf_hooks';
import { listBots, resolveCliPath } from '../lib/orca-cli.mjs';

const cli = resolveCliPath();
const samples = Math.min(Math.max(Number.parseInt(process.argv[2], 10) || 5, 1), 50);
const times = [];
for (let i = 0; i < samples; i++) {
  const start = performance.now();
  await listBots(cli);
  times.push(Math.round(performance.now() - start));
}
console.log(JSON.stringify({ command: 'orca bot list', milliseconds: times }));
