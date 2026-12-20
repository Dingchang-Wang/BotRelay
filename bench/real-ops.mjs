// 真实环境操作基准：对比 CLI 与直连 runtime RPC 的延迟。
// 只读为主；加 --provision 会临时创建并清理一个自动化与 Bot 工具。
// 用法：node bench/real-ops.mjs [--provision] [iterations]

import * as cliMod from '../lib/orca-cli.mjs';
import { callRuntimeRpc } from '../lib/orca-rpc.mjs';
import { provisionConnection, buildMcpCommand, MCP_TOOL_NAME } from '../lib/provision.mjs';
import { mcpBridgePath } from '../lib/runtime.mjs';

const args = process.argv.slice(2);
const withProvision = args.includes('--provision');
const N = Number(args.find((a) => /^\d+$/.test(a)) || 5);

async function bench(label, fn, n = N) {
  const times = [];
  let last;
  for (let i = 0; i < n; i++) {
    const t = performance.now();
    last = await fn();
    times.push(performance.now() - t);
  }
  times.sort((a, b) => a - b);
  const med = times[Math.floor(n / 2)];
  console.log(`${label.padEnd(34)} median ${med.toFixed(1).padStart(7)} ms   min ${times[0].toFixed(1).padStart(7)} ms`);
  return last;
}

async function main() {
  const cli = cliMod.resolveCliPath();
  console.log('cli:', cli);
  const botsCli = await bench('CLI   bot list', () => cliMod.listBots(cli));
  const botsRpc = await bench('RPC   bots.list', () => callRuntimeRpc('bots.list', {}));
  console.log('bots:', (botsRpc.bots || []).map((b) => b.name).join(', '));
  const bot = botsCli.find((b) => b.name === 'testbot2') || botsCli[0];
  if (!bot) return;

  await bench('CLI   bot tools', () => cliMod.listBotTools(cli, bot.id));
  await bench('RPC   bots.tools.list', () => callRuntimeRpc('bots.tools.list', { botId: bot.id }));
  await bench('CLI   automations list', () => cliMod.listAutomations(cli));
  await bench('RPC   automation.list', () => callRuntimeRpc('automation.list', {}));
  await bench('CLI   webhooks list', () => cliMod.listWebhooks(cli, bot.id));
  const hooks = await bench('RPC   webhooks.list', () => callRuntimeRpc('webhooks.list', { botId: bot.id }));
  if (hooks.hooks?.[0]) {
    await bench('RPC   webhooks.reveal', () => callRuntimeRpc('webhooks.reveal', { hookId: hooks.hooks[0].hookId }));
  }

  if (withProvision) {
    const api = cliMod.createOrcaApi({ cli, rpcCall: callRuntimeRpc, raw: cliMod });
    const tempName = `性能自检-${Date.now().toString(36)}`;
    let autoId = null;
    const mcpPath = mcpBridgePath();
    let createdTool = false;
    const benchmarkApi = {
      ...api,
      async addBotTool(...args) {
        const result = await api.addBotTool(...args);
        createdTool = true;
        return result;
      },
    };
    try {
      const t0 = performance.now();
      const res = await provisionConnection({
        cli,
        rpcCall: callRuntimeRpc,
        mcpPath,
        bot,
        connectionName: tempName,
        cliApi: benchmarkApi,
        onStep: () => {},
      });
      const ms = performance.now() - t0;
      autoId = res.reusedAutomation ? null : res.automationId;
      console.log(`RPC provision (end-to-end)         ${ms.toFixed(1).padStart(7)} ms   steps: ${res.steps.map((s) => `${s.id}:${s.state}`).join(',')}`);
    } catch (err) {
      console.error('provision failed:', err.message);
      if (err.steps) console.error(JSON.stringify(err.steps));
    } finally {
      try {
        if (autoId) await cliMod.removeAutomation(cli, autoId);
      } catch (err) { console.error('cleanup automation failed:', err.message); }
      try {
        if (createdTool) {
          const tools = await api.listBotTools(cli, bot.id);
          const tool = tools.own.find((t) => t.name === MCP_TOOL_NAME);
          if (tool && !tool.remote && [buildMcpCommand(mcpPath), 'node ' + mcpPath].includes(tool.detail)) {
            await cliMod.removeBotTool(cli, bot.id, MCP_TOOL_NAME);
          }
        }
      } catch (err) { console.error('cleanup tool failed:', err.message); }
    }
  }
}

main().catch((err) => { console.error(err); process.exit(1); });
