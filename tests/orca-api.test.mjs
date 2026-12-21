import test from 'node:test';
import assert from 'node:assert/strict';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { newRequestId } from '../lib/util.mjs';
import { buildMcpCommand, provisionConnection, handoffBody, matchesMcpTool } from '../lib/provision.mjs';
import { sendHandoff, cliCandidates } from '../lib/orca-cli.mjs';

test('CLI hands off only a generated ID and a fixed tool protocol, via stdin to an isolated local chat', async (t) => {
  const cwd = await fs.mkdtemp(path.join(os.tmpdir(), 'botrelay-cli-'));
  t.after(() => fs.rm(cwd, { recursive: true, force: true }));
  // Exercise real child process pipes on all platforms. Node executes a local fixture instead of Orca.
  await fs.writeFile(path.join(cwd, 'orchestration'), [
    "const input = require('node:fs').readFileSync(0, 'utf8');",
    "const args = process.argv.slice(2);",
    "const out = { input, args };",
    "require('node:fs').writeFileSync('capture.json', JSON.stringify(out));",
    "if(process.env.MODE === 'timeout') setTimeout(()=>{},10000);",
    "else if(process.env.MODE === 'invalid') console.log('no receipt');",
    "else if(process.env.MODE === 'denied') console.log(JSON.stringify({ok:false,error:{message:'paused'}}));",
    "else console.log(JSON.stringify({ok:true,result:{message:{id:'msg_1'}}}));",
  ].join('\n'));
  const request = newRequestId();
  const send = (mode, timeoutMs = 5000) => sendHandoff(process.execPath, 'bot-1', request, {
    cwd, timeoutMs, env: { ...process.env, MODE: mode, ORCA_ENVIRONMENT: 'remote' },
  });
  assert.equal(await send('success'), 'msg_1');
  const { input, args } = JSON.parse(await fs.readFile(path.join(cwd, 'capture.json'), 'utf8'));
  assert.deepEqual(args, ['send','--to','bot:bot-1','--chat','new','--type','handoff',
    '--from','plugin:botrelay','--subject','BotRelay · ' + request.slice(4, 12),
    '--body-file','-','--json','--full','--environment','local']);
  assert.equal(input, handoffBody(request));
  assert.equal(input.split(request).length, 2);
  for (const name of ['read_request','ask','report_progress','send_file','complete','fail']) {
    assert.ok(input.includes('wecom_' + name));
  }
  await assert.rejects(send('denied'), /paused/);
  await assert.rejects(send('invalid'), { uncertain: true });
  await assert.rejects(send('timeout', 100), { uncertain: true });
  await assert.rejects(sendHandoff(process.execPath, 'bot-1', 'user supplied content'), /请求编号/);
  await assert.rejects(sendHandoff(process.execPath, 'bot\nother', request), /Bot ID/);
});

test('CLI discovery covers installed desktops and explicit paths', () => {
  assert.equal(cliCandidates({ ORCA_CLI_PATH: 'test' })[0], 'test');
  assert.ok(cliCandidates({}, 'darwin').includes('/Applications/Orca.app/Contents/Resources/bin/orca'));
});

test('provision through public tools only, reuse the exact legacy registration and reject collisions', async () => {
  const mcpPath = 'C:\\Users\\Demo Person\\.orca-wecom-connector\\mcp-bridge.mjs';
  const calls = [];
  let own = [];
  const cliApi = {
    listBotTools: async () => ({ own }),
    addBotTool: async (...args) => calls.push(args),
  };
  const connect = () => provisionConnection({ cli:'orca', bot:{id:'b1'}, mcpPath, cliApi });
  const result = await connect();
  assert.deepEqual(calls, [['orca', 'b1', 'botrelay', buildMcpCommand(mcpPath)]]);
  assert.equal(result.steps[0].state, 'done');
  assert.equal(result.toolName, 'botrelay');
  for (const name of ['botrelay', 'wecom-connector']) {
    own = [{name, detail:'node ' + mcpPath.replaceAll('\\', '/')}];
    assert.equal((await connect()).toolName, name);
    assert.equal(matchesMcpTool({ ...own[0], remote:true }, mcpPath), false);
    assert.equal(calls.length, 1);
  }
  own = [{name:'botrelay', detail:'node unrelated.js'}];
  await assert.rejects(connect(), /同名工具/);
  assert.equal(calls.length, 1);
});
