# BotRelay user guide

[Home](../README.md) · [简体中文](guide.zh-CN.md) · [Release notes](https://github.com/Dingchang-Wang/BotRelay/releases/latest) · [Feishu comparison](feishu-parity.md)

## Before you start

- Sign in to Orca Desktop 1.4.290 or later and create an Orca Bot.
- Install Node.js. BotRelay discovers the local Orca CLI. You can also set its path via `ORCA_CLI_PATH`.
- Ensure you can create a WeCom API-mode smart bot, or have an existing bot's BotID and Secret ready. Keep your computer online. No public callback server is needed.

Install BotRelay via the [Orca Community directory](https://orca.dev/plugins/dingchang-wang/botrelay). See the [installation options](../README.md#quick-start).

The panel uses the language supplied by Orca. It supports English and Simplified Chinese, with English for other locales. If the open panel retains the previous language on your Orca version, close and reopen it to load the new locale. Host-level command and settings labels use English, as do technical logs.

## Scan and pair

Open the **BotRelay** panel. Select an Orca Bot, or choose **Add connection** if you have existing connections. If the list is empty, create a Bot in Orca and refresh the panel.

![Choose an Orca Bot](images/welcome.png)

1. Click **Scan QR code**, scan in WeCom and confirm. If you already have a bot, use **Already have a bot? Enter credentials**.
2. Wait for BotRelay to register its MCP tool and authenticate the WeCom connection.
3. Under **Private pairing**, click **Copy command** and send the complete `pair <six digits>` command to the bot in a private chat. Wait for the pairing confirmation.

| Scan to create a bot | Verify the owner in a private chat |
| --- | --- |
| ![Demonstration QR code](images/qr-flow.png) | ![One-time pairing command](images/pairing.png) |

Pairing codes expire after an hour and can be used once. Use the latest code in the panel after an accidental group disclosure or worker restart. Each connection allows up to three code generations per hour. Only share the command with your own bot in private.

## Connection and task overview

**Active** counts currently processed requests, including tasks waiting for replies. **Queued** counts requests awaiting dispatch. **Awaiting reply** identifies ordinary follow-up questions. One request may count as both active and awaiting reply.

| Connection overview | Dark mode |
| --- | --- |
| ![Two active connections](images/panel.png) | ![Pairing in dark mode](images/dark.png) |

Click **Test connection** to check the WeCom connection, Orca Bot and local MCP callback. Send a message in WeCom to exercise the full conversation path.

Open **Connection settings** to manage member and group access. The settings button controls auto-connect and shows the port, gateway, timeouts and file retention.

## Who can ask

The owner and individually invited members can ask questions privately or mention the bot in a group. Members granted access only through a group can ask within that group and answer follow-ups for their own tasks. Select recent members or groups, or enter their user IDs and chat IDs.

![Member and group access](images/permissions.png)

Invite trusted people because the Bot uses tools configured on the local machine. Handle Orca's native approvals and questions in Orca. A Bot can ask ordinary questions through `wecom_ask` in the original conversation, where the requester can select options, send numbered replies or attach a file.

## Upgrading older releases

Upgrade while the queues are idle. Existing installations retain the `wecom-connector` plugin ID, storage directory, connections, owners and member access. Correctly registered legacy MCP tools continue to work. Avoid running two instances with the same WeCom bot.

Legacy automations, triggers and custom prompts remain untouched. New requests use the local CLI directly, so old automation prompts no longer run. After verifying the new connection, you can remove unused dedicated automations and Webhooks in Orca. Removing the connection also clears the old saved Webhook secret.

## Conversations and files

- Requests in each chat run sequentially. Separate chats can run concurrently. Cancel requests while queued. Once dispatched, **Cancel or stop receiving** stops receiving the reply. To interrupt the actual running task, stop it in Orca.
- Follow-up questions support single or multiple selections, text and attachments. In a group, the requester can respond by mentioning the bot or quoting the original message. Other members' messages are queued separately. Each chat retains up to 16 recent turns within a 32,768-character budget.
- Incoming attachments share a 200 MiB local budget per message. Outgoing files have a 20 MiB per-file limit, with images over 10 MiB sent as files. Valid files and text can still be sent if some attachments become unavailable. Long answers use a Markdown attachment and preview where possible, with segmented text as a fallback.
- If the Bot omits its completion callback and the inactivity timeout expires, check the actual task in Orca before retrying.
- After a reconnect or restart, saved requests and pending replies resume. Network failures during delivery can produce duplicate messages. Already dispatched requests are not actively resubmitted after a restart.

[Compare with Orca's native Feishu connector](feishu-parity.md).

## Data flow and privacy

See [Privacy and data flow](../PRIVACY.md) for the diagram, external endpoints, storage and retention details. Report vulnerabilities through the [security policy](../SECURITY.md).

## Troubleshooting

| Symptom | Resolution |
| --- | --- |
| Expired QR code | Regenerate the code and scan the current one. |
| Connected elsewhere | Disconnect any other computer or development instance using the same bot, then reconnect. |
| Authentication failed | Verify BotID and API mode. If the Secret was reset, use **Connection settings → Update bot Secret → Verify and update**. A failed verification keeps the previous credential. |
| No reply | Run **Test connection**, then check the Bot's new chat and tool approvals in Orca. |
| Cannot select multiple options | Follow the message instructions and reply with comma-separated indices. |

## Settings

Open **Settings → Plugins → BotRelay**.

| Setting | Default | Purpose |
| --- | --- | --- |
| `gatewayUrl` | Empty | Default WSS gateway or an explicitly configured custom gateway |
| `callbackPort` | 0 | OS-assigned loopback port. Restart the worker after changing it |
| `requestTimeoutSec` | 540 | Stop waiting after inactivity (60–86,400 seconds) |
| `askTimeoutSec` | 300 | Follow-up reply timeout (30–86,400 seconds) |
| `queueConcurrency` | 3 | Maximum concurrent chats per connection (minimum 1) |
| `pushProgress` | true | Send task progress to WeCom |
| `autoConnect` | true | Connect saved bots on worker startup |
| `groupWelcome` | Empty | Optional daily private-chat welcome |

## Local development

The plugin uses Node.js built-in modules and requires no npm dependencies.

```sh
node --test "tests/*.test.mjs"
orca plugin validate .
orca plugin test .
node bench/perf.mjs 300
node bench/perf.mjs 100 --slow-ack=100
```

Load the source as a development plugin and check its permission prompt.

```sh
orca plugin dev load .
orca plugin open local.wecom-connector --panel connectors
```

`main.mjs` handles plugin lifecycle and routing. `lib/` contains the WeCom protocol, queue and Orca adapter. `scripts/mcp-bridge.mjs` implements the local MCP tools. `panel/index.html` contains the sidebar interface and translations.

## License

[Apache License 2.0](../LICENSE). The MIT-licensed [qrcode-generator](https://github.com/kazuhikoarase/qrcode-generator) is included in `lib/qrcode.mjs` with its original copyright notice. Screenshots use demonstration data.
