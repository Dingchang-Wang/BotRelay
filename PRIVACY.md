# Privacy and data flow

[简体中文](PRIVACY.zh-CN.md)

BotRelay processes messages and files on the computer running Orca, connecting WeCom directly to the selected Bot. The plugin contains no developer-operated cloud relay, usage tracking, advertising or telemetry.

## Data flow

```mermaid
flowchart LR
    W["WeCom"] <-->|"WebSocket, messages and files"| B["BotRelay · local"]
    W -->|"QR API, media downloads over HTTPS"| B
    B -->|"Public CLI · request ID"| O["Orca Bot"]
    O <-->|"Local MCP · requests, progress, replies"| B
    B <-->|"Read/write"| S["Local storage"]
    O <-->|"According to Bot configuration"| M["Models and other tools"]
```

1. During QR setup, the plugin retrieves pairing information and authentication results from `work.weixin.qq.com` and generates the QR image locally. Existing bot credentials can also be entered manually.
2. The default gateway `wss://openws.work.weixin.qq.com` authenticates the bot and handles messages. Incoming attachments are downloaded from HTTPS URLs supplied in WeCom messages and decrypted locally when needed. A custom gateway can be configured.
3. BotRelay dispatches requests through the local Orca CLI. The CLI message carries a random request ID and fixed tool instructions. The Bot reads the original message, quoted content, recent conversation history and attachment information via local MCP.
4. Models, network-enabled tools and other services used by the Bot may receive task content according to their configuration. WeCom and these services apply their own retention and privacy policies.
5. BotRelay returns progress, answers and files to the original WeCom conversation. Members granted group access share the group's conversational context, so keep shared conversations appropriate for the group.

## Local data

| Data | Storage and purpose | Retention and cleanup |
| --- | --- | --- |
| Bot Secret | Orca plugin secret storage (`secrets:own`) for WeCom authentication | Replaced when credentials change and removed with the connection |
| Connections, owners, member/group access, recently seen IDs | Orca plugin storage (`storage:own`) for routing and access control | Retained with the connection, editable or removable in the panel |
| Conversation history | Plugin storage, separated by connection and chat | Up to 16 recent turns per chat within a roughly 32,768-character budget, cleared when removing the connection |
| Queue, pending results and deduplication records | Plugin storage and overflow files in `pending/` | Updated as requests run and recover. Deduplication records expire after seven days. Cleared on connection removal |
| Incoming images and files | `attachments/`, for the Bot to read | Seven days by default, with a 200 MiB directory budget |
| Outgoing files | `outbox/`, for sending files in WeCom | Three days by default, with a 200 MiB directory budget |
| MCP script and callback configuration | `mcp-bridge.mjs` and `runtime.json`, for the local worker | Updated on startup. Callback configuration removed on normal shutdown. Remaining directory can be deleted after uninstall |
| Logs and diagnostics | In-memory log buffer and Orca local logs | Plugin buffer retains up to 200 entries. Orca manages host logs |

The runtime directory defaults to `~/.orca-wecom-connector/`. File cleanup occurs while the plugin runs. Files referenced by active requests are protected, so actual retention and disk usage depend on task activity.

## Permissions and data protection

BotRelay uses Orca's `trusted-worker` execution profile with the current OS account's file, network and process permissions. Bot credentials use Orca's encrypted secret storage. Other local data, including the callback token in `runtime.json`, may be readable on disk and relies on local filesystem permissions. Keep the runtime directory private and out of version control.

MCP callbacks listen only on loopback and authenticate with an access token. Each new request has its own ID and outbox. Ordinary WeCom questions are independent of Orca's native tool authorization.

## Data deletion and uninstall

1. Wait for active tasks to finish, then remove connections in BotRelay to delete their local credentials, history, queue and attachment records.
2. Remove the dedicated `botrelay` or legacy `wecom-connector` MCP tool from the Orca Bot. Disable and uninstall BotRelay.
3. Check for any needed backups and unsent files, then remove the remaining directory at `~/.orca-wecom-connector/`.

Messages already sent to WeCom and conversations or files retained by Orca, model providers and other tools must be managed through those services.

To report privacy or security concerns, follow the [security policy](SECURITY.md).
