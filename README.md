![BotRelay · Orca Bots in WeCom](docs/images/banner.webp)

[![CI](https://github.com/Dingchang-Wang/BotRelay/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Dingchang-Wang/BotRelay/actions/workflows/ci.yml) [![Release](https://img.shields.io/github/v/release/Dingchang-Wang/BotRelay)](https://github.com/Dingchang-Wang/BotRelay/releases/latest)

**BotRelay is a third-party WeCom plugin for Orca.** Chat with your Bots in private or group conversations, share files, follow task progress and answer follow-up questions.

[简体中文](README.zh-CN.md) · [User guide](docs/guide.md) · [Release notes](https://github.com/Dingchang-Wang/BotRelay/releases/latest) · [Security](SECURITY.md) · [Privacy](PRIVACY.md) · [Issues](https://github.com/Dingchang-Wang/BotRelay/issues) · [Apache-2.0](LICENSE)

## Quick start

You'll need Orca Desktop **1.4.290+**, a configured Orca Bot, Node.js and access to WeCom API-mode smart bots. Keep the computer online while using the plugin. No Webhook setup is required.

**Install from the Orca Community directory.** Open the [BotRelay plugin page](https://orca.dev/plugins/dingchang-wang/botrelay) and choose **Open in Orca**, or search for BotRelay in **Settings → Plugins**. The community directory verifies the files of each listed release.

If the Community source is missing, use **Add marketplace** with the following URL and set Ref to `main`.

```text
https://github.com/stablyai/orca-community-plugins.git
```

To install a specific version manually, use this Git URL.

```text
https://github.com/Dingchang-Wang/BotRelay#v1.4.0
```

1. Open the **BotRelay** panel, select a Bot and choose **Scan QR code**. Existing WeCom bots can use their BotID and Secret.
2. Copy the pairing command and send it to the bot in a private chat.
3. Send a message or a document. For example, ask the Bot to turn meeting notes into a task list.

![BotRelay connections and task overview](docs/images/panel.png)

The panel follows Orca's language setting, with English and Simplified Chinese available. Untranslated locales use English. Reopen the panel after changing Orca's language if your Orca version refreshes plugin locales only when loading the panel.

Answer ordinary follow-up questions directly in WeCom, including multiple selections. Handle native Orca tool approvals, native questions and interruption of running tasks in Orca.

## Privacy and local data

BotRelay passes messages to Orca Bots on your computer and returns results to the original WeCom conversation. The plugin has no developer-operated relay or telemetry. Models and other tools process content according to your Bot's configuration.

Secrets are stored in Orca's encrypted plugin secret storage. MCP callbacks use an authenticated loopback connection. The repository runs automated tests on Windows, Linux and macOS. See [privacy and data flow](PRIVACY.md) and [CI results](https://github.com/Dingchang-Wang/BotRelay/actions/workflows/ci.yml).

### Uninstall

The plugin writes its MCP script and local callback configuration in `~/.orca-wecom-connector/`. The same directory holds `attachments/`, `outbox/` and `pending/` for incoming files, outgoing files and overflow queue data. Keep these files private.

Remove connections and dedicated MCP tools before uninstalling. Once the plugin is stopped and uninstalled, back up any needed files and delete the remaining runtime directory. See [data deletion](PRIVACY.md#data-deletion-and-uninstall) for details.
