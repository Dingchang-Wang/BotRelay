# BotRelay security policy

[简体中文](SECURITY.zh-CN.md)

## Supported versions

Security fixes are prioritized for the latest stable release. Get updates from Orca's community directory or [GitHub Releases](https://github.com/Dingchang-Wang/BotRelay/releases).

## Reporting vulnerabilities

Use [GitHub private vulnerability reporting](https://github.com/Dingchang-Wang/BotRelay/security/advisories/new) to contact the maintainer. Use [GitHub Issues](https://github.com/Dingchang-Wang/BotRelay/issues) for ordinary bugs and feature requests.

Include the plugin and Orca versions, operating system, affected behavior, reproduction steps and redacted logs. Reproduce with test accounts and synthetic data. Keep unpublished vulnerability details, Bot Secrets, pairing codes, callback tokens, real messages and attachments out of public issues.

The maintainer will verify the report, assess the impact and arrange fixes. Coordinated disclosure after a fix is welcome.

## Security design and scope

- Bot operations use the documented Orca CLI and plugin Host API. Bot Secrets are saved in Orca's plugin secret storage.
- Owners complete private-chat pairing. Member and group access is managed in connection settings. Native tool approvals are handled by Orca.
- Local MCP callbacks listen on `127.0.0.1`, authenticate with a random token and route messages by request ID.
- New requests can send their own incoming attachments and files in their dedicated outbox. File paths, types and sizes are checked.
- The default WeCom gateway uses WSS. QR provisioning and media downloads use HTTPS. The user is responsible for the address and transport security of custom gateways.
- Logs and diagnostics are redacted. Review them before sharing to remove internal identifiers, organization names and other sensitive data.

BotRelay runs with Orca's `trusted-worker` execution profile and has the current OS account's file, network and process permissions. Install it on a trusted computer and choose the Bot, its tools and invited members carefully. See [privacy and data flow](PRIVACY.md) for storage and cleanup details.

## Releases and testing

The source and tests are public. Updates to main, PR updates and version-tag pushes trigger GitHub Actions tests on Windows, Linux and macOS. The Orca community catalog pins each release to a source commit and content hash.

[CI results](https://github.com/Dingchang-Wang/BotRelay/actions/workflows/ci.yml) · [Community listing](https://orca.dev/plugins/dingchang-wang/botrelay)
