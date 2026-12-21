# BotRelay and Orca’s native Feishu connector

[User guide](guide.md) · [简体中文](feishu-parity.zh-CN.md)

BotRelay uses WeCom API-mode smart bots. Availability depends on enterprise settings and the selected Orca Bot.

| Operation | BotRelay behavior |
| --- | --- |
| Connection and pairing | Choose a Bot, scan a QR code or enter credentials, then verify the owner privately |
| Private and group chats | Manage member/group access per connection. Mention the bot in groups |
| Ongoing conversation | Separate handoff for each request, sequential processing per chat, recent history and quotes via local MCP |
| Progress and results | Bot tools return progress, answers and files. Long answers can be delivered as Markdown files |
| Follow-up questions | Cards, numbered replies, text and attachments with multiple selections |
| Native approvals and questions | Confirm in Orca |
| Task cancellation | Cancel queued requests. Stop receiving dispatched replies. Interrupt the actual task in Orca |
| Reconnection | Persist queues and wait for callbacks from previously dispatched tasks |

## Real-device verification

1. Scan and pair privately. Verify access restrictions and group mentions.
2. Send messages with files from two chats and confirm replies arrive in the correct conversations.
3. Ask via `wecom_ask` with several options. Verify multiple selections and independently queued messages from other members.
4. Trigger a native tool approval and confirm or decline in Orca. Verify that a normal WeCom reply does not grant authorization.
5. Use the task action button on queued and running requests. Check the feedback against the real task state in Orca.
6. Disconnect and reconnect. Verify that already dispatched requests are not sent again.
