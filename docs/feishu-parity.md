# 企业微信与 Orca 原生飞书连接器

本文对照 Orca 源码中的飞书 Beta 验收指南和消息处理流程，说明当前插件的实现与待验收项。表中的功能描述对应当前源码，未在真实企业租户完成端到端验收。

## 用户体验对照

| 原生飞书体验 | 企业微信连接器的处理方式 | 差异与边界 |
| --- | --- | --- |
| 扫码、手填凭证 | 企微扫码或 BotID 与 Secret，注册工具、创建自动化后等待长连接认证 | 企微扫码授权与聊天身份分开验证。飞书的应用发布、管理员审批链接和权限范围不适用 |
| 所有者配对 | 私聊发送一次性 `pair` 指令，错误尝试受限。群内误发有效码后作废 | 旧连接保留原所有者，首次开启私聊审批前需重新验证 |
| 谁可以提问 | 成员和群聊分别授权。未授权或 Bot 暂停时，对同一会话中的同一成员限制提示频率 | 仅获群授权者可回答自己任务的普通追问，不能停止任务或审批 |
| 私聊、群聊与话题 | 私聊直接发，群聊 @ 机器人。接收网关提供的引用文本及附件 | 缺少与飞书话题根 ID 等价的稳定字段。按群维护短期上下文，群中多个话题可能共享历史。未投递给机器人的消息不可见 |
| 收到消息显示 👀、更新状态卡 | 使用流式回执、排队位置、合并后的进度和停止按钮 | 公开企微协议没有提供相同的表情回应和任意历史卡片编辑方式。流结束或过期后可改发普通消息 |
| 停止 | 排队任务直接移除。已派发任务核对自动化、Webhook、原始提交和活动轮次后，携带该轮 ID 调用 `agentSession.cancel` | 仅宿主明确确认后显示“已停止”。无法确认时显示“已停止接收”，需在 Orca 核实后台任务。已执行的操作无法回滚 |
| Bot 追问 | `wecom_ask` 支持单选、多选、文字、语音转写与附件。多选参数为 `multi_select: true`，返回 `answer`、`answers` 和从零开始的 `optionIndices` | 短题可使用按钮或勾选卡，长列表显示完整编号。缺少勾选结果时提示回复序号 |
| 原生审批 | 显示原始操作和范围，包括单次、会话、长期规则、拒绝说明、计划、网址与预览。核对权限后在发起人私聊提交 | 群聊仅提醒。超过卡片容量时先发全文或附件。依赖运行时 RPC，宿主未提供完整详情时留在 Orca 处理 |
| 原生问题 | 单选、多选、补充文字、可选跳过与留空。逐题回答后一次性提交，可重答 | 每组最多 4 题，每题最多选 64 项。允许自由文字且未限定输入类型时，每题可附 10 个文件。上限来自 Orca 问答接口 |
| 图片、语音、文件与长答复 | 接收语音转写、图文、文件、视频及引用。流式答复按 20,480 个 UTF-8 字节判断，超长先发 `reply.md`，发送失败则分段 | 入站附件按单条消息共享 200 MiB 本机预算，出站每个文件最多 20 MiB。语音依赖企微提供转写 |
| 最终答复 | `wecom_complete` 优先。在本机读取模式下，可从同一 Bot 运行的 `outputSnapshot` 恢复完整的最终文本 | 仅适用于已成功读取本地请求且使用默认提示词的独立运行。共享、截断、含潜在敏感信息或无法归属的输出不作为备用答复 |
| 断线与重启 | 认证超时重连，保存队列和发送进度。已派发任务等待原回调，存活的 MCP 进程可重新接入待答问题 | 主机彻底退出后，执行中的 Bot 不一定存活。未取得回执的消息可能重发。派发途中崩溃时优先避免重复执行 |
| 诊断 | 面板提供连接状态、队列、运行与错误计数，支持复制脱敏诊断 | 不包含飞书独有的应用权限探测。诊断可辅助定位，不能证明消息已由收件人阅读 |

## Orca 接口边界

原生飞书通过内部 `ExternalConversationSeam` 关联本地会话和消息。当前公开插件 API 无法注册新的同类连接器来源。独立插件使用 `webhook.call` 创建新运行，按连接和会话保存最近 16 轮历史，共享 32,768 个字符单元的预算。旧 Webhook 仍按原预算发送最近 8 轮，每条最多 800 字符，合计不超过 8,000 字符。它无法延续原生聊天的完整工具状态、独立话题或同一个聊天窗口。

新建连接通过 Webhook 发送 `request_id`。任务由 `wecom_read_request` 在本机读取正文、引用、历史和附件路径。这样可以避免把对话直接写入 Webhook 正文，也能避开 Orca 自动化事件摘要的截断。仍须登录 Orca Cloud，模型如何处理输入取决于 Bot 配置。

Orca 的 `automation.cancelRun` 只结束运行记录，后台 Agent 还可能继续执行。插件通过自动化消息标识匹配当前对话轮次，使用带 `turnId` 的定向取消。找不到原轮次时，不会停止整个会话或取最近一次无关运行。

原生问题的展示与提交依赖当前宿主的运行时接口。连接器复核 Bot、运行、会话、问题标识、版本和可选操作。缺少必要字段、权限变化、收到重复点击或无法确认宿主状态时，不会自动同意。审批必须点击对应卡片或发送带当前编号的明确指令。普通文字只会作为问答内容或新消息处理。

## 真机验收清单

建议使用独立的测试机器人、无敏感内容的测试群，以及权限最小化的 Orca Bot。至少准备所有者、受邀成员和只有群聊权限的成员三个身份。

1. **连接**。分别验证扫码、手动绑定、无效 Secret 和取消扫码。确认长连接认证成功后才显示在线，取消后不会新增连接。
2. **配对**。陌生人先发消息不能认领。群里误发配对指令后旧码失效。使用面板里的新指令在私聊配对，重复发送不改变所有者。
3. **权限**。依次测试仅群授权、单独邀请和撤销权限。在群里用两个账号交替提问，检查普通追问只接收发起人的回答，其他成员的新问题单独排队。确认未授权用户点击不会覆盖其他人的按钮，旧按钮在撤权后不能继续操作。
4. **消息**。在私聊和群里分别发送文字、语音、图片、文件及引用。用两个群交替提问，检查历史隔离。长文、表格和表情符号要能完整读取。
5. **进度和停止**。使用无外部副作用的耗时任务检查进度，分别停止排队中和执行中的任务。在 Orca 检查对应运行的最终状态及下一条任务。
6. **交互**。在桌面端和手机上验证按钮、长选项与文字回复。验证多选、重答、填写、引用附件、超长计划和拒绝反馈。使用隔离的测试 Bot 核对单次与会话授权、长期规则的实际作用域，验收后清理测试规则。分别测试重复点击、在 Orca 已处理后点击旧卡片、群聊仅提示和发起人私聊审批。
7. **恢复**。等待追问或回复时短暂断网、休眠并重启插件。确认不会重复触发已派发的任务，检查已确认的附件不会重复发送。
8. **升级与隐私**。在测试连接核对切换前后自动化的 ID、Webhook 和触发规则。确认新请求正文只包含编号，自定义提示词受保护，导出的诊断不包含密钥和消息正文。

## 对照依据

Orca 文件路径相对于其源码根目录，方便在对应版本复查。

| 范围 | 代码与协议 |
| --- | --- |
| 原生飞书 | `docs/connectors/feishu-lark-beta.md`、`src/main/lark/` 下的 `lark-router.ts`、`lark-pairing-codes.ts`、`lark-topic-turn.ts`、`lark-status-cards.ts`、`lark-prompt-delivery.ts` 和 `lark-reply-drainer.ts` |
| 会话与权限 | `src/main/local-connectors/admission.ts`、`src/shared/connectors/external-conversation-link.ts`、`src/main/external-conversations/external-conversation-chat-prompts.ts` |
| 自动化与事件 | `src/main/runtime/rpc/methods/automations/automations.ts`、`src/main/webhooks/webhook-call-file.ts`、`src/shared/automation-event-triggers.ts` |
| 任务停止与答复 | `src/main/automations/run-history/automation-run-cancel.ts`、`src/main/automations/launch/automation-run-operation.ts`、`src/main/external-conversations/external-conversation-chat.ts`、`src/main/bots/bot-run-results.ts` |
| 问答、审批和运行状态 | `src/shared/agent-session/requests/prompts/agent-session-question-answer.ts`、`src/shared/rpc-contract/structured-agent-session/structured-agent-session-question-params.ts`、`src/main/native-chat/agent-session-wire/operations/structured-agent-session-prompt-plan.ts`、`src/main/automations/observation/automation-run-waiting.ts` |
| 企业微信 | [官方扫码流程](https://github.com/WecomTeam/wecom-cli/blob/main/crates/wecom-cli/src/auth/qrcode.rs)、[消息与引用](https://github.com/WecomTeam/aibot-node-sdk/blob/main/src/types/message.ts)、[回调事件](https://github.com/WecomTeam/aibot-node-sdk/blob/main/src/types/event.ts)、[卡片接口](https://github.com/WecomTeam/aibot-node-sdk/blob/main/src/types/api.ts)和[客户端实现](https://github.com/WecomTeam/aibot-node-sdk/blob/main/src/client.ts) |
