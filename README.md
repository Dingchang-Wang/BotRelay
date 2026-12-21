![BotRelay · 在企业微信里使用 Orca Bot](docs/images/banner.webp)

**BotRelay 是一款第三方企业微信插件。** 在私聊里发文件，或在群里 @ 机器人，Orca Bot 会在原会话更新进度、提出问题并发回结果。

[图文指南](docs/guide.md) · [更新说明](docs/releases/v1.3.0.md) · [反馈问题](https://github.com/Dingchang-Wang/BotRelay/issues) · [Apache-2.0](LICENSE)

## 快速开始

准备好已登录的 Orca 桌面版 **1.4.290+**、可用的 Orca Bot 和 Node.js。企业微信需要支持 API 模式智能机器人。使用期间请保持电脑在线，无需配置 Webhook。

在 Orca 的 **设置 → 插件 → 添加插件 → 从 Git URL…** 中粘贴

```text
https://github.com/Dingchang-Wang/BotRelay#v1.3.0
```

1. 打开 **BotRelay** 面板，选择 Orca Bot，点击 **扫码绑定**。已有机器人可手动填写 BotID 和 Secret。
2. 点击 **复制指令**，私聊机器人完成配对。请勿在群里发送配对码。
3. 试着发一份会议纪要，让 Bot 整理出负责人和待办事项。

![BotRelay 的连接和任务概览](docs/images/panel.png)

普通追问、单选和多选可以直接在企微回答。工具授权、Orca 原生问答和中断执行中的任务，请在 Orca 中处理。

## 本地数据与卸载

BotRelay 启动时在 `~/.orca-wecom-connector/` 写入本机工具 `mcp-bridge.mjs` 和回调配置 `runtime.json`。使用期间，`attachments/` 保存收到的附件，`outbox/` 保存待发送文件，`pending/` 保存超出插件存储限制的队列数据。请勿分享该目录。

卸载前先移除连接和 Bot 上的专用 MCP 工具。停用并卸载插件后，确认文件已备份，再删除上述目录。[数据流和旧版升级说明](docs/guide.md#数据流与隐私)
