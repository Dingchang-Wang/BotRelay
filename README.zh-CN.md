![BotRelay · 在企业微信里使用 Orca Bot](docs/images/zh-CN/banner.webp)

[![CI](https://github.com/Dingchang-Wang/BotRelay/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Dingchang-Wang/BotRelay/actions/workflows/ci.yml) [![Release](https://img.shields.io/github/v/release/Dingchang-Wang/BotRelay)](https://github.com/Dingchang-Wang/BotRelay/releases/latest)

[English](README.md)

**BotRelay 是一款第三方企业微信插件。** 在私聊里发文件，或在群里 @ 机器人，Orca Bot 会在原会话更新进度、提出问题并发回结果。

[图文指南](docs/guide.zh-CN.md) · [更新说明](https://github.com/Dingchang-Wang/BotRelay/releases/latest) · [安全政策](SECURITY.zh-CN.md) · [隐私与数据流](PRIVACY.zh-CN.md) · [反馈问题](https://github.com/Dingchang-Wang/BotRelay/issues) · [Apache-2.0](LICENSE)

## 快速开始

准备好已登录的 Orca 桌面版 **1.4.290+**、可用的 Orca Bot 和 Node.js。企业微信需要支持 API 模式智能机器人。使用期间请保持电脑在线，无需配置 Webhook。

**推荐从 Orca 社区插件库安装。** 打开 [BotRelay 插件页面](https://orca.dev/plugins/dingchang-wang/botrelay)，点击 **Open in Orca**，也可以在 Orca 的 **设置 → 插件** 中搜索 BotRelay 并安装。社区目录会校验发布版本的固定文件内容。

如果插件库中没有 Community 来源，请通过 **Add marketplace** 添加以下地址。

```text
https://github.com/stablyai/orca-community-plugins.git
```

Ref 填写 `main`。需要手动指定版本时，也可使用以下 Git URL 安装。

```text
https://github.com/Dingchang-Wang/BotRelay#v1.4.0
```

1. 打开 **BotRelay** 面板，选择 Orca Bot，点击 **扫码绑定**。已有机器人可手动填写 BotID 和 Secret。
2. 点击 **复制指令**，私聊机器人完成配对。请勿在群里发送配对码。
3. 试着发一份会议纪要，让 Bot 整理出负责人和待办事项。

![BotRelay 的连接和任务概览](docs/images/zh-CN/panel.png)

面板跟随 Orca 界面语言，支持英文及简体中文。若当前 Orca 版本仅在加载面板时提供语言设置，切换后请重新打开 BotRelay。

普通追问、单选和多选可以直接在企微回答。工具授权、Orca 原生问答和中断执行中的任务，请在 Orca 中处理。

## 隐私与本地数据

消息经本机 BotRelay 转给 Orca Bot，结果发回原企微会话。插件没有独立的开发者中转服务器或遥测功能。Bot 使用的模型服务和其他工具仍会按你的配置处理消息和文件。

Bot Secret 保存在 Orca 的加密密钥存储中。MCP 回调只监听本机回环地址并验证访问令牌。每次提交、PR 或版本发布均在 GitHub Actions 上执行现有测试，覆盖 Windows、Linux 和 macOS。[查看完整隐私说明](PRIVACY.zh-CN.md) · [查看测试记录](https://github.com/Dingchang-Wang/BotRelay/actions/workflows/ci.yml)

### 卸载

BotRelay 启动时在 `~/.orca-wecom-connector/` 写入本机工具 `mcp-bridge.mjs` 和回调配置 `runtime.json`。使用期间，`attachments/` 保存收到的附件，`outbox/` 保存待发送文件，`pending/` 保存超出插件存储限制的队列数据。请勿分享该目录。

卸载前先移除连接和 Bot 上的专用 MCP 工具。停用并卸载插件后，确认文件已备份，再删除上述目录。[详细清理方式](PRIVACY.zh-CN.md#删除数据与卸载)
