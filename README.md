![WeCom Connector · 在企业微信里使用 Orca Bot](docs/images/banner.webp)

在企业微信里发文件、提问题，或在群里 @ 机器人。Orca Bot 会在原会话更新进度、发回结果。你也可以在私聊里回答多选题、审批工具操作。

[图文指南](docs/guide.md) · [更新说明](docs/releases/v1.2.1.md) · [社区收录状态](https://orca.dev/plugins/dingchang-wang/wecomm_orca_bridge) · [Apache-2.0](LICENSE)

## 快速开始

需要已登录的 Orca 桌面版 1.4.248 或更高版本、Orca Cloud Webhooks、Node.js 和企业微信 API 模式智能机器人。插件[在本机运行](docs/guide.md#数据流与隐私)，请保持电脑在线。

在 Orca 的 **设置 → 插件 → 添加插件 → 从 Git URL…** 中粘贴以下地址。

```text
https://github.com/Dingchang-Wang/wecomm_orca_bridge#v1.2.1
```

1. 打开[企业微信面板](docs/images/panel.png)，选择 Orca Bot，点击 **扫码绑定**。已有机器人也可手动填写凭证。
2. 连接上线后，点击 **复制指令**，在机器人私聊中发送配对指令。请勿把配对码发到群里。
3. 配对成功后，发一份文档试试，比如“把这份会议纪要整理成待办清单”。

![私聊卡片示例，勾选周报内容并选择操作的授权范围](docs/images/cards.webp)

新连接默认允许单独邀请的成员审批自己的任务，包括 Orca 提供的长期授权。可在 **连接设置** 中指定审批人。仅获群聊授权的成员可以在群里提问并回答自己任务的普通追问。
