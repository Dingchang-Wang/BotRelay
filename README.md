# WeCom Connector for Orca

企业微信智能机器人与 Orca Bot 之间的双向连接插件。

WeCom Connector 通过企业微信官方 API 模式智能机器人长连接，把企业微信消息交给指定的 Orca Bot 处理，并将流式进度、提问卡片、文件和最终结果返回到原会话。

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Orca](https://img.shields.io/badge/Orca-%3E%3D1.4.248-6f42c1.svg)](https://orca.dev/)

## 功能

- **扫码绑定**。在插件面板中生成企业微信授权二维码，二维码在本地生成，不经过第三方二维码服务。
- **自动配置 Orca**。选择 Bot 后自动注册 MCP 工具、创建 `webhook.call` 自动化，并获取 Webhook 地址。
- **长连接收发**。使用企业微信 API 模式智能机器人官方 WebSocket 长连接，不需要公网回调地址。
- **流式回复**。将 Orca Bot 的进度和最终结果实时回传到企业微信，支持停止任务。
- **交互式提问**。`wecom_ask` 会生成按钮卡片，用户选择后继续当前处理流程。
- **文件和图片**。支持入站媒体解密、出站文件发送、长回复附件化和安全路径校验。
- **多连接管理**。每个企业微信机器人可以绑定到一个 Orca Bot，面板集中管理连接状态、日志和诊断信息。
- **权限控制**。首位发言者自动成为所有者，也可以使用配对码和允许名单管理提问权限。
- **可靠性保护**。消息去重、FIFO 队列、会话历史、断线重连、失败重试和插件重启恢复均已内置。

## 工作方式

```mermaid
flowchart LR
    U[企业微信用户] <--> |官方 WebSocket 长连接| W[WeCom Connector worker]
    W --> |webhook.call 自动化| B[Orca Bot]
    B --> |本地 MCP 回调| W
```

所有消息收发都由本机插件 worker 负责。插件不修改 Orca 源码，连接配置和凭证保存在 Orca 插件自己的加密存储中。
## Screenshots

The plugin manifest includes a cover image and two panel screenshots. They use sanitized demo data and contain no Bot Secret, webhook URL, or personal account information.

![WeCom Connector panel](docs/images/panel.png)

![QR binding flow](docs/images/qr-flow.png)


## 安装

### 从 Orca 社区目录安装

1. 打开 Orca 的 **Settings → Plugins**。
2. 搜索 **WeCom Connector**。
3. 查看插件请求的权限，确认后安装。

社区目录索引完成前，也可以从固定版本的 Git URL 安装：

```text
https://github.com/Dingchang-Wang/wecomm_orca_bridge#v1.0.5
```

### 本地开发加载

在仓库根目录运行：

```sh
orca plugin validate .
orca plugin test .
orca plugin dev load .
```

首次加载时 Orca 会要求批准插件权限。打开面板可以使用：

```sh
orca plugin open local.wecom-connector --panel connectors
```

## 使用

### 前置条件

- Orca 1.4.248 或更高版本。
- 已登录 Orca 账号。自动创建 `webhook.call` 自动化需要 Orca Cloud webhooks。
- 企业微信客户端和 API 模式智能机器人权限。
- 本机可执行 Orca CLI。插件会自动定位 Orca 安装目录中的 CLI，也支持 `ORCA_CLI_PATH`。

### 第一次连接

1. 打开 **WeCom Connector** 面板并选择目标 Orca Bot。
2. 点击 **扫码绑定**，使用企业微信扫描二维码并完成机器人创建。
3. 等待面板完成工具注册、自动化创建和 Webhook 配置。
4. 连接状态变为在线后，向企业微信机器人发送消息。
5. 在连接卡片中修改连接名称、允许提问用户和其他选项。

面板也支持手动填写 Bot ID 和 Secret。手动配置仍然会自动完成 Orca 工具和自动化设置。

## 配置

在 **Orca Settings → Plugins → WeCom Connector** 中修改以下选项。

| 设置 | 默认值 | 说明 |
| --- | --- | --- |
| `gatewayUrl` | 空 | 企业微信长连接网关。留空使用 `wss://openws.work.weixin.qq.com`。 |
| `callbackPort` | `0` | 本地 MCP 回调端口。`0` 表示由系统分配。 |
| `requestTimeoutSec` | `540` | 单条请求的最大处理时间，单位为秒。 |
| `askTimeoutSec` | `300` | `wecom_ask` 等待用户回答的最长时间，单位为秒。 |
| `queueConcurrency` | `3` | 每条连接的在途请求数，范围为 `1–3`。同一会话始终串行。 |
| `pushProgress` | `true` | 是否把进度更新推送到企业微信。 |
| `autoConnect` | `true` | worker 启动后是否自动连接已保存的机器人。 |
| `groupWelcome` | 空 | 用户首次进入群聊会话时发送的欢迎语。 |

## 安全与隐私

- 插件使用 `trusted-worker` 运行模式。它会在 Orca 主机上启动独立 Node.js 进程，因此需要用户明确批准本机进程、文件和网络访问权限。
- Bot Secret 和 Webhook URL 只写入 Orca 插件自己的加密 secrets 存储。
- 日志、面板和诊断导出会隐藏 Secret、Webhook URL 和消息敏感字段。
- 出站文件仅允许来自插件 attachments 和 outbox 目录，并进行 realpath 校验，防止符号链接越界。
- 插件不包含遥测、广告或第三方用户行为跟踪。

## 当前平台约束

- 企业微信 API 模式智能机器人不提供 Orca 原生审批流的完整映射。需要交互时由 Bot Agent 主动调用 `wecom_ask`。
- 每条消息以新的 `webhook.call` 自动化运行，连续消息的上下文由插件维护的 `history` 字段提供。
- 企业微信对流式消息时长、消息频率、媒体大小和 Markdown 语法有平台限制。
- 插件重启时，已经派发但尚未回传的请求可能需要用户重新发送。

## 开发与测试

```sh
node --test tests/*.test.mjs
orca plugin validate .
orca plugin test .
```

性能基准：

```sh
node bench/perf.mjs 300
node bench/perf.mjs 100 --slow-ack=100
node bench/real-ops.mjs 3
```

当前测试覆盖二维码协议、连接状态机、消息队列、会话历史、自动配置、Webhook 重试、媒体解密、文件发送、交互卡片、Stop、MCP stdio 和完整 Bridge 流程。

## 项目结构

```text
orca-plugin.json       Orca 插件清单
main.mjs               插件 worker 入口
lib/                   WebSocket、队列、历史、媒体、自动配置和运行时模块
scripts/mcp-bridge.mjs MCP stdio 工具桥
panel/index.html       Orca 侧边栏面板
tests/                 单元测试和集成测试
bench/                 性能基准脚本
LICENSE                Apache-2.0 许可证
```

## 第三方声明

- `lib/qrcode.mjs` 包含 [qrcode-generator](https://github.com/kazuhikoarase/qrcode-generator) 的 MIT 许可代码，并保留上游版权声明。
- 其余运行时依赖使用 Node.js 内置模块，项目不需要安装 npm 依赖。

## 许可证

本项目使用 [Apache License 2.0](LICENSE)。
