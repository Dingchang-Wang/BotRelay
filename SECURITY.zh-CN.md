# BotRelay 安全政策

[English](SECURITY.md)

## 支持版本

安全修复优先发布到最新稳定版本。请通过 Orca 社区插件库或 [GitHub Releases](https://github.com/Dingchang-Wang/BotRelay/releases) 获取更新。

## 报告漏洞

请通过 [GitHub 私密漏洞报告](https://github.com/Dingchang-Wang/BotRelay/security/advisories/new) 联系维护者。普通功能问题可以提交至 [Issues](https://github.com/Dingchang-Wang/BotRelay/issues)。

漏洞报告请尽量提供插件与 Orca 版本、操作系统、影响范围、复现步骤和已脱敏的日志。复现时使用测试账号及模拟数据。请勿在公开 Issue 中提交未修复漏洞的利用细节、机器人 Secret、配对码、回调令牌、真实聊天记录或附件。

维护者将核实报告、评估影响并安排修复。欢迎在修复发布后协调披露。

## 安全机制与使用边界

- 通过 Orca 公开 CLI 与插件 Host API 操作 Bot，机器人 Secret 保存在 Orca 的插件密钥存储中。
- 机器人所有者须通过私聊配对验证。成员与群聊的提问权限在连接设置中管理，普通互动无法代替 Orca 的原生工具授权。
- 本机 MCP 回调监听 `127.0.0.1`，使用随机访问令牌进行身份验证，并按请求编号路由消息。
- 新任务的文件发送范围限定为本次入站附件及专属发送目录，并检查真实路径、文件类型和大小。
- 默认企业微信长连接使用 WSS，扫码和媒体下载使用 HTTPS。自定义网关时由使用者负责确认地址及传输安全。
- 日志和诊断信息经过脱敏处理。提交前请再检查其中是否含有组织名称、内部标识或其他敏感信息。

BotRelay 采用 Orca 的 `trusted-worker` 执行配置，进程具备当前系统账号的文件、网络与程序执行权限。请在受信任的设备上安装，谨慎选择 Bot、工具和受邀成员。数据流、存储位置和清理方式见 [隐私与数据说明](PRIVACY.zh-CN.md)。

## 发布与测试

源代码及测试公开。主分支更新、PR 更新和版本标签推送都会触发 GitHub Actions，在 Windows、Linux 和 macOS 上运行测试。社区插件目录记录发布版本的固定提交和文件哈希，可用于核对安装内容。

[自动化测试记录](https://github.com/Dingchang-Wang/BotRelay/actions/workflows/ci.yml) · [社区插件展示页](https://orca.dev/plugins/dingchang-wang/botrelay)
