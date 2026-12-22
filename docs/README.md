# pod-server-go 文档

本目录是 `pod-server-go` 当前源码快照（2026-12-23）的对外说明。根目录的 [README.md](../README.md) 给出仓库定位与三仓库关系；本页提供阅读索引与版本口径。

| 文档 | 内容 |
| --- | --- |
| [architecture.md](architecture.md) | 进程与包分层、请求/事件数据流、schema v9 迁移链、群聊/上传幂等/retention 的一致性与索引 |
| [api-and-protocol.md](api-and-protocol.md) | 协议 v4、鉴权角色、接口分组（含群聊、资料、附件清理、保留水位）、SSE、同步与响应约定 |
| [build-and-test.md](build-and-test.md) | 工具链、构建目标、本地运行、测试口径与契约 fixtures 现状 |
| [deployment.md](deployment.md) | 配置优先级、TLS 反向代理、trustProxy、上传限制、retention、数据备份与升级 |
| [security-boundaries.md](security-boundaries.md) | 信任模型、凭证、授权、限流、上传/清理/retention 资源边界与运维责任 |

## 先读什么

1. 想了解服务端怎么组成：读 [architecture.md](architecture.md)。
2. 要接客户端或排查 API：读 [api-and-protocol.md](api-and-protocol.md)，并以运行中的 `GET /info` 返回的协议版本与 `limits` 为准。
3. 要构建或运行：读 [build-and-test.md](build-and-test.md)。
4. 要放到公网环境：先逐条完成 [deployment.md](deployment.md) 的配置、网络与 retention 前置，以及 [security-boundaries.md](security-boundaries.md) 的安全核对。

## 版本口径

- 协议：**v4**（`GET /info` 的 `protocol` 为 `4`）；字段增补保持协议内兼容，破坏性变化必须升协议版本。
- 数据库 schema：**v9**（启动时由内置迁移自动从 v4 基线升级到 v9；早于 v4 的数据库不受支持）。
- 源码快照：**2026-12-23**。仓库不带固定的业务版本号；可执行文件版本由构建时的 `-ldflags` 注入，通过 `GET /info.version` 返回。
- 本文档描述当前源码状态，不绑定旧的发布号或历史 schema；发布包信息以发布清单为准。
