# pod-server-go 文档

本目录是 `pod-server-go` 1.0.0 的对外说明。根目录的 [README.md](../README.md) 给仓库定位与三仓库关系；本页提供阅读索引。

| 文档 | 内容 |
| --- | --- |
| [architecture.md](architecture.md) | 进程与包分层、请求/事件数据流、SQLite schema v6 与一致性设计 |
| [api-and-protocol.md](api-and-protocol.md) | 协议 v4、鉴权角色、接口分组、SSE、同步与响应约定 |
| [build-and-test.md](build-and-test.md) | 工具链、构建目标、本地运行、测试与发布前检查 |
| [deployment.md](deployment.md) | 配置优先级、TLS 反向代理、trustProxy、数据备份、升级与监控 |
| [security-boundaries.md](security-boundaries.md) | 信任模型、凭证、授权、限流、资源限制与运维责任 |

## 先读什么

1. 想了解服务端怎么组成：读 [architecture.md](architecture.md)。
2. 要接客户端或排查 API：读 [api-and-protocol.md](api-and-protocol.md)，并以运行中的 `GET /info` 返回的协议版本为准。
3. 要构建或运行：读 [build-and-test.md](build-and-test.md)。
4. 要放到公网环境：先逐条完成 [deployment.md](deployment.md) 的网络前置与 [security-boundaries.md](security-boundaries.md) 的安全核对。

## 版本口径

- 协议：**v4**（`GET /info` 的 `protocol` 为 `4`）。
- 数据库 schema：**v6**（内置迁移在启动时自动应用）。
- 对外接口、错误码与帧格式保持同一协议内的兼容；不兼容变更需要新的协议版本。