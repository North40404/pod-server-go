// Package admin 承载管理面用例与 admin CLI 子命令（P1-Batch2 填充）。
//
// 范围与约束（S1 §10）：
//   - 子命令：list / ban / unban / revoke-token；只做账号/设备/token 层，不做内容查看（隐私默认最严）；
//   - 通道：默认走本机 HTTP + adminKey（恒定时间比较；adminKey 为空则一律拒绝），
//     保证运行中的服务是唯一写库者，不与实例抢 SQLite 写锁；
//   - 输出：人类可读表格 + --json；退出码 0/1/2；不打印 token 原文；
//   - 依赖方向：admin → domain/config；CLI 自带 HTTP 客户端，不反向依赖 api（S1 §6.1）。
//
// 当前为 P1-A 骨架占位：本包没有实现，也不 import 尚不存在的 internal/domain、internal/store，
// 以避免 Batch 1 构建依赖 Batch 2 的包。
package admin
