// Package notify 承载进程内事件/通知分发（P1-Batch2 填充）。
//
// 边界（S1 §6.4）：
//   - domain 定义事件类型与 Emitter 接口，notify 实现进程内 fan-out，sse / admin 订阅；
//   - 用途：封禁/注销/设备吊销 → 立即断 SSE；会话结构变化 → 推送 state；
//   - 不引入外部消息队列 / 邮件 / webhook（D3 明确不引入 MQ）；
//   - notify → domain（事件类型），避免 domain 反向依赖 sse。
//
// 是否保留本包由 S3 最终裁决（S1 §6.4 待对齐项）；当前为 P1-A 骨架占位：
// 只有包文档、没有实现，也不 import 尚不存在的 internal/domain。
package notify
