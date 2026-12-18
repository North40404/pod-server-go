// Package domain 实现 pod-server 的领域层：会话/消息用例、权限与参数校验、幂等编排、
// 未读/回执与事件回调。
//
// # 分层约定（S1 §5/§6）
//
//   - 本包不 import database/sql、不写 SQL、不感知 HTTP；持久化通过 ports.go 的
//     ConversationRepo / MessageRepo / ReadRepo / AgentRepo 接口注入，由 internal/store 实现。
//   - api 层只做 DTO 解码/编码与错误信封；业务判定（成员、角色、参数、幂等、限流）全部在本包。
//     错误以 *Error（code 为草案 §1.5 的 snake_case）返回，由 api 映射为 (status, code)。
//   - 事件（events.go）由用例在事务提交之后同步回调；P1-B2 先接 func(Event) 占位，SSE 集成任务
//     负责把事件转成帧并扇出。目标集合（账号/agent→harness）由本包在事件里给出，Hub 不再查
//     ACL/SQL（S3 §2.1/§14.3）。
//   - 时间统一由注入的 Clock 提供（UTC 毫秒，S1 §3.8），测试可替换。
//
// # 已按草案 v1.1 落实的语义
//
//   - 成员语义（B13）：非成员/不可见/不存在一律 404 conversation_not_found；
//     403 not_member 仅用于 harness 以 asAgentId 指定「未 attach 或非本会话成员」的 agent。
//   - 未读（B7）：按消息行精确 COUNT，排除 system 与本账号 app 消息，**自己 agent 的消息计入**。
//   - seq：单写事务内 last_seq+1，连续无空洞；新消息不 bump rev；会话创建 bump rev。
//   - 幂等（B9）：域 = (principal_kind, principal_id, client_msg_id)，绑定 conversation_id 与
//     body_hash；命中返回同一 message + duplicate:true，不同体/会话 409 idempotency_conflict。
package domain
