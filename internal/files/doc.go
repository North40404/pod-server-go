// Package files 实现聊天附件域（协议草案 §9.2、P6 分册 §4、S5 §3）。
//
// # 职责边界（S1 §6.2 / S2 §2）
//
//   - 本包只管聊天附件的「字节 + 元数据语义 + 生命周期 + 配额 + 下载授权」；
//     不出现 database/sql、不拼 SQL。持久化通过本包定义的 Repository/Tx 接口注入，
//     由 internal/store 用 WithinTx + *store.Tx 适配（S1 §6.1：store 实现 domain 接口）。
//   - 文件字节只落在 dataDir 下：最终文件 dataDir/files/<id>，接收中临时文件
//     dataDir/buffer/<id>.part（S5 §2/§3.1）。磁盘路径只由「32 位小写 hex id」拼出，
//     文件名/账号名永不参与路径（草案 §9.1）。
//   - 写入顺序固定为「先字节（.part → fsync → rename）→ 后提交行」；删除顺序相反
//     「先标记/删行 → 提交 → 删字节」（S5 §3.1/§3.5，S2 §2-P3）。崩溃只会留下无行孤儿
//     blob，由 Sweep/Reconcile 回收，不会出现「行指向不存在的 blob」。
//
// # 生命周期（草案 §9.2，S5 §3.2）
//
//	pending  上传成功后进入，expiresAt = createdAt + 60min（TTL，可配）；可取消、只可属主下载
//	attached 发送消息事务内由 BindChat 一次性绑定；随消息生命周期回收
//	删除后    deleted_at 行 + 字节删除；对客户端一律 404 not_found（details.reason∈{expired,deleted,missing}）
//
// # 下载授权（S5 §3.6，S2 §5.5）
//
//  1. 附件属主账号 → 允许（pending/attached 均可）；
//  2. 附件为 attached，且请求者是「引用该附件的消息所在会话的当前成员」→ 允许
//     （经 message_attachments 反查，Repository.ReferencedConversationMember 实现 S2 §5.5 查询）；
//  3. 其余一律按不存在返回 404（不返回 403，防 id 枚举）。
//
// # 配额（S5 §3.4，S2 §5.7/§6.7）
//
// 单文件默认 100 MiB、账号默认 1 GiB；上传先在收字节前做快路径预检（不读 body），
// 再在 WithinTx 内用 SUM(size) 复检后才 INSERT，防并发写穿；校验失败/提交失败都会删已落盘 blob。
//
// # 与 Batch 2 其它分组的集成点
//
//   - 发送消息（internal/domain 的消息事务）在同一个写事务内调用 Service.BindChat：
//     本包负责「属主 + pending + 未过期 + 一次性绑定」校验、files 行转 attached 与
//     message_attachments 引用行写入；消息/seq/幂等由消息域负责（S2 §6.1）。
//   - 网盘 import（internal/drive）通过 Service.OpenChatAttachment 读取本账号聊天附件字节。
//   - HTTP 接线在 internal/api/files_handlers.go；本包不 import net/http。
package files
