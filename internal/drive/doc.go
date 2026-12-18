// Package drive 实现账号私有网盘域（协议草案 §9.3、P6 分册 §5、S5 §4）。
//
// # 职责边界（S1 §6.2 / S2 §2）
//
//   - 本包只管网盘的「字节 + 元数据 + 文件夹树 + 游标分页 + 配额 + 分享下载授权」；
//     不出现 database/sql、不拼 SQL。持久化通过本包定义的 Repository/Tx 接口注入，
//     由 internal/store 用 WithinTx + *store.Tx 适配（S1 §6.1）。
//   - 字节布局（S5 §4.1）：dataDir/drive/<accountId>/<id>；接收中临时文件
//     dataDir/buffer/<id>.part。路径只由校验过的账号 id + 32 位 hex 文件 id 拼出，
//     文件名/文件夹名永不参与磁盘路径（草案 §9.1）。
//   - 写入顺序同聊天附件：「先字节（.part → fsync → rename）→ 后提交行」；
//     删除「先删行 → 提交 → 删字节」（S5 §4.2）。
//   - 无 Range/206/HEAD（草案 §9.1 冻结）：下载整传 200，响应头 Accept-Ranges: none
//     由 api 层统一设置；本包不 import net/http。
//
// # 契约要点
//
//   - 列表 GET /drive：folders 为当前层全量（带 fileCount，不分页）；files 按
//     createdAt DESC, id DESC 游标分页；游标绑定查询域（owner+folder+q+排序键），
//     跨查询/不可解码 → 400 invalid_cursor；q 非空 = 全盘按文件名搜索且忽略 folder。
//   - 文件夹：嵌套模型；移动/改名防环（移入自身或子孙 → 400 invalid_request reason=folder_cycle）；
//     删除 mode=move 时直属文件移根、子文件夹挂上级；mode=purge 删整棵子树及文件。
//   - 文件：上传/下载/改名/移动/删除；uploaderRole ∈ app|harness（v4 无 bridge）。
//   - import：把本账号聊天附件复制为新的网盘 id（源生命周期不变，草案 §9.3）。
//   - 分享到会话：消息只提交 {kind:"drive", id}；本包 BindDrive 在消息事务内写
//     message_attachments 引用行（不复制字节、不改文件生命周期）；下载授权为
//     「属主账号 或 引用该文件的某条消息所在会话的当前成员」（S2 §5.5）。
//   - 配额：账号 1 GiB、单文件 100 MiB；收字节前预检 + 事务内 SUM(size) 复查。
//
// # 与 Batch 2 其它分组的集成点
//
//   - 消息域发送事务内调用 BindDrive（drive.Tx 由 store 适配器从同一笔 *store.Tx 构造）。
//   - import 的源附件读取通过 AttachmentOpener 注入（api/files_handlers.go 用
//     files.Service 适配）；源不存在时实现方返回 ErrSourceNotFound。
//   - HTTP 接线在 internal/api/files_handlers.go；本包不注册路由。
package drive
