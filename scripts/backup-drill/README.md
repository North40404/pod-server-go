# P1 Batch 3 · 备份/恢复演练（backup drill）

本目录是 S5 §5「备份与恢复」不变式的可复跑演练脚本。演练**只使用**现有产物
`builds/v0.2.0-p1-batch2/pod-server.exe` + 临时端口/临时 dataDir，不修改业务代码、不碰正式数据，
结束后默认清理临时目录（`-Keep` 保留排障）。

## 入口

```powershell
# 在 project-dev/pod-server-go 下执行（脚本内部会设置 Go 工具链/缓存环境）
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\backup-drill\run-drill.ps1

# 保留临时目录 + 自定义 sqlite3
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\backup-drill\run-drill.ps1 -Keep

# 详细参数（脚本透传给 drill）
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\backup-drill\run-drill.ps1 -DrillArgs '-help'
```

产物：控制台进度 + `tmp/backup-drill/summary.json`（JSON 证据，含行数/字节 sha256/耗时/RPO/RTO 口径）。

## 演练内容（对应 task-59 目标）

| 阶段 | 内容 |
|---|---|
| 造数 | 注册 → 挑战-签名登录 → seed agents 行（P1 无 agent 创建端点）→ dm_agent 会话 → 2 个聊天附件上传 → 1 个网盘文件夹 + 2 个网盘文件 → 8 条文本 + 3 条附件/分享消息 |
| 失败场景 1 | 运行中**只拷主库**（不带 WAL/SHM）→ 恢复后观察数据丢失与 `/readyz` 表现（必须排在方案 B 之前，见下） |
| 方案 B 在线备份 | 运行中 `store.BackupTo`（`VACUUM INTO`）→ 追加 `files/`+`drive/` 字节树（先 DB 后字节）→ 恢复启动 → `/readyz` + `integrity_check` + 行数 + API 下载字节 + 重新登录；记录快照/恢复耗时 |
| 失败场景 2 | 备份期间持续写入：验证「先 DB 快照→后字节增量」一致；「先字节→后 DB 快照」可复现「行在 blob 缺」 |
| 方案 A 停服快照 | 强制停服 → **整目录拷贝（含 `-wal`/`-shm`）** → 新 dataDir/新端口恢复 → 同上校验；RPO=0 |

独立校验使用本机 `sqlite3.exe` 3.53.x（`-sqlite3` 可覆盖），与 Go 驱动交叉验证：
`PRAGMA integrity_check` / `PRAGMA user_version` / 关键行数 / DB 行引用 vs 字节树实测大小。

> 失败场景 1 必须排在方案 B 之前：演练用独立进程调用 `store.BackupTo`，连接 Close 会顺手对源库
> `wal_checkpoint(TRUNCATE)`（生产应在服务内做备份）。checkpoint 后主库已是最新，「只拷主库」就测不出丢数据。

## 参数（drill）

| flag | 默认 | 说明 |
|---|---|---|
| `-exe` | `builds\v0.2.0-p1-batch2\pod-server.exe` | 被演练二进制（现有产物，只读） |
| `-sqlite3` | `D:\Tool\android-sdk\platform-tools\sqlite3.exe` | 独立校验 CLI |
| `-workdir` | `tmp/backup-drill/runs` | 临时根目录父目录（每次运行建 `run-<ts>/`） |
| `-summary` | 空 | JSON 报告落盘路径 |
| `-keep` | false | 保留临时目录 |
| `-ready-timeout` | 20s | 等 `/readyz` 上限 |

## 约束与实现要点

- 不改业务代码 / Rust / 协议；不联网（Go 构建强制 `GOPROXY=off`）。
- 临时数据全部在 `tmp/backup-drill/` 下，默认清理；`-keep` 时报告会打印保留路径。
- 需要 Go 1.27.5（`D:\codework\toolchains\go`）与工作区构建缓存 `tmp/build-cache/go`（P1 计划 §2）。
- 被演练二进制会复制成 `pod-server-drill.exe` 再启动（内容 sha256 校验一致）：本机可能有其它并行任务
  按镜像名清理 `pod-server` 进程，唯一副本名避免误杀；若实例仍被外部终止，场景开始前会用同一 dataDir 重启。
- 消息发送限流为 15 条/10s/设备（`domain.DefaultRateLimits`）：基线造数控制在 11 条，写压力场景前等待
  滑动窗口清空，避免演练自己把写压力限流成 429。
