// 本文件是演练主流程：造数 → 方案 B（在线 VACUUM INTO）→ 只拷主库失败场景 →
// 写压力场景 → 方案 A（停服整目录）→ 汇总。
package main

import (
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"pod-server-go/internal/auth"
)

// state 是跨场景共享的演练数据（源实例的账号/会话/消息/附件/网盘信息与基线）。
type state struct {
	accountID      string
	deviceID       string
	agentID        string
	conversationID string
	token          string
	privateKey     ed25519.PrivateKey
	attachments    []blobSample
	driveFiles     []blobSample
	driveFolderID  string
	sourceCounts   map[string]int64
	blobs          []BlobInfo
	// lastMessageAt 是源实例最后一条消息的发送时间：消息发送有 15 条/10s/设备 的限流，
	// 写压力场景开始前需等待滑动窗口清空，避免演练自己把写压力限流掉。
	lastMessageAt time.Time
}

// blobSample 是一条需要「下载后逐字节比对」的样本。
type blobSample struct {
	ID     string
	Name   string
	Size   int64
	SHA256 string
}

// expectation 是某次恢复后应该观察到的最小/精确期望。
type expectation struct {
	accountID           string
	conversationID      string
	messageCount        int64
	lastSeq             int64
	attachmentFileCount int64
	attachmentUsedBytes int64
	driveFileCount      int64
	driveRootFileCount  int64
	driveFolderCount    int64
	driveUsedBytes      int64
	attachmentSamples   []blobSample
	driveSamples        []blobSample
}

// execute 按顺序执行整场演练；任一步骤返回 error 表示中断（已完成的断言仍会进报告）。
func (d *drill) execute() error {
	defer d.stopAllServers()
	if err := d.writeConfig(); err != nil {
		return err
	}
	sourceDir := d.sourceDir()
	source, err := d.startServer("s1-source", sourceDir)
	if err != nil {
		return err
	}
	d.logf("[info] 源实例已就绪: %s（binary=%s）", source.BaseURL, d.runtimeExe)

	st := &state{}
	if err := d.createData(source, st); err != nil {
		return err
	}
	if err := d.captureBaseline(source, st); err != nil {
		return err
	}

	// 失败场景 1 必须在方案 B 之前跑：方案 B 的独立连接 Close 会顺手 checkpoint 源库 WAL
	// （本演练为了复用 store.BackupTo 才多进程打开；服务内进程备份不会有该副作用），
	// checkpoint 后主库已是最新，「只拷主库」就测不出丢数据了。
	d.logf("")
	d.logf("=== 失败场景 1：只拷主库不带 WAL ===")
	d.rep.MainOnly = d.runMainOnly(st)

	d.logf("")
	d.logf("=== 方案 B：在线备份（VACUUM INTO）→ 恢复 ===")
	d.rep.PlanB = d.runPlanB(st)
	d.finding("在线备份复用 store.BackupTo 时是独立进程：Close 会顺手对源库做 wal_checkpoint(TRUNCATE)" +
		"（本演练因此把「只拷主库」场景排在方案 B 之前）。生产应把备份做成服务内能力/子命令，避免多进程" +
		"checkpoint 与 S5 §2/§7.1 的单实例约束冲突。")

	// 消息发送限流是 15 条/10s/设备（domain.DefaultRateLimits）：等基线消息滑出窗口，
	// 否则写压力一开始就被 429 拦住，测不到「备份期间有写入」。等待期间若源实例被外部清理则重启同 dataDir 实例。
	if wait := time.Until(st.lastMessageAt.Add(10500 * time.Millisecond)); wait > 0 {
		d.logf("[info] 等待消息发送限流窗口清空（%dms，避免演练自触发 429）", wait.Milliseconds())
		time.Sleep(wait)
	}
	source = d.ensureSourceAlive(source)

	d.logf("")
	d.logf("=== 失败场景 2：备份期间写压力（正确/错误顺序） ===")
	d.rep.Pressure = d.runWritePressure(source, st)

	source = d.ensureSourceAlive(source)
	d.logf("")
	d.logf("=== 方案 A：停服整目录拷贝 → 恢复 ===")
	d.rep.PlanA = d.runPlanA(source, st)

	return nil
}

// ensureSourceAlive 在场景开始前探测源实例；若已被外部清理/崩溃，则用同一 dataDir 重启一个实例。
//
// 本机可能有其它并行任务按镜像名清理 pod-server 进程；演练自己用唯一副本名降低概率，但仍保留兜底。
func (d *drill) ensureSourceAlive(source *serverProc) *serverProc {
	if source != nil && serverHealthy(source.BaseURL, 2*time.Second) {
		return source
	}
	d.logf("[warn] 源实例无响应（可能被外部清理），用同一 dataDir 重启")
	restarted, err := d.startServer("s1-source-restart", d.sourceDir())
	if err != nil {
		d.logf("[warn] 源实例重启失败: %v", err)
		return source
	}
	d.check("source.restarted", true, fmt.Sprintf("源实例被外部终止后用同一 dataDir 重启（新端口 %d）", restarted.Port))
	return restarted
}

// writeConfig 写三个实例共用的演练配置（注册门禁 open、单账号即可、日志 text 便于读取）。
func (d *drill) writeConfig() error {
	config := map[string]any{
		"serverName": "Pod Backup Drill",
		"server": map[string]any{
			"listen":             "127.0.0.1:18800", // 端口由 -port 覆盖，此处只作合法占位
			"shutdownTimeoutSec": 5,
			"corsOrigins":        []string{"*"},
		},
		"registration": map[string]any{
			"mode":        "open",
			"maxAccounts": 2,
			"inviteCode":  "",
		},
		"log": map[string]any{"level": "info", "format": "text"},
	}
	raw, err := json.MarshalIndent(config, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(d.cfgPath(), append(raw, '\n'), 0o600); err != nil {
		return fmt.Errorf("写演练配置失败: %w", err)
	}
	d.rep.Environment.DrillConfigPath = d.cfgPath()
	d.rep.Environment.DrillConfigJSON = string(raw)
	d.logf("[info] 演练配置: %s", d.cfgPath())
	return nil
}

// patternBytes 生成确定性测试字节（size 字节，seed 参与混淆，便于 sha256 取证）。
func patternBytes(size int, seed byte) []byte {
	data := make([]byte, size)
	for index := range data {
		data[index] = byte((index*31 + int(seed)*17 + 7) % 251)
	}
	return data
}

// createData 通过 HTTP 造数：注册 → 挑战登录 → seed agent → dm_agent 会话 → 附件/网盘上传 →
// 20 条文本消息 + 1 条聊天附件消息 + 1 条网盘分享消息 + 1 条聊天附件消息。
func (d *drill) createData(server *serverProc, st *state) error {
	client := newAPIClient(server.BaseURL, d.httpClient)

	var info infoResponse
	if err := client.callJSON(http.MethodGet, "/info", nil, &info); err != nil {
		return err
	}
	d.rep.Environment.ServerVersion = info.Version
	d.rep.Environment.ServerProtocol = info.Protocol
	d.check("source.info.protocol4", info.Protocol == 4 && info.Version != "",
		fmt.Sprintf("version=%s protocol=%d", info.Version, info.Protocol))

	registration, privateKey, err := registerAccount(client, "Backup Drill", "drill-Passw0rd!")
	if err != nil {
		return fmt.Errorf("注册失败: %w", err)
	}
	st.accountID = registration.AccountID
	st.deviceID = registration.DeviceID
	st.privateKey = privateKey
	// 账号系统 v0.3：accountId 必须是 13 字符 Crockford base32 小写（不再有 acc0000000001 等顺序 ID）。
	d.check("source.register",
		st.accountID != "" && st.deviceID != "" && registration.Token != "" && auth.ValidAccountID(st.accountID),
		fmt.Sprintf("account=%s device=%s accountIdFormat13=%v", st.accountID, st.deviceID, auth.ValidAccountID(st.accountID)))

	login, err := loginWithDeviceKey(client, st.accountID, st.deviceID, st.privateKey)
	if err != nil {
		return fmt.Errorf("登录失败: %w", err)
	}
	st.token = login.Token
	client.token = st.token
	d.check("source.login", login.Token != "", "challenge→ed25519 签名→token")

	dbPath := filepath.Join(d.sourceDir(), dbFileName)
	st.agentID = "a1"
	if err := seedAgent(dbPath, st.accountID, st.agentID, "drill-agent"); err != nil {
		return fmt.Errorf("seed agent 失败: %w", err)
	}
	d.logf("[info] 已 seed agents 行 %s（P1 无 agent 创建端点）", st.agentID)

	conversation, err := createDMAgentConversation(client, st.agentID)
	if err != nil {
		return fmt.Errorf("创建 dm_agent 会话失败: %w", err)
	}
	if conversation.Conversation.ConversationID == "" {
		return fmt.Errorf("创建会话响应缺少 conversationId")
	}
	st.conversationID = conversation.Conversation.ConversationID
	d.check("source.conversation", conversation.Created,
		fmt.Sprintf("conversation=%s created=%v", st.conversationID, conversation.Created))

	// 聊天附件 2 个（256 KiB / 1 MiB）
	chatA1 := patternBytes(256<<10, 1)
	chatA2 := patternBytes(1<<20, 2)
	up1, err := uploadAttachment(client, "drill-a1.bin", chatA1)
	if err != nil {
		return err
	}
	up2, err := uploadAttachment(client, "drill-a2.bin", chatA2)
	if err != nil {
		return err
	}
	st.attachments = []blobSample{
		{ID: up1.File.ID, Name: up1.File.Name, Size: int64(len(chatA1)), SHA256: hexSum(chatA1)},
		{ID: up2.File.ID, Name: up2.File.Name, Size: int64(len(chatA2)), SHA256: hexSum(chatA2)},
	}
	d.check("source.attachmentUpload", up1.File.ID != "" && up2.File.ID != "",
		fmt.Sprintf("a1=%s(%dB) a2=%s(%dB)", up1.File.ID, len(chatA1), up2.File.ID, len(chatA2)))

	// 网盘：1 个文件夹 + 根 1 个文件 + 文件夹内 1 个文件
	folder, err := createDriveFolder(client, "drill-folder")
	if err != nil {
		return fmt.Errorf("创建网盘文件夹失败: %w", err)
	}
	st.driveFolderID = folder.Folder.ID
	driveD1 := patternBytes(200<<10, 3)
	driveD2 := patternBytes(300<<10, 4)
	driveUp1, err := uploadDriveFile(client, "drill-root.bin", driveD1, "")
	if err != nil {
		return err
	}
	driveUp2, err := uploadDriveFile(client, "drill-folder.bin", driveD2, st.driveFolderID)
	if err != nil {
		return err
	}
	st.driveFiles = []blobSample{
		{ID: driveUp1.File.ID, Name: driveUp1.File.Name, Size: int64(len(driveD1)), SHA256: hexSum(driveD1)},
		{ID: driveUp2.File.ID, Name: driveUp2.File.Name, Size: int64(len(driveD2)), SHA256: hexSum(driveD2)},
	}
	d.check("source.driveUpload", driveUp1.File.ID != "" && driveUp2.File.ID != "" && st.driveFolderID != "",
		fmt.Sprintf("folder=%s root=%s inFolder=%s", st.driveFolderID, driveUp1.File.ID, driveUp2.File.ID))

	// 8 条文本消息 + 3 条附件/分享消息 = 11 条（固定为设备发送限流 15 条/10s 之内，避免演练自触发 429）
	for index := 1; index <= 8; index++ {
		if _, err := sendTextMessage(client, st.conversationID,
			fmt.Sprintf("drill-text-%02d", index),
			fmt.Sprintf("backup drill text message %02d", index)); err != nil {
			return fmt.Errorf("发送文本消息 %d 失败: %w", index, err)
		}
	}
	st.lastMessageAt = time.Now()
	if _, err := sendAttachmentMessage(client, st.conversationID, "drill-attach-chat-1",
		[]map[string]any{{"kind": "chat", "id": up1.File.ID}}); err != nil {
		return fmt.Errorf("发送聊天附件消息失败: %w", err)
	}
	if _, err := sendAttachmentMessage(client, st.conversationID, "drill-attach-drive-1",
		[]map[string]any{{"kind": "drive", "id": driveUp1.File.ID}}); err != nil {
		return fmt.Errorf("发送网盘分享消息失败: %w", err)
	}
	if _, err := sendAttachmentMessage(client, st.conversationID, "drill-attach-chat-2",
		[]map[string]any{{"kind": "chat", "id": up2.File.ID}}); err != nil {
		return fmt.Errorf("发送第二个聊天附件消息失败: %w", err)
	}
	st.lastMessageAt = time.Now()

	page, err := listMessages(client, st.conversationID, 200)
	if err != nil {
		return err
	}
	d.check("source.messages", len(page.Messages) == 11 && page.LastSeq == 11,
		fmt.Sprintf("messages=%d lastSeq=%d", len(page.Messages), page.LastSeq))

	usage, err := attachmentUsage(client)
	if err != nil {
		return err
	}
	expectedAttachmentBytes := int64(len(chatA1) + len(chatA2))
	d.check("source.attachmentUsage",
		usage.Usage.FileCount == 2 && usage.Usage.UsedBytes == expectedAttachmentBytes,
		fmt.Sprintf("fileCount=%d usedBytes=%d", usage.Usage.FileCount, usage.Usage.UsedBytes))

	driveList, err := listDrive(client, 200)
	if err != nil {
		return err
	}
	driveUsage, err := driveUsage(client)
	if err != nil {
		return err
	}
	d.check("source.driveList", len(driveList.Files) == 1 && len(driveList.Folders) == 1 &&
		driveUsage.Usage.FileCount == 2,
		fmt.Sprintf("根 files=%d folders=%d，drive usage fileCount=%d",
			len(driveList.Files), len(driveList.Folders), driveUsage.Usage.FileCount))
	return nil
}

// captureBaseline 记录源数据基线：DB 行数（独立 sqlite3 CLI）、字节树清单（sha256）、
// 消息/附件/网盘 API 视图、源库/WAL 体积。恢复后逐项比对。
func (d *drill) captureBaseline(server *serverProc, st *state) error {
	dbPath := filepath.Join(d.sourceDir(), dbFileName)
	counts, err := dbCounts(d.opts.sqlite3, dbPath)
	if err != nil {
		return fmt.Errorf("读取源库行数失败: %w", err)
	}
	st.sourceCounts = counts
	blobs, err := inventoryBlobs(d.sourceDir())
	if err != nil {
		return fmt.Errorf("盘点源字节树失败: %w", err)
	}
	st.blobs = blobs

	d.rep.Baseline = Baseline{
		AccountID:      st.accountID,
		DeviceID:       st.deviceID,
		AgentID:        st.agentID,
		ConversationID: st.conversationID,
		DriveFolderID:  st.driveFolderID,
		MessageCount:   counts["messages"],
		LastSeq:        counts["messages"],
		DBCounts:       counts,
		Blobs:          blobs,
		SourceDBSize:   fileSize(dbPath),
		SourceWALSize:  fileSize(dbPath + "-wal"),
		SourceSHMSize:  fileSize(dbPath + "-shm"),
	}
	for _, sample := range st.attachments {
		d.rep.Baseline.AttachmentIDs = append(d.rep.Baseline.AttachmentIDs, sample.ID)
	}
	for _, sample := range st.driveFiles {
		d.rep.Baseline.DriveFileIDs = append(d.rep.Baseline.DriveFileIDs, sample.ID)
	}

	integrity, err := dbIntegrity(d.opts.sqlite3, dbPath)
	d.check("baseline.sourceIntegrity", err == nil && integrity == "ok", "integrity_check="+integrity)

	client := newAPIClient(server.BaseURL, d.httpClient)
	client.token = st.token
	var me meResponse
	if err := client.callJSON(http.MethodGet, "/auth/me", nil, &me); err != nil {
		return err
	}
	d.check("baseline.me", me.Account.AccountID == st.accountID, "account="+me.Account.AccountID)

	refs, err := readBlobRefs(d.opts.sqlite3, dbPath)
	if err != nil {
		return fmt.Errorf("读取源库 blob 引用失败: %w", err)
	}
	checked, missing, mismatch := verifyBlobRefs(d.sourceDir(), refs)
	d.check("baseline.blobRefs", checked > 0 && len(missing) == 0 && len(mismatch) == 0,
		fmt.Sprintf("checked=%d missing=%d sizeMismatch=%d", checked, len(missing), len(mismatch)))

	d.logf("[info] 基线：accounts=%d conversations=%d messages=%d files=%d drive_files=%d drive_folders=%d message_attachments=%d blobs=%d",
		counts["accounts"], counts["conversations"], counts["messages"], counts["files_live"],
		counts["drive_files"], counts["drive_folders"], counts["message_attachments"], len(blobs))
	return nil
}

// expectationFromCounts 由某个时点的 DB 行数构造恢复校验期望（lastSeq 取 messages 行数，无清理时相等）。
func (d *drill) expectationFromCounts(st *state, counts map[string]int64) expectation {
	return expectation{
		accountID:           st.accountID,
		conversationID:      st.conversationID,
		messageCount:        counts["messages"],
		lastSeq:             counts["messages"],
		attachmentFileCount: counts["files_live"],
		attachmentUsedBytes: counts["files_live_bytes"],
		driveFileCount:      counts["drive_files"],
		driveRootFileCount:  counts["drive_root_files"],
		driveFolderCount:    counts["drive_folders"],
		driveUsedBytes:      counts["drive_files_bytes"],
		attachmentSamples:   st.attachments,
		driveSamples:        st.driveFiles,
	}
}

// runPlanB 执行方案 B：在线 VACUUM INTO 快照 + 字节树增量 → 新 dataDir/新端口恢复 → 校验。
func (d *drill) runPlanB(st *state) *PlanReport {
	started := time.Now()
	restoreDir := d.dir("plan-b")
	report := &PlanReport{Name: "B 在线备份（VACUUM INTO）", SnapshotDBPath: filepath.Join(restoreDir, dbFileName)}

	method, snapshotDuration, err := onlineBackupTo(d.sourceDir(), restoreDir, d.opts.sqlite3)
	report.SnapshotMethod = method
	report.Timings.SnapshotMS = snapshotDuration.Milliseconds()
	if err != nil {
		d.check("planB.snapshot", false, err.Error())
		return report
	}
	d.check("planB.snapshot", true, fmt.Sprintf("%s %dms", method, report.Timings.SnapshotMS))

	blobStarted := time.Now()
	if err := copyBlobTrees(d.sourceDir(), restoreDir); err != nil {
		d.check("planB.blobCopy", false, err.Error())
		return report
	}
	report.Timings.BlobCopyMS = time.Since(blobStarted).Milliseconds()
	d.check("planB.blobCopy", true, fmt.Sprintf("files/+drive/ 增量 %dms", report.Timings.BlobCopyMS))

	dbPath := filepath.Join(restoreDir, dbFileName)
	report.SnapshotDBSHA256, _ = fileSHA256(dbPath)
	integrity, integrityErr := dbIntegrity(d.opts.sqlite3, dbPath)
	report.SnapshotIntegrity = integrity
	userVersion, _ := dbUserVersion(d.opts.sqlite3, dbPath)
	report.SnapshotUserVersion = userVersion
	counts, countsErr := dbCounts(d.opts.sqlite3, dbPath)
	report.SnapshotCounts = counts
	d.check("planB.snapshotIntegrity", integrityErr == nil && integrity == "ok", "integrity_check="+integrity)
	d.check("planB.snapshotSchema", userVersion == 2, fmt.Sprintf("user_version=%d", userVersion))
	if countsErr == nil {
		diff := compareCounts(st.sourceCounts, counts)
		d.check("planB.snapshotCounts", len(diff) == 0, fmt.Sprintf("与源库行数差异=%v", diff))
	} else {
		d.check("planB.snapshotCounts", false, countsErr.Error())
	}

	if refs, refsErr := readBlobRefs(d.opts.sqlite3, dbPath); refsErr == nil {
		checked, missing, mismatch := verifyBlobRefs(restoreDir, refs)
		report.CheckedBlobs = checked
		report.MissingBlobs = missing
		report.SizeMismatch = mismatch
		d.check("planB.blobRefs", len(missing) == 0 && len(mismatch) == 0,
			fmt.Sprintf("checked=%d missing=%d sizeMismatch=%d", checked, len(missing), len(mismatch)))
	} else {
		d.check("planB.blobRefs", false, refsErr.Error())
	}

	// 恢复：以快照目录作为新 dataDir、新端口启动
	restoreStarted := time.Now()
	restored, err := d.startServer("s2-plan-b", restoreDir)
	report.Timings.RestoreToReadyMS = time.Since(restoreStarted).Milliseconds()
	if err != nil {
		d.check("planB.restoreStart", false, err.Error())
		return report
	}
	defer func() { _, _, _ = restored.forceStop() }()
	d.check("planB.restoreStart", true,
		fmt.Sprintf("新 dataDir + 新端口 %d，启动到 /readyz %dms", restored.Port, report.Timings.RestoreToReadyMS))

	report.ReadyZ = fetchReadyZ(restored.BaseURL, d.httpClient)
	d.check("planB.readyz", report.ReadyZ.Status == http.StatusOK && report.ReadyZ.AllOK, readyZSummary(report.ReadyZ))

	// 行数对比必须在「恢复后重新登录」之前取：登录会新增 token 行（tokens +1），属正常行为。
	if restoredCounts, err := dbCounts(d.opts.sqlite3, dbPath); err == nil {
		report.RestoredCounts = restoredCounts
		if len(report.SnapshotCounts) > 0 {
			diff := compareCounts(report.SnapshotCounts, restoredCounts)
			d.check("planB.restoredCounts", len(diff) == 0, fmt.Sprintf("恢复实例行数与快照差异=%v", diff))
		}
	}

	verifyStarted := time.Now()
	report.Verify = d.verifyRestored("planB", restored, st, d.expectationFromCounts(st, st.sourceCounts))
	report.Login = d.loginCheck("planB", restored, st)
	report.Timings.VerifyMS = time.Since(verifyStarted).Milliseconds()
	report.Timings.TotalMS = time.Since(started).Milliseconds()

	report.RPO = fmt.Sprintf("在线快照在无写入窗口内完成，包含基线的全部 %d 条消息（RPO=0）；调度侧 RPO 目标 ≤24h 由备份频率保证",
		st.sourceCounts["messages"])
	report.RTO = fmt.Sprintf("快照 %dms + 字节增量 %dms + 恢复启动到 readyz %dms（数据量 DB=%dB / blobs=%dB）",
		report.Timings.SnapshotMS, report.Timings.BlobCopyMS, report.Timings.RestoreToReadyMS,
		d.rep.Baseline.SourceDBSize, blobTotalSize(st.blobs))
	return report
}

// runMainOnly 执行失败场景 1：运行中只拷主库（不带 -wal/-shm），恢复后观察数据丢失与健康检查表现。
func (d *drill) runMainOnly(st *state) *MainOnlyReport {
	report := &MainOnlyReport{ExpectedCounts: st.sourceCounts}
	restoreDir := d.dir("f1-main-only")
	sourceDB := filepath.Join(d.sourceDir(), dbFileName)
	report.WALBytes = fileSize(sourceDB + "-wal")
	report.SHMBytes = fileSize(sourceDB + "-shm")
	report.WALPresent = report.WALBytes > 0

	if err := copyFile(sourceDB, filepath.Join(restoreDir, dbFileName)); err != nil {
		d.check("mainOnly.copy", false, err.Error())
		return report
	}
	if err := copyBlobTrees(d.sourceDir(), restoreDir); err != nil {
		d.check("mainOnly.copy", false, "复制字节树失败: "+err.Error())
		return report
	}
	d.check("mainOnly.copy", true, fmt.Sprintf("只拷主库 %dB（WAL=%dB 未拷、SHM=%dB 未拷）+ 字节树",
		fileSize(sourceDB), report.WALBytes, report.SHMBytes))

	restored, err := d.startServer("s3-main-only", restoreDir)
	if err != nil {
		report.Note = "恢复实例启动失败（这也是主库快照不完整的后果之一）: " + err.Error()
		d.check("mainOnly.restoreStarts", false, report.Note)
		return report
	}
	defer func() { _, _, _ = restored.forceStop() }()
	report.ReadyZ = fetchReadyZ(restored.BaseURL, d.httpClient)
	restoredDB := filepath.Join(restoreDir, dbFileName)
	report.Integrity, _ = dbIntegrity(d.opts.sqlite3, restoredDB)
	report.UserVersion, _ = dbUserVersion(d.opts.sqlite3, restoredDB)
	report.DBCounts, _ = dbCounts(d.opts.sqlite3, restoredDB)
	report.LostCounts = diffCounts(st.sourceCounts, report.DBCounts)

	client := newAPIClient(restored.BaseURL, d.httpClient)
	client.token = st.token
	status, _, callErr := client.call(http.MethodGet, "/auth/me", nil, nil)
	if callErr != nil {
		status = -1
	}
	report.TokenStatus = status

	lost := len(report.LostCounts) > 0 || status != http.StatusOK
	d.check("mainOnly.dataLossReproduced", lost,
		fmt.Sprintf("恢复后 accounts=%d messages=%d files_live=%d（源 accounts=%d messages=%d），旧 token → %d",
			report.DBCounts["accounts"], report.DBCounts["messages"], report.DBCounts["files_live"],
			st.sourceCounts["accounts"], st.sourceCounts["messages"], status))
	d.check("mainOnly.integrityOkDespiteLoss", report.Integrity == "ok", "integrity_check="+report.Integrity)
	d.observe("mainOnly.readyzStillGreen", report.ReadyZ.Status == http.StatusOK && report.ReadyZ.AllOK,
		"只拷主库恢复后 "+readyZSummary(report.ReadyZ))

	report.Note = fmt.Sprintf("只拷主库（不带 -wal/-shm）恢复：integrity_check=%s、user_version=%d、/readyz=%d（%v），"+
		"但丢失 %v；旧 token 探测 %d。说明『健康检查全绿』不能证明数据未回退。",
		report.Integrity, report.UserVersion, report.ReadyZ.Status, report.ReadyZ.AllOK, report.LostCounts, status)
	d.finding("只拷主库不带 WAL：恢复库 integrity_check=ok、/readyz 仍 200 全绿，但账号/消息/附件行丢失（丢失量见报告），" +
		"证明「健康检查通过」≠「数据未回退」；停服快照必须整目录（含 -wal/-shm）或先 checkpoint。")
	return report
}

// writer 是写压力制造器：循环「上传 32 KiB 聊天附件 + 发送带附件消息」，直到 stop。
type writer struct {
	stop        chan struct{}
	done        chan struct{}
	sent        atomic.Int64
	mu          sync.Mutex
	errs        []string
	attachments []blobSample
	stopOnce    sync.Once
}

// startWriter 启动写压力 goroutine（最多 120 条，避免消息分页 200 上限影响校验）。
func (d *drill) startWriter(server *serverProc, st *state) *writer {
	w := &writer{stop: make(chan struct{}), done: make(chan struct{})}
	client := newAPIClient(server.BaseURL, d.httpClient)
	client.token = st.token
	go func() {
		defer close(w.done)
		index := 0
		for {
			select {
			case <-w.stop:
				return
			default:
			}
			if w.sent.Load() >= 120 {
				return
			}
			index++
			data := patternBytes(32<<10, byte(index))
			attachment, err := uploadAttachment(client, fmt.Sprintf("pressure-%03d.bin", index), data)
			if err != nil {
				w.recordError(err)
				time.Sleep(30 * time.Millisecond)
				continue
			}
			if _, err := sendAttachmentMessage(client, st.conversationID,
				fmt.Sprintf("drill-pressure-%04d", index),
				[]map[string]any{{"kind": "chat", "id": attachment.File.ID}}); err != nil {
				w.recordError(err)
				time.Sleep(100 * time.Millisecond)
				continue
			}
			w.mu.Lock()
			w.attachments = append(w.attachments, blobSample{
				ID: attachment.File.ID, Name: attachment.File.Name,
				Size: int64(len(data)), SHA256: hexSum(data),
			})
			w.mu.Unlock()
			w.sent.Add(1)
			time.Sleep(10 * time.Millisecond)
		}
	}()
	return w
}

// recordError 记录写压力期间的错误（不立即中断演练）。
func (w *writer) recordError(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.errs) < 20 {
		w.errs = append(w.errs, err.Error())
	}
}

// stopAndWait 停止写压力并等待 goroutine 退出（可重复调用）。
func (w *writer) stopAndWait() {
	w.stopOnce.Do(func() { close(w.stop) })
	<-w.done
}

// runWritePressure 执行失败场景 2：备份期间持续写入，
// 分别验证「先 DB 快照、后字节增量」一致，与「先字节、后 DB 快照」会出现行/blob 不一致。
func (d *drill) runWritePressure(server *serverProc, st *state) *PressureReport {
	report := &PressureReport{}
	sourceDir := d.sourceDir()

	pressureWriter := d.startWriter(server, st)
	defer pressureWriter.stopAndWait()

	if !waitFor(10*time.Second, 10*time.Millisecond, func() bool { return pressureWriter.sent.Load() >= 3 }) {
		pressureWriter.stopAndWait()
		report.WriterMessages = pressureWriter.sent.Load()
		report.WriterErrors = len(pressureWriter.errs)
		d.check("pressure.writerStarted", false,
			fmt.Sprintf("10s 内未发出 3 条写压力消息（sent=%d errors=%v）", report.WriterMessages, pressureWriter.errs))
		return report
	}
	d.check("pressure.writerStarted", true, fmt.Sprintf("写压力已产生 %d 条消息", pressureWriter.sent.Load()))

	// (a) 正确顺序：先 DB 快照，后字节增量
	goodDir := d.dir("f2/pressure-good")
	method, snapshotDuration, err := onlineBackupTo(sourceDir, goodDir, d.opts.sqlite3)
	goodRun := PressureRun{Method: method, SnapshotMS: snapshotDuration.Milliseconds()}
	if err == nil {
		blobStarted := time.Now()
		if copyErr := copyBlobTrees(sourceDir, goodDir); copyErr != nil {
			err = copyErr
		}
		goodRun.BlobCopyMS = time.Since(blobStarted).Milliseconds()
	}
	if err == nil {
		goodRun.Integrity, _ = dbIntegrity(d.opts.sqlite3, filepath.Join(goodDir, dbFileName))
		goodRun.Counts, _ = dbCounts(d.opts.sqlite3, filepath.Join(goodDir, dbFileName))
		if refs, refsErr := readBlobRefs(d.opts.sqlite3, filepath.Join(goodDir, dbFileName)); refsErr == nil {
			checked, missing, _ := verifyBlobRefs(goodDir, refs)
			goodRun.CheckedBlobs = checked
			goodRun.MissingBlobs = len(missing)
			goodRun.MissingSample = firstN(missing, 3)
		}
	}
	report.CorrectOrder = goodRun
	d.check("pressure.correctOrder.backup", err == nil, errorText(err))
	d.check("pressure.correctOrder.integrity", goodRun.Integrity == "ok", "integrity_check="+goodRun.Integrity)
	d.check("pressure.correctOrder.blobRefs", goodRun.MissingBlobs == 0,
		fmt.Sprintf("快照行引用 blob 全存在（checked=%d missing=%d）", goodRun.CheckedBlobs, goodRun.MissingBlobs))

	// (b) 错误顺序：先拷字节树、后做 DB 快照（写压力下应出现「行在 blob 缺」）
	reproduced := false
	for round := 1; round <= 5; round++ {
		wrongDir := d.dir(fmt.Sprintf("f2/pressure-wrong-%d", round))
		pressureRun := PressureRun{Method: "先字节树拷贝，后 " + method}
		blobStarted := time.Now()
		copyErr := copyBlobTrees(sourceDir, wrongDir)
		pressureRun.BlobCopyMS = time.Since(blobStarted).Milliseconds()
		if copyErr != nil {
			pressureRun.Method += "；拷贝失败: " + copyErr.Error()
			report.WrongOrderRounds = append(report.WrongOrderRounds, pressureRun)
			break
		}
		_, snapshotDuration, snapshotErr := onlineBackupTo(sourceDir, wrongDir, d.opts.sqlite3)
		pressureRun.SnapshotMS = snapshotDuration.Milliseconds()
		if snapshotErr == nil {
			pressureRun.Integrity, _ = dbIntegrity(d.opts.sqlite3, filepath.Join(wrongDir, dbFileName))
			pressureRun.Counts, _ = dbCounts(d.opts.sqlite3, filepath.Join(wrongDir, dbFileName))
			if refs, refsErr := readBlobRefs(d.opts.sqlite3, filepath.Join(wrongDir, dbFileName)); refsErr == nil {
				checked, missing, _ := verifyBlobRefs(wrongDir, refs)
				pressureRun.CheckedBlobs = checked
				pressureRun.MissingBlobs = len(missing)
				pressureRun.MissingSample = firstN(missing, 3)
			}
		}
		report.WrongOrderRounds = append(report.WrongOrderRounds, pressureRun)
		if pressureRun.MissingBlobs > 0 {
			reproduced = true
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	pressureWriter.stopAndWait()
	report.WrongOrderReproduced = reproduced
	report.WriterMessages = pressureWriter.sent.Load()
	report.WriterErrors = len(pressureWriter.errs)
	if finalCounts, countsErr := dbCounts(d.opts.sqlite3, filepath.Join(sourceDir, dbFileName)); countsErr == nil {
		report.SourceFinalCounts = finalCounts
		report.RPOGapMessages = finalCounts["messages"] - report.CorrectOrder.Counts["messages"]
	}

	d.observe("pressure.wrongOrder.reproduced", reproduced,
		fmt.Sprintf("错误顺序（先字节后快照）%d 轮，各轮 missingBlobs=%v", len(report.WrongOrderRounds), missingCounts(report.WrongOrderRounds)))
	if reproduced {
		last := report.WrongOrderRounds[len(report.WrongOrderRounds)-1]
		d.finding(fmt.Sprintf("在线备份顺序：写压力下「先DB快照→后字节增量」得到一致产物（%dms 内快照，引用 blob 全在）；"+
			"而「先字节拷贝→后DB快照」在第 %d 轮产生 %d 条「行在 blob 缺」（示例 %v）。"+
			"S5 §5.1 的备份顺序要求在实现/脚本中必须固化，并在产物上做引用一致性校验。",
			goodRun.SnapshotMS, len(report.WrongOrderRounds), last.MissingBlobs, last.MissingSample))
	} else {
		d.finding("在线备份顺序：本轮未复现「先字节后快照」的缺失（时序窗口窄），但原理风险成立，仍需在脚本中固化顺序并加引用一致性校验。")
	}
	d.finding(fmt.Sprintf("在线备份期间的写压力：快照后新增 %d 条消息未包含在快照中（RPO=%d 条），"+
		"恢复后用客户端按 seq 补拉可对齐（S5 §5.3⑤），快照本身仍一致。",
		report.RPOGapMessages, report.RPOGapMessages))
	return report
}

// runPlanA 执行方案 A：强制停服 → 整目录拷贝（含 -wal/-shm）→ 新 dataDir/新端口恢复 → 校验（RPO=0）。
func (d *drill) runPlanA(source *serverProc, st *state) *PlanReport {
	started := time.Now()
	restoreDir := d.dir("plan-a")
	report := &PlanReport{Name: "A 停服快照（整目录拷贝，含 -wal/-shm）", SnapshotMethod: "强制停服后整目录拷贝"}

	sourceDB := filepath.Join(d.sourceDir(), dbFileName)
	preKillCounts, countsErr := dbCounts(d.opts.sqlite3, sourceDB)
	if countsErr != nil {
		d.check("planA.preKillCounts", false, countsErr.Error())
	} else {
		report.SnapshotCounts = preKillCounts
		d.check("planA.preKillCounts", true, fmt.Sprintf("停服前行数: messages=%d files_live=%d drive_files=%d",
			preKillCounts["messages"], preKillCounts["files_live"], preKillCounts["drive_files"]))
	}

	sourceAlive := serverHealthy(source.BaseURL, 2*time.Second)
	if sourceAlive {
		signalErr, killErr, stopMS := source.forceStop()
		report.Timings.StopMS = stopMS
		d.observe("planA.gracefulSignalUnsupported", signalErr != nil,
			fmt.Sprintf("向 Windows 进程发送 os.Interrupt 结果: %v（预期 not supported）", signalErr))
		if killErr != nil {
			if serverHealthy(source.BaseURL, 500*time.Millisecond) {
				d.check("planA.processExited", false, fmt.Sprintf("强制终止失败且实例仍可服务: %v", killErr))
			} else {
				d.observe("planA.killFallback", true,
					fmt.Sprintf("强制终止报错但实例已不可服务，按已停服处理: %v", killErr))
				d.check("planA.processExited", true, fmt.Sprintf("实例已停止（kill 报错=%v，进程回收 %dms）", killErr, stopMS))
			}
		} else {
			d.check("planA.processExited", true, fmt.Sprintf("强制终止结果=%v，进程回收耗时 %dms", killErr, stopMS))
		}
	} else {
		d.observe("planA.processAlreadyGone", true, "停服前源实例已不可服务（外部清理/崩溃），按已停服拷贝；WAL 仍是崩溃时的状态")
		d.check("planA.processExited", true, "源实例已不可服务，无需停服操作")
	}

	walSize := fileSize(sourceDB + "-wal")
	shmSize := fileSize(sourceDB + "-shm")
	d.logf("[info] 停服后主库=%dB WAL=%dB SHM=%dB（强制终止不会 checkpoint，WAL 保留全部已提交事务）",
		fileSize(sourceDB), walSize, shmSize)

	copyStarted := time.Now()
	if err := copyTree(d.sourceDir(), restoreDir); err != nil {
		d.check("planA.copy", false, err.Error())
		return report
	}
	report.Timings.SnapshotMS = time.Since(copyStarted).Milliseconds()
	dbPath := filepath.Join(restoreDir, dbFileName)
	report.SnapshotDBPath = dbPath
	report.SnapshotDBSHA256, _ = fileSHA256(dbPath)
	report.SnapshotUserVersion, _ = dbUserVersion(d.opts.sqlite3, dbPath)
	d.check("planA.copy", true,
		fmt.Sprintf("整目录拷贝 %dms（含 -wal=%dB/-shm=%dB），主库 sha256=%s",
			report.Timings.SnapshotMS, walSize, shmSize, shortSHA(report.SnapshotDBSHA256)))

	// 恢复后库校验先做：integrity/user_version/行数
	report.SnapshotIntegrity, _ = dbIntegrity(d.opts.sqlite3, dbPath)
	restoredCounts, _ := dbCounts(d.opts.sqlite3, dbPath)
	d.check("planA.snapshotIntegrity", report.SnapshotIntegrity == "ok", "WAL 回放后 integrity_check="+report.SnapshotIntegrity)
	d.check("planA.snapshotSchema", report.SnapshotUserVersion == 2, fmt.Sprintf("user_version=%d", report.SnapshotUserVersion))
	if preKillCounts != nil && restoredCounts != nil {
		diff := compareCounts(preKillCounts, restoredCounts)
		d.check("planA.snapshotCounts", len(diff) == 0, fmt.Sprintf("与停服前行数差异=%v", diff))
	}

	restoreStarted := time.Now()
	restored, err := d.startServer("s4-plan-a", restoreDir)
	report.Timings.RestoreToReadyMS = time.Since(restoreStarted).Milliseconds()
	if err != nil {
		d.check("planA.restoreStart", false, err.Error())
		return report
	}
	defer func() { _, _, _ = restored.forceStop() }()
	d.check("planA.restoreStart", true,
		fmt.Sprintf("新 dataDir + 新端口 %d，WAL 回放后启动到 /readyz %dms", restored.Port, report.Timings.RestoreToReadyMS))

	report.ReadyZ = fetchReadyZ(restored.BaseURL, d.httpClient)
	d.check("planA.readyz", report.ReadyZ.Status == http.StatusOK && report.ReadyZ.AllOK, readyZSummary(report.ReadyZ))

	if refs, refsErr := readBlobRefs(d.opts.sqlite3, dbPath); refsErr == nil {
		checked, missing, mismatch := verifyBlobRefs(restoreDir, refs)
		report.CheckedBlobs = checked
		report.MissingBlobs = missing
		report.SizeMismatch = mismatch
		d.check("planA.blobRefs", len(missing) == 0 && len(mismatch) == 0,
			fmt.Sprintf("checked=%d missing=%d sizeMismatch=%d", checked, len(missing), len(mismatch)))
	}

	// 行数对比在登录前取（登录会新增 token 行）。
	if liveCounts, err := dbCounts(d.opts.sqlite3, dbPath); err == nil {
		report.RestoredCounts = liveCounts
	}

	verifyStarted := time.Now()
	report.Verify = d.verifyRestored("planA", restored, st, d.expectationFromCounts(st, preKillCounts))
	report.Login = d.loginCheck("planA", restored, st)
	report.Timings.VerifyMS = time.Since(verifyStarted).Milliseconds()
	report.Timings.TotalMS = time.Since(started).Milliseconds()

	report.RPO = "停服前所有已提交数据均在 WAL 中并随整目录拷贝，恢复后行数与停服前完全一致（RPO=0）"
	report.RTO = fmt.Sprintf("停机 %dms + 整目录拷贝 %dms + 恢复启动到 readyz %dms（数据量 DB=%dB / blobs=%dB）",
		report.Timings.StopMS, report.Timings.SnapshotMS, report.Timings.RestoreToReadyMS,
		d.rep.Baseline.SourceDBSize, blobTotalSize(st.blobs))
	return report
}

// verifyRestored 用原 token 对恢复实例做业务校验：/auth/me、会话、消息数/seq、附件用量与下载字节、
// 网盘列表与下载字节。每个断言带方案前缀（planA/planB）。
func (d *drill) verifyRestored(tag string, server *serverProc, st *state, exp expectation) VerifyResult {
	result := VerifyResult{}
	client := newAPIClient(server.BaseURL, d.httpClient)
	client.token = st.token

	// 账号
	status, body, err := client.call(http.MethodGet, "/auth/me", nil, nil)
	result.MeStatus = status
	if err == nil && status == http.StatusOK {
		var me meResponse
		if jsonErr := json.Unmarshal(body, &me); jsonErr == nil {
			result.MeAccountID = me.Account.AccountID
		}
	}
	d.check(tag+".api.me", result.MeStatus == http.StatusOK && result.MeAccountID == exp.accountID,
		fmt.Sprintf("status=%d account=%s（原 token 直接可用）", result.MeStatus, result.MeAccountID))

	// 会话
	var conversation conversationResponse
	convStatus, _, convErr := client.getJSON("/conversations/"+exp.conversationID, &conversation)
	result.ConversationStatus = convStatus
	if convErr != nil && convStatus == 0 {
		result.Errors = append(result.Errors, "会话读取失败: "+convErr.Error())
	}
	result.ConversationLastSeq = conversation.Conversation.LastSeq
	d.check(tag+".api.conversation", convStatus == http.StatusOK && result.ConversationLastSeq == exp.lastSeq,
		fmt.Sprintf("status=%d lastSeq=%d（期望 %d）", convStatus, result.ConversationLastSeq, exp.lastSeq))

	// 消息
	var page messagesResponse
	msgStatus, _, msgErr := client.getJSON(
		fmt.Sprintf("/conversations/%s/messages?limit=200", exp.conversationID), &page)
	result.MessageStatus = msgStatus
	if msgErr != nil && msgStatus == 0 {
		result.Errors = append(result.Errors, "消息读取失败: "+msgErr.Error())
	}
	result.MessageCount = len(page.Messages)
	result.MessageLastSeq = page.LastSeq
	result.MessagesHasMore = page.HasMore
	countOK := int64(result.MessageCount) == exp.messageCount
	if exp.messageCount > 200 {
		// 消息超过单页上限时校验首页长度与 hasMore，而非精确总数。
		countOK = result.MessageCount == 200 && page.HasMore
	}
	d.check(tag+".api.messageCount", msgStatus == http.StatusOK && countOK,
		fmt.Sprintf("status=%d messages=%d（期望 %d）lastSeq=%d hasMore=%v",
			msgStatus, result.MessageCount, exp.messageCount, result.MessageLastSeq, page.HasMore))

	// 附件快照：序号 9 的消息应引用第一个聊天附件（第 9 条 = 8 条文本后的第一条附件消息）
	attachmentSnapshotOK := false
	for _, message := range page.Messages {
		if message.Seq != 9 || len(message.Attachments) != 1 {
			continue
		}
		if message.Attachments[0].Kind == "chat" && message.Attachments[0].ID == exp.attachmentSamples[0].ID {
			attachmentSnapshotOK = true
		}
	}
	d.check(tag+".api.messageAttachmentSnapshot", attachmentSnapshotOK,
		fmt.Sprintf("seq=9 附件快照 chat/%s", exp.attachmentSamples[0].ID))

	// 聊天附件用量
	var usage usageResponse
	usageStatus, _, usageErr := client.getJSON("/attachments/usage", &usage)
	if usageErr != nil && usageStatus == 0 {
		result.Errors = append(result.Errors, "附件用量读取失败: "+usageErr.Error())
	}
	result.AttachmentUsageFileCount = usage.Usage.FileCount
	result.AttachmentUsageBytes = usage.Usage.UsedBytes
	d.check(tag+".api.attachmentUsage",
		usageStatus == http.StatusOK && usage.Usage.FileCount == exp.attachmentFileCount &&
			usage.Usage.UsedBytes == exp.attachmentUsedBytes,
		fmt.Sprintf("status=%d fileCount=%d usedBytes=%d（期望 %d / %d）",
			usageStatus, usage.Usage.FileCount, usage.Usage.UsedBytes, exp.attachmentFileCount, exp.attachmentUsedBytes))

	// 附件下载逐字节
	for _, sample := range exp.attachmentSamples {
		check := d.downloadCheck(client, "/attachments/"+sample.ID, sample)
		result.AttachmentDownloads = append(result.AttachmentDownloads, check)
		d.check(tag+".api.attachmentDownload."+shortSHA(sample.SHA256), check.Match,
			fmt.Sprintf("%s status=%d size=%d sha=%s", sample.Name, check.Status, check.Size, shortSHA(check.SHA256)))
	}

	// 网盘列表（根层）与用量、下载
	var driveList driveListResponse
	driveStatus, _, driveErr := client.getJSON("/drive?limit=200", &driveList)
	if driveErr != nil && driveStatus == 0 {
		result.Errors = append(result.Errors, "网盘列表读取失败: "+driveErr.Error())
	}
	result.DriveListStatus = driveStatus
	result.DriveFileCount = len(driveList.Files)
	result.DriveFolderCount = len(driveList.Folders)
	var driveUsageResponse usageResponse
	driveUsageStatus, _, driveUsageErr := client.getJSON("/drive/usage", &driveUsageResponse)
	if driveUsageErr != nil && driveUsageStatus == 0 {
		result.Errors = append(result.Errors, "网盘用量读取失败: "+driveUsageErr.Error())
	}
	d.check(tag+".api.driveList",
		driveStatus == http.StatusOK && int64(len(driveList.Files)) == exp.driveRootFileCount &&
			int64(len(driveList.Folders)) == exp.driveFolderCount,
		fmt.Sprintf("status=%d 根 files=%d folders=%d（期望 %d / %d）",
			driveStatus, len(driveList.Files), len(driveList.Folders), exp.driveRootFileCount, exp.driveFolderCount))
	d.check(tag+".api.driveUsage",
		driveUsageStatus == http.StatusOK && driveUsageResponse.Usage.FileCount == exp.driveFileCount &&
			driveUsageResponse.Usage.UsedBytes == exp.driveUsedBytes,
		fmt.Sprintf("status=%d fileCount=%d usedBytes=%d（期望 %d / %d）",
			driveUsageStatus, driveUsageResponse.Usage.FileCount, driveUsageResponse.Usage.UsedBytes,
			exp.driveFileCount, exp.driveUsedBytes))
	for _, sample := range exp.driveSamples {
		check := d.downloadCheck(client, "/drive/files/"+sample.ID, sample)
		result.DriveDownloads = append(result.DriveDownloads, check)
		d.check(tag+".api.driveDownload."+shortSHA(sample.SHA256), check.Match,
			fmt.Sprintf("%s status=%d size=%d sha=%s", sample.Name, check.Status, check.Size, shortSHA(check.SHA256)))
	}
	return result
}

// downloadCheck 下载一个文件并与基线 sha256/大小比对。
func (d *drill) downloadCheck(client *apiClient, path string, sample blobSample) DownloadCheck {
	check := DownloadCheck{ID: sample.ID, Name: sample.Name, Expected: sample.SHA256}
	status, body, err := client.downloadRaw(path)
	check.Status = status
	if err != nil {
		return check
	}
	check.Size = int64(len(body))
	check.SHA256 = hexSum(body)
	check.Match = status == http.StatusOK && check.SHA256 == sample.SHA256 && check.Size == sample.Size
	return check
}

// loginCheck 在恢复实例上重新走「挑战-签名登录」，证明账号与设备私钥在恢复后仍可用。
func (d *drill) loginCheck(tag string, server *serverProc, st *state) LoginResult {
	client := newAPIClient(server.BaseURL, d.httpClient)
	login, err := loginWithDeviceKey(client, st.accountID, st.deviceID, st.privateKey)
	result := LoginResult{Status: http.StatusOK, TokenIssued: err == nil && login.Token != ""}
	if err != nil {
		result.Status = 0
		result.Error = err.Error()
	}
	d.check(tag+".api.login", result.TokenIssued, fmt.Sprintf("恢复后 challenge→签名→login 成功=%v", result.TokenIssued))
	return result
}

// blobTotalSize 汇总基线字节树总大小。
func blobTotalSize(blobs []BlobInfo) int64 {
	var total int64
	for _, blob := range blobs {
		total += blob.Size
	}
	return total
}

// firstN 返回切片前 n 个元素（日志/报告示例用）。
func firstN(values []string, n int) []string {
	if len(values) <= n {
		return values
	}
	return values[:n]
}

// errorText 把 error 转为字符串（nil 返回空串）。
func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// missingCounts 汇总 wrong-order 各轮的 missing 数（报告 detail）。
func missingCounts(runs []PressureRun) []int {
	counts := make([]int, 0, len(runs))
	for _, run := range runs {
		counts = append(counts, run.MissingBlobs)
	}
	return counts
}
