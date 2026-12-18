// Command backup-drill 是 P1 Batch 3 备份/恢复演练的执行器（S5 §5 不变式验证）。
//
// 用法：见同目录 README.md 与上级 run-drill.ps1（由 ps1 设置 Go 工具链/缓存环境后调用）。
//
// 演练内容（全部使用现有 v0.2.0-p1-batch2 二进制 + 临时 dataDir/端口，不碰业务代码与正式数据）：
//  1. 启动临时 pod-server → 通过 HTTP 造数（注册/登录/dm_agent 会话/消息/附件上传/网盘上传）；
//  2. 方案 B：运行中调用 store.BackupTo（VACUUM INTO）生成一致性库快照 + 追加字节树（先 DB 后 blob），
//     恢复成新 dataDir 并在新端口启动，校验账号/会话/消息/附件下载字节/网盘文件；
//  3. 方案 A：强制停服后整目录拷贝（含 -wal/-shm），恢复成新 dataDir 启动并校验（RPO=0）；
//  4. 失败场景：只拷主库不带 WAL、备份期间写压力（正确/错误顺序各测一次）；
//  5. 记录 RPO/RTO 粗测、/readyz 七项、PRAGMA integrity_check、行数、字节 sha256。
//
// 输出：控制台进度 + 结束时打印 JSON 报告（同时写入 -summary 指定文件），临时目录默认清理。
package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

// 默认路径按 P1 计划 §2 的约定（工具链与产物都在固定位置）；ps1 会显式传参覆盖。
const (
	defaultServerExe = `builds\v0.2.0-p1-batch2\pod-server.exe`
	defaultSqlite3   = `D:\Tool\android-sdk\platform-tools\sqlite3.exe`
)

// options 是命令行参数。
type options struct {
	// serverExe 是被演练的 pod-server.exe（现有 Batch 2 产物，只读使用）。
	serverExe string
	// sqlite3 是独立校验用的 sqlite3 CLI（3.53.x；与 Go 驱动交叉验证）。
	sqlite3 string
	// workRoot 是本次演练临时根目录的父目录（每个 run 建独立子目录）。
	workRoot string
	// summaryPath 是 JSON 报告落盘路径（可选；为空时不写文件）。
	summaryPath string
	// keep 保留临时目录（排障用）。
	keep bool
	// readyTimeout 是临时服务启动后等待 /readyz 的上限。
	readyTimeout time.Duration
}

// main 是进程入口：只做 flag 解析与退出码收敛。
func main() {
	os.Exit(run(os.Args[1:]))
}

// run 返回进程退出码：0 = 全部必需断言通过，1 = 有必需断言失败/执行错误，2 = 用法错误。
func run(args []string) int {
	opts, err := parseOptions(args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(os.Stderr, "backup-drill: %v\n", err)
		return 2
	}

	drillID := time.Now().Format("20060102-150405")
	root := filepath.Join(opts.workRoot, "run-"+drillID)
	if err := os.RemoveAll(root); err != nil {
		fmt.Fprintf(os.Stderr, "backup-drill: 清理旧临时目录失败: %v\n", err)
		return 1
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		fmt.Fprintf(os.Stderr, "backup-drill: 创建临时目录失败: %v\n", err)
		return 1
	}

	logFile, err := os.Create(filepath.Join(root, "drill.log"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "backup-drill: 创建日志文件失败: %v\n", err)
		return 1
	}
	defer func() { _ = logFile.Close() }()

	drill, drillErr := newDrill(opts, root, drillID, logFile)
	if drillErr != nil {
		fmt.Fprintf(os.Stderr, "backup-drill: 初始化失败: %v\n", drillErr)
		return 1
	}
	if executeErr := drill.execute(); executeErr != nil {
		drill.logf("[error] 演练中断: %v", executeErr)
		drill.rep.Errors = append(drill.rep.Errors, executeErr.Error())
		drill.rep.Failed = true
	}
	drill.rep.finalize()

	summaryJSON, err := json.MarshalIndent(drill.rep, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "backup-drill: 序列化报告失败: %v\n", err)
		return 1
	}
	if opts.summaryPath != "" {
		if err := os.MkdirAll(filepath.Dir(opts.summaryPath), 0o700); err != nil {
			drill.logf("[warn] 创建报告目录失败: %v", err)
		} else if err := os.WriteFile(opts.summaryPath, append(summaryJSON, '\n'), 0o600); err != nil {
			drill.logf("[warn] 写报告失败: %v", err)
		}
	}
	fmt.Println("---- BACKUP-DRILL SUMMARY JSON ----")
	fmt.Println(string(summaryJSON))
	fmt.Println("---- END SUMMARY JSON ----")

	// 先关闭日志文件再删临时目录：Windows 上打开中的文件无法删除（否则残留 drill.log）。
	_ = logFile.Close()
	if !opts.keep {
		// 临时数据（源 dataDir/备份/恢复目录/二进制副本）用完清理；summary 已在外层保留。
		if err := os.RemoveAll(root); err != nil {
			fmt.Fprintf(os.Stderr, "backup-drill: 清理临时目录失败（可手工删除 %s）: %v\n", root, err)
		}
	} else {
		fmt.Printf("backup-drill: 临时目录保留在 %s\n", root)
	}
	if !drill.rep.Passed {
		return 1
	}
	return 0
}

// parseOptions 解析并校验命令行参数。
func parseOptions(args []string) (options, error) {
	var opts options
	flags := flag.NewFlagSet("backup-drill", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	flags.StringVar(&opts.serverExe, "exe", defaultServerExe, "被演练的 pod-server.exe（现有 Batch 2 产物）")
	flags.StringVar(&opts.sqlite3, "sqlite3", defaultSqlite3, "独立校验用 sqlite3 CLI 路径")
	flags.StringVar(&opts.workRoot, "workdir", filepath.Join("..", "..", "tmp", "backup-drill", "runs"), "临时根目录的父目录")
	flags.StringVar(&opts.summaryPath, "summary", "", "JSON 报告输出路径（可选）")
	flags.BoolVar(&opts.keep, "keep", false, "保留临时目录")
	flags.DurationVar(&opts.readyTimeout, "ready-timeout", 20*time.Second, "等待临时服务 /readyz 的上限")
	flags.Usage = func() {
		fmt.Fprintf(flags.Output(), "用法: backup-drill [flags]\n\nflags:\n")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		return options{}, err
	}
	if flags.NArg() > 0 {
		return options{}, fmt.Errorf("不支持的参数: %v", flags.Args())
	}
	absExe, err := filepath.Abs(opts.serverExe)
	if err != nil {
		return options{}, err
	}
	opts.serverExe = absExe
	absSqlite, err := filepath.Abs(opts.sqlite3)
	if err != nil {
		return options{}, err
	}
	opts.sqlite3 = absSqlite
	absRoot, err := filepath.Abs(opts.workRoot)
	if err != nil {
		return options{}, err
	}
	opts.workRoot = absRoot
	if opts.summaryPath != "" {
		absSummary, err := filepath.Abs(opts.summaryPath)
		if err != nil {
			return options{}, err
		}
		opts.summaryPath = absSummary
	}
	if _, err := os.Stat(opts.serverExe); err != nil {
		return options{}, fmt.Errorf("server exe 不存在: %s: %w", opts.serverExe, err)
	}
	if _, err := os.Stat(opts.sqlite3); err != nil {
		return options{}, fmt.Errorf("sqlite3 不存在: %s: %w", opts.sqlite3, err)
	}
	if opts.readyTimeout <= 0 {
		return options{}, fmt.Errorf("-ready-timeout 必须为正数")
	}
	return opts, nil
}

// ---------------------------------------------------------------------------
// 报告结构（JSON 同时作为演练证据与报告素材）
// ---------------------------------------------------------------------------

// Report 是一次演练的完整结果。
type Report struct {
	DrillID     string          `json:"drillId"`
	GeneratedAt string          `json:"generatedAt"`
	Passed      bool            `json:"passed"`
	Failed      bool            `json:"failed,omitempty"`
	Environment Environment     `json:"environment"`
	Baseline    Baseline        `json:"baseline"`
	PlanB       *PlanReport     `json:"planB,omitempty"`
	PlanA       *PlanReport     `json:"planA,omitempty"`
	MainOnly    *MainOnlyReport `json:"mainOnlyCopy,omitempty"`
	Pressure    *PressureReport `json:"writePressure,omitempty"`
	Checks      []CheckResult   `json:"checks"`
	Findings    []string        `json:"findings"`
	Errors      []string        `json:"errors,omitempty"`
}

// Environment 记录演练所用工具与产物的可追溯信息。
type Environment struct {
	ServerExe        string `json:"serverExe"`
	ServerExeSHA256  string `json:"serverExeSha256"`
	ServerRuntimeExe string `json:"serverRuntimeExeCopy"`
	ServerVersion    string `json:"serverVersion"`
	ServerProtocol   int    `json:"serverProtocol"`
	Sqlite3Path      string `json:"sqlite3Path"`
	Sqlite3Version   string `json:"sqlite3Version"`
	GoVersion        string `json:"goVersion"`
	DrillConfigPath  string `json:"drillConfigPath"`
	DrillConfigJSON  string `json:"drillConfigJson"`
	WorkspaceCleanup bool   `json:"workspaceCleanup"`
}

// Baseline 是造数完成后的源数据基线（恢复后必须逐项一致）。
type Baseline struct {
	AccountID      string           `json:"accountId"`
	DeviceID       string           `json:"deviceId"`
	AgentID        string           `json:"agentId"`
	ConversationID string           `json:"conversationId"`
	DriveFolderID  string           `json:"driveFolderId"`
	MessageCount   int64            `json:"messageCount"`
	LastSeq        int64            `json:"lastSeq"`
	DBCounts       map[string]int64 `json:"dbCounts"`
	Blobs          []BlobInfo       `json:"blobs"`
	SourceDBSize   int64            `json:"sourceDbBytes"`
	SourceWALSize  int64            `json:"sourceWalBytes"`
	SourceSHMSize  int64            `json:"sourceShmBytes"`
	AttachmentIDs  []string         `json:"attachmentIds"`
	DriveFileIDs   []string         `json:"driveFileIds"`
}

// BlobInfo 是字节树中的一个文件（记录 sha256 用于恢复后逐字节比对）。
type BlobInfo struct {
	Kind    string `json:"kind"` // chat | drive
	ID      string `json:"id"`
	RelPath string `json:"relPath"`
	Size    int64  `json:"size"`
	SHA256  string `json:"sha256"`
}

// PlanReport 是方案 A（停服整目录）或方案 B（在线 VACUUM INTO）的一次恢复演练结果。
type PlanReport struct {
	Name                string           `json:"name"`
	SnapshotMethod      string           `json:"snapshotMethod"`
	Timings             Timings          `json:"timings"`
	SnapshotDBPath      string           `json:"snapshotDbPath"`
	SnapshotDBSHA256    string           `json:"snapshotDbSha256"`
	SnapshotIntegrity   string           `json:"snapshotIntegrityCheck"`
	SnapshotUserVersion int              `json:"snapshotUserVersion"`
	SnapshotCounts      map[string]int64 `json:"snapshotCounts"`
	RestoredCounts      map[string]int64 `json:"restoredCounts"`
	MissingBlobs        []string         `json:"missingBlobs,omitempty"`
	SizeMismatch        []string         `json:"sizeMismatchBlobs,omitempty"`
	CheckedBlobs        int              `json:"checkedBlobs"`
	ReadyZ              ReadyZ           `json:"readyz"`
	Verify              VerifyResult     `json:"verify"`
	Login               LoginResult      `json:"login"`
	RPO                 string           `json:"rpo"`
	RTO                 string           `json:"rto"`
}

// Timings 是粗测耗时（毫秒）。
type Timings struct {
	StopMS           int64 `json:"stopMs,omitempty"`
	SnapshotMS       int64 `json:"snapshotMs"` // 方案 B：VACUUM INTO；方案 A：整目录拷贝
	BlobCopyMS       int64 `json:"blobCopyMs,omitempty"`
	RestoreToReadyMS int64 `json:"restoreToReadyMs"`
	VerifyMS         int64 `json:"verifyMs"`
	TotalMS          int64 `json:"totalMs"`
}

// ReadyZ 是 /readyz 的原始结果。
type ReadyZ struct {
	Status int          `json:"status"`
	AllOK  bool         `json:"allOk"`
	Checks []ReadyCheck `json:"checks"`
	Raw    string       `json:"raw,omitempty"`
}

// ReadyCheck 是 /readyz checks[] 单项。
type ReadyCheck struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail,omitempty"`
}

// VerifyResult 是恢复后用 API/DB 做的业务可用性校验。
type VerifyResult struct {
	MeStatus                 int             `json:"meStatus"`
	MeAccountID              string          `json:"meAccountId"`
	ConversationStatus       int             `json:"conversationStatus"`
	ConversationLastSeq      int64           `json:"conversationLastSeq"`
	MessageStatus            int             `json:"messageStatus"`
	MessageCount             int             `json:"messageCount"`
	MessageLastSeq           int64           `json:"messageLastSeq"`
	MessagesHasMore          bool            `json:"messagesHasMore"`
	AttachmentUsageFileCount int64           `json:"attachmentUsageFileCount"`
	AttachmentUsageBytes     int64           `json:"attachmentUsageBytes"`
	AttachmentDownloads      []DownloadCheck `json:"attachmentDownloads"`
	DriveListStatus          int             `json:"driveListStatus"`
	DriveFileCount           int             `json:"driveFileCount"`
	DriveFolderCount         int             `json:"driveFolderCount"`
	DriveDownloads           []DownloadCheck `json:"driveDownloads"`
	Errors                   []string        `json:"errors,omitempty"`
}

// DownloadCheck 是一次下载字节比对。
type DownloadCheck struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Status   int    `json:"status"`
	Size     int64  `json:"size"`
	SHA256   string `json:"sha256"`
	Expected string `json:"expectedSha256"`
	Match    bool   `json:"match"`
}

// LoginResult 是恢复后重新走「挑战-签名」登录的结果。
type LoginResult struct {
	Status      int    `json:"status"`
	TokenIssued bool   `json:"tokenIssued"`
	Error       string `json:"error,omitempty"`
}

// MainOnlyReport 是「只拷主库不带 WAL」失败场景的结果。
type MainOnlyReport struct {
	WALPresent     bool             `json:"walPresent"`
	WALBytes       int64            `json:"walBytes"`
	SHMBytes       int64            `json:"shmBytes"`
	Integrity      string           `json:"integrityCheck"`
	UserVersion    int              `json:"userVersion"`
	ReadyZ         ReadyZ           `json:"readyz"`
	TokenStatus    int              `json:"tokenStatusAfterRestore"`
	DBCounts       map[string]int64 `json:"dbCountsAfterRestore"`
	ExpectedCounts map[string]int64 `json:"sourceCountsBeforeCopy"`
	LostCounts     map[string]int64 `json:"lostCounts"`
	Note           string           `json:"note"`
}

// PressureReport 是「备份期间写压力」场景的结果。
type PressureReport struct {
	WriterMessages       int64            `json:"writerMessagesSent"`
	WriterErrors         int              `json:"writerErrors"`
	CorrectOrder         PressureRun      `json:"correctOrder"`
	WrongOrderRounds     []PressureRun    `json:"wrongOrderRounds"`
	WrongOrderReproduced bool             `json:"wrongOrderReproduced"`
	SourceFinalCounts    map[string]int64 `json:"sourceFinalCounts"`
	RPOGapMessages       int64            `json:"rpoGapMessages"`
}

// PressureRun 是写压力下的一次备份产物校验。
type PressureRun struct {
	Method        string           `json:"method"`
	SnapshotMS    int64            `json:"snapshotMs"`
	BlobCopyMS    int64            `json:"blobCopyMs"`
	Counts        map[string]int64 `json:"counts"`
	Integrity     string           `json:"integrityCheck"`
	CheckedBlobs  int              `json:"checkedBlobs"`
	MissingBlobs  int              `json:"missingBlobs"`
	MissingSample []string         `json:"missingSample,omitempty"`
}

// CheckResult 是一条断言/观测记录（Required=false 的仅观测，不参与 Passed 判定）。
type CheckResult struct {
	Name     string `json:"name"`
	OK       bool   `json:"ok"`
	Required bool   `json:"required"`
	Detail   string `json:"detail,omitempty"`
}

// ---------------------------------------------------------------------------
// 报告/断言/日志助手
// ---------------------------------------------------------------------------

// finalize 汇总 Passed（仅 Required 断言参与；中断/执行错误一律 FAIL）。
func (r *Report) finalize() {
	r.Passed = !r.Failed
	for _, check := range r.Checks {
		if check.Required && !check.OK {
			r.Passed = false
		}
	}
}

// drill 是演练执行器：持有路径、日志与报告。
type drill struct {
	opts       options
	root       string
	logs       string
	out        *os.File
	rep        *Report
	httpClient *http.Client
	// runtimeExe 是被演练二进制的临时副本（唯一文件名，避免被其它并行任务按镜像名清理）。
	runtimeExe string
	// servers 记录本次演练启动过的全部实例（退出前统一回收，防残留）。
	servers []*serverProc
}

// newDrill 构造执行器并收集环境证据；同时把被演练二进制复制成唯一文件名的临时副本。
//
// 为什么要拷贝重命名：本机可能同时有其它 P1 Batch 3 任务在跑/pod-server 进程，按镜像名清理时
// 会误杀本演练的实例；副本名 pod-server-drill.exe 只由本演练使用（内容与原 exe 逐字节相同）。
func newDrill(opts options, root, drillID string, logFile *os.File) (*drill, error) {
	logs := filepath.Join(root, "logs")
	_ = os.MkdirAll(logs, 0o700)
	d := &drill{
		opts: opts,
		root: root,
		logs: logs,
		out:  logFile,
		rep: &Report{
			DrillID:     drillID,
			GeneratedAt: time.Now().Format(time.RFC3339),
			Checks:      []CheckResult{},
			Findings:    []string{},
		},
	}
	d.httpClient = newHTTPClient()
	d.rep.Environment = Environment{
		ServerExe:        opts.serverExe,
		Sqlite3Path:      opts.sqlite3,
		GoVersion:        runtime.Version(),
		WorkspaceCleanup: !opts.keep,
	}
	if sha, err := fileSHA256(opts.serverExe); err == nil {
		d.rep.Environment.ServerExeSHA256 = sha
	}
	if version, err := sqlite3Version(opts.sqlite3); err == nil {
		d.rep.Environment.Sqlite3Version = version
	}
	runtimeExe := filepath.Join(root, "bin", "pod-server-drill.exe")
	if err := os.MkdirAll(filepath.Dir(runtimeExe), 0o700); err != nil {
		return nil, err
	}
	if err := copyFile(opts.serverExe, runtimeExe); err != nil {
		return nil, fmt.Errorf("复制被演练二进制失败: %w", err)
	}
	copySHA, err := fileSHA256(runtimeExe)
	if err != nil {
		return nil, err
	}
	if d.rep.Environment.ServerExeSHA256 != "" && copySHA != d.rep.Environment.ServerExeSHA256 {
		return nil, fmt.Errorf("二进制副本 sha256 不一致: %s != %s", copySHA, d.rep.Environment.ServerExeSHA256)
	}
	d.runtimeExe = runtimeExe
	d.rep.Environment.ServerRuntimeExe = runtimeExe
	return d, nil
}

// logf 写一行到控制台与日志文件（同时落盘便于事后核对）。
func (d *drill) logf(format string, args ...any) {
	fmt.Fprintf(d.out, format+"\n", args...)
	fmt.Printf(format+"\n", args...)
}

// check 记录一条必需断言（失败会导致整体 FAIL）。
func (d *drill) check(name string, ok bool, detail string) {
	d.checkOptional(name, ok, true, detail)
}

// observe 记录一条仅观测项（如预期失败的复现结果），不影响整体判定。
func (d *drill) observe(name string, ok bool, detail string) {
	d.checkOptional(name, ok, false, detail)
}

// checkOptional 是断言/观测的统一落点。
func (d *drill) checkOptional(name string, ok, required bool, detail string) {
	d.rep.Checks = append(d.rep.Checks, CheckResult{Name: name, OK: ok, Required: required, Detail: detail})
	status := "PASS"
	if !ok {
		status = "FAIL"
	}
	if !required {
		status = "OBS " + status
	}
	if detail != "" {
		d.logf("[%s] %s — %s", status, name, detail)
		return
	}
	d.logf("[%s] %s", status, name)
}

// finding 记录一条发现/建议（写入报告 doc 的「发现的问题」素材）。
func (d *drill) finding(text string) {
	d.rep.Findings = append(d.rep.Findings, text)
	d.logf("[finding] %s", text)
}

// dir 返回本次演练用到的各目录（按需创建）。
func (d *drill) dir(name string) string {
	path := filepath.Join(d.root, name)
	_ = os.MkdirAll(path, 0o700)
	return path
}

// sourceDir 是造数用的源 dataDir。
func (d *drill) sourceDir() string { return d.dir("source") }

// cfgPath 是三个实例共用的演练配置（无状态、注册门禁 open）。
func (d *drill) cfgPath() string { return filepath.Join(d.root, "drill-config.json") }

// shortSHA 返回 sha256 前 12 位，用于日志。
func shortSHA(sha string) string {
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}

// hexSum 计算一段字节的 sha256 十六进制串（测试数据比对用）。
func hexSum(data []byte) string {
	sum := sha256Sum(data)
	return hex.EncodeToString(sum[:])
}
