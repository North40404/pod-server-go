// 本文件是演练用的临时服务进程管理：启动 pod-server.exe（新端口 + 新 dataDir）、等待 /readyz、
// 强制终止并收集证据。演练不修改服务端行为：只用现有 CLI flag（-config/-data-dir/-port）。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// serverProc 是一个临时 pod-server 实例。
type serverProc struct {
	// Tag 是实例标记（日志文件名/断言名用），如 s1-source。
	Tag string
	// Port 是监听端口（动态分配，避免与本机其它服务冲突）。
	Port int
	// DataDir 是实例 dataDir。
	DataDir string
	// BaseURL 是 http://127.0.0.1:<port>。
	BaseURL string
	// LogPath 是实例 stdout/stderr 合并日志（用于失败排障与证据）。
	LogPath string

	cmd     *exec.Cmd
	logFile *os.File
	// LastReadyZ 是最近一次 /readyz 的原始响应（等待成功后保留）。
	LastReadyZ []byte
	// exited 标记进程已被回收。
	exited bool
}

// freePort 申请一个空闲的本机端口（监听后立即释放，演练期间冲突概率极低）。
func freePort() (int, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("申请空闲端口失败: %w", err)
	}
	defer func() { _ = listener.Close() }()
	address, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		return 0, errors.New("无法解析监听地址")
	}
	return address.Port, nil
}

// startServer 启动一个临时实例并等待 /readyz 通过（含 /healthz 探活）。
func (d *drill) startServer(tag, dataDir string) (*serverProc, error) {
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	logPath := filepath.Join(d.logs, tag+".log")
	logFile, err := os.Create(logPath)
	if err != nil {
		return nil, fmt.Errorf("创建实例日志 %s: %w", logPath, err)
	}
	cmd := exec.Command(d.runtimeExe,
		"-config", d.cfgPath(),
		"-data-dir", dataDir,
		"-port", strconv.Itoa(port),
	)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("启动 %s 失败: %w", tag, err)
	}
	server := &serverProc{
		Tag:     tag,
		Port:    port,
		DataDir: dataDir,
		BaseURL: fmt.Sprintf("http://127.0.0.1:%d", port),
		LogPath: logPath,
		cmd:     cmd,
		logFile: logFile,
	}
	d.servers = append(d.servers, server)
	if err := server.waitReady(d.opts.readyTimeout); err != nil {
		return server, fmt.Errorf("%s 等待就绪失败: %w（日志尾: %s）", tag, err, tailFile(logPath, 1200))
	}
	return server, nil
}

// waitReady 轮询 /healthz 与 /readyz，直到 /readyz 返回 200（全部 checks ok）。
func (s *serverProc) waitReady(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 3 * time.Second}
	var lastErr error
	for {
		if time.Now().After(deadline) {
			if lastErr == nil {
				lastErr = errors.New("超时")
			}
			return lastErr
		}
		status, body, err := httpGet(client, s.BaseURL+"/healthz")
		if err != nil || status != http.StatusOK {
			lastErr = fmt.Errorf("healthz status=%d err=%v", status, err)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		status, body, err = httpGet(client, s.BaseURL+"/readyz")
		if err != nil {
			lastErr = fmt.Errorf("readyz 请求失败: %w", err)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if status == http.StatusOK {
			s.LastReadyZ = body
			return nil
		}
		lastErr = fmt.Errorf("readyz status=%d body=%s", status, truncate(string(body), 400))
		time.Sleep(50 * time.Millisecond)
	}
}

// forceStop 尝试「信号 → 强制终止 → taskkill 兜底」并回收进程。
//
// Windows 上 os.Interrupt 不支持（返回 not supported），因此「停服」在演练里等同于强制终止；
// 若 TerminateProcess 失败（例如进程已被外部清理），再用 taskkill /F /PID 兜底一次。
//
// 返回值：signalErr 是向进程发送 os.Interrupt 的结果，killErr 是强制终止最终结果，
// stopMS 是 stop 起至进程回收的耗时（停服快照的停机窗口）。
func (s *serverProc) forceStop() (signalErr, killErr error, stopMS int64) {
	if s == nil || s.cmd == nil || s.cmd.Process == nil || s.exited {
		return nil, nil, 0
	}
	started := time.Now()
	signalErr = s.cmd.Process.Signal(os.Interrupt)
	killErr = s.cmd.Process.Kill()
	if killErr != nil && !processAlreadyGone(killErr) {
		out, taskErr := exec.Command("taskkill", "/F", "/PID", strconv.Itoa(s.cmd.Process.Pid)).CombinedOutput()
		if taskErr == nil {
			killErr = nil
		} else {
			killErr = fmt.Errorf("%v；taskkill 兜底失败: %v (%s)", killErr, taskErr, truncate(string(out), 200))
		}
	}
	_ = s.cmd.Wait()
	s.exited = true
	if s.logFile != nil {
		_ = s.logFile.Close()
	}
	return signalErr, killErr, time.Since(started).Milliseconds()
}

// processAlreadyGone 判断 kill 错误是否表示「进程已退出」（无需视为失败）。
func processAlreadyGone(err error) bool {
	if err == nil {
		return true
	}
	text := strings.ToLower(err.Error())
	return strings.Contains(text, "already finished") ||
		strings.Contains(text, "not found") ||
		strings.Contains(text, "no running instance")
}

// stopAllServers 回收本次演练启动过的全部实例（幂等；退出前兜底，防止残留进程）。
func (d *drill) stopAllServers() {
	for index := len(d.servers) - 1; index >= 0; index-- {
		server := d.servers[index]
		if server == nil {
			continue
		}
		if _, killErr, _ := server.forceStop(); killErr != nil {
			d.logf("[warn] 回收实例 %s（pid=%d）失败: %v", server.Tag, server.cmd.Process.Pid, killErr)
		}
	}
}

// serverHealthy 用 /healthz 判断实例是否还能服务（外部清理/崩溃探测）。
func serverHealthy(baseURL string, timeout time.Duration) bool {
	client := &http.Client{Timeout: timeout}
	status, _, err := httpGet(client, baseURL+"/healthz")
	return err == nil && status == http.StatusOK
}

// fetchReadyZ 读取一次 /readyz 并解析为报告结构。
func fetchReadyZ(baseURL string, httpClient *http.Client) ReadyZ {
	client := httpClient
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	status, body, err := httpGet(client, baseURL+"/readyz")
	result := ReadyZ{Status: status, Raw: string(body)}
	if err != nil {
		result.Raw = err.Error()
		return result
	}
	var payload struct {
		OK     bool `json:"ok"`
		Checks []struct {
			Name   string `json:"name"`
			OK     bool   `json:"ok"`
			Detail string `json:"detail"`
		} `json:"checks"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		result.Raw = "解析 /readyz 失败: " + err.Error() + "; raw=" + truncate(string(body), 300)
		return result
	}
	result.AllOK = payload.OK
	for _, check := range payload.Checks {
		result.Checks = append(result.Checks, ReadyCheck{Name: check.Name, OK: check.OK, Detail: check.Detail})
	}
	return result
}

// readyZSummary 返回「7 项全通过」的可读摘要（供断言 detail）。
func readyZSummary(ready ReadyZ) string {
	names := []string{"db", "schema", "dataDir", "disk", "wal", "backup", "sse"}
	byName := make(map[string]ReadyCheck, len(ready.Checks))
	for _, check := range ready.Checks {
		byName[check.Name] = check
	}
	parts := make([]string, 0, len(names))
	for _, name := range names {
		check, ok := byName[name]
		if !ok {
			parts = append(parts, name+"=missing")
			continue
		}
		value := "ok"
		if !check.OK {
			value = "fail(" + check.Detail + ")"
		}
		parts = append(parts, name+"="+value)
	}
	return fmt.Sprintf("status=%d allOk=%v %s", ready.Status, ready.AllOK, strings.Join(parts, " "))
}

// waitFor 轮询条件直到满足或超时（用于恢复后等待服务稳定）。
func waitFor(timeout time.Duration, interval time.Duration, condition func() bool) bool {
	deadline := time.Now().Add(timeout)
	for {
		if condition() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(interval)
	}
}

// httpGet 是带超时的简单 GET，返回状态码与响应体。
func httpGet(client *http.Client, rawURL string) (int, []byte, error) {
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, nil, err
	}
	response, err := client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if err != nil {
		return response.StatusCode, nil, err
	}
	return response.StatusCode, body, nil
}

// tailFile 读取文件末尾至多 limit 字节（失败排障用）。
func tailFile(path string, limit int64) string {
	file, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return ""
	}
	offset := info.Size() - limit
	if offset < 0 {
		offset = 0
	}
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return ""
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

// truncate 截断字符串到 n 字节（不保证 UTF-8 边界，仅日志用）。
func truncate(value string, n int) string {
	if len(value) <= n {
		return value
	}
	return value[:n] + "..."
}
