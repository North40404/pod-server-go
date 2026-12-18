// 本文件实现运维端点 /healthz 与 /readyz（草案 §10、§10.1 P1 冻结结构）。
package api

import (
	"context"
	"net/http"
)

// Check 是 /readyz 的单项自检结果。
// 草案 §10.1 冻结 checks[].name 枚举为 db / schema / dataDir / disk / wal / backup / sse。
type Check struct {
	// Name 是检查项名称（固定七项之一）。
	Name string `json:"name"`
	// OK 表示该项是否通过。
	OK bool `json:"ok"`
	// Detail 是失败原因的人类可读说明；不得输出路径/token 等内部细节（草案 §10.1）。
	Detail string `json:"detail,omitempty"`
}

// readyCheckOrder 是 checks[] 的输出顺序（协议未冻结顺序，固定顺序便于对拍与排障）。
var readyCheckOrder = []string{"db", "schema", "dataDir", "disk", "wal", "backup", "sse"}

// readyzResponse 是 /readyz 响应：成功 {ok:true,checks[]}；失败追加 code/message（草案 §10.1）。
type readyzResponse struct {
	OK      bool    `json:"ok"`
	Checks  []Check `json:"checks"`
	Code    string  `json:"code,omitempty"`
	Message string  `json:"message,omitempty"`
}

// handleHealthz 是运维 liveness：只证明进程存活，不触达 DB（草案 §10；S1 §9）。
func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, r, http.StatusOK, struct {
		OK bool `json:"ok"`
	}{OK: true})
}

// handleReadyz 是运维 readiness（草案 §10.1 冻结结构）：
// 全部 checks[].ok=true → 200 {ok:true,checks[]}；
// 任一失败 → 503 {ok:false,code:"unavailable",message:"服务未就绪",checks[]}（同时带 Retry-After 头）。
// 只读自检：本包不写库、不触发迁移（真实探测由注入的 Readiness 实现负责）。
func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	checks, allOK := s.readinessChecks(r.Context())
	response := readyzResponse{OK: allOK, Checks: checks}
	if allOK {
		s.writeJSON(w, r, http.StatusOK, response)
		return
	}
	response.Code = CodeUnavailable
	response.Message = "服务未就绪"
	// 草案 §1.2：503 需同时带 Retry-After 头；就绪探测建议 5s 后重试。
	w.Header().Set("Retry-After", "5")
	s.writeJSON(w, r, http.StatusServiceUnavailable, response)
}

// readinessChecks 规范化 Readiness 输出：固定七项名称与顺序；
// 未注册的检查按失败处理（不静默当就绪），未知名称忽略（协议枚举固定，不向外扩散）。
func (s *Server) readinessChecks(ctx context.Context) ([]Check, bool) {
	provided := make(map[string]Check, len(readyCheckOrder))
	if s.ready != nil {
		for _, check := range s.ready.Checks(ctx) {
			provided[check.Name] = check
		}
	}

	checks := make([]Check, 0, len(readyCheckOrder))
	allOK := true
	for _, name := range readyCheckOrder {
		check, ok := provided[name]
		if !ok {
			check = Check{Name: name, OK: false, Detail: "检查未注册（待 Batch 2 接入）"}
		}
		if !check.OK {
			allOK = false
		}
		checks = append(checks, check)
	}
	return checks, allOK
}
