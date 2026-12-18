// 本文件实现公开的版本闸门端点 GET /info（草案 §10.1 P1 冻结结构）。
package api

import (
	"net/http"

	"pod-server-go/internal/config"
)

// infoResponse 是 GET /info 成功响应（草案 §10.1 冻结字段，camelCase）。
// limits 直接复用 config.Limits（其 json 标签与协议 §9.4 字段一致），保证「配置文件 / 实际下发」同源。
type infoResponse struct {
	OK                   bool          `json:"ok"`
	Protocol             int           `json:"protocol"`
	Name                 string        `json:"name"`
	Version              string        `json:"version"`
	RegistrationMode     string        `json:"registrationMode"`
	ServerTime           int64         `json:"serverTime"`
	MaxDevicesPerAccount int           `json:"maxDevicesPerAccount"`
	Limits               config.Limits `json:"limits"`
}

// handleInfo 是公开的版本闸门与能力声明：
// protocol=4 是唯一协议版本闸门（草案 §1.1）；version 由构建注入，只作展示、不参与协议判定；
// serverTime 为服务端毫秒时间，供客户端计算时钟偏移（01 §6）。
func (s *Server) handleInfo(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, r, http.StatusOK, infoResponse{
		OK:                   true,
		Protocol:             ProtocolVersion,
		Name:                 s.cfg.ServerName,
		Version:              s.build.Version,
		RegistrationMode:     s.cfg.Registration.Mode,
		ServerTime:           s.now().UnixMilli(),
		MaxDevicesPerAccount: s.cfg.Auth.MaxDevicesPerAccount,
		Limits:               s.cfg.Limits,
	})
}
