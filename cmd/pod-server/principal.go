// 本文件是「Principal 统一」的装配端：把 auth 中间件写入 context 的 *auth.Principal 适配为
// domain.Identity / files.FilesPrincipal / api.StreamPrincipal 的唯一实现（禁止各处自造身份）。
//
// 为什么不放在 api 包里：harness 身份需要查 harnesses / agent_attachments 表才能补齐
// HarnessID 与 agents[]（api 层不 import store，S1 §6.2 硬规则）。main 是唯一装配点，
// 在这里用 store 只读查询补全，再把闭合的函数注入 api.Deps。
//
// 失败语义：Principal 缺失 → (zero, false) 由 handler 返回 401 invalid_token；
// harness 补查失败（DB 错误/未注册）同样 fail closed → 401，并只记日志。
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"pod-server-go/internal/api"
	"pod-server-go/internal/auth"
	"pod-server-go/internal/domain"
	"pod-server-go/internal/store"
)

// newIdentityPrincipal 返回 domain.Identity 适配器（会话/消息 handler 用）。
func newIdentityPrincipal(db *store.DB, logger *slog.Logger) func(*http.Request) (domain.Identity, bool) {
	return func(r *http.Request) (domain.Identity, bool) {
		principal, ok := auth.PrincipalFromContext(r.Context())
		if !ok {
			return domain.Identity{}, false
		}
		identity := domain.Identity{
			AccountID: principal.AccountID,
			DeviceID:  principal.DeviceID,
			Role:      string(principal.Role),
		}
		if principal.Role == auth.RoleHarness {
			harnessID, err := store.LookupHarnessID(r.Context(), db, principal.AccountID, principal.DeviceID)
			if err != nil {
				logger.Warn("解析 harness 身份失败（fail closed）",
					"account_id", principal.AccountID, "device_id", principal.DeviceID, "err", err)
				return domain.Identity{}, false
			}
			identity.HarnessID = harnessID
		}
		return identity, true
	}
}

// newFilesPrincipal 返回 files.FilesPrincipal 适配器（附件/网盘 handler 用）。
// harness 上传者按「首个 attached agent」回填 AgentID（无 attached agent 时由 files 层退化为账号）。
func newFilesPrincipal(db *store.DB, logger *slog.Logger) func(*http.Request) (api.FilesPrincipal, bool) {
	return func(r *http.Request) (api.FilesPrincipal, bool) {
		principal, ok := auth.PrincipalFromContext(r.Context())
		if !ok {
			return api.FilesPrincipal{}, false
		}
		filesPrincipal := api.FilesPrincipal{
			AccountID: principal.AccountID,
			DeviceID:  principal.DeviceID,
			Role:      string(principal.Role),
		}
		if principal.Role == auth.RoleHarness {
			harnessID, err := store.LookupHarnessID(r.Context(), db, principal.AccountID, principal.DeviceID)
			if err != nil {
				logger.Warn("解析 harness 身份失败（fail closed）",
					"account_id", principal.AccountID, "device_id", principal.DeviceID, "err", err)
				return api.FilesPrincipal{}, false
			}
			agents, err := store.ListHarnessAgents(r.Context(), db, harnessID)
			if err != nil {
				logger.Warn("读取 harness agent 列表失败（fail closed）", "harness_id", harnessID, "err", err)
				return api.FilesPrincipal{}, false
			}
			if len(agents) > 0 {
				filesPrincipal.AgentID = agents[0]
			}
		}
		return filesPrincipal, true
	}
}

// newStreamPrincipal 返回 GET /stream 的 StreamPrincipal 适配器（harness 需 harnessId + agents[]）。
func newStreamPrincipal(db *store.DB, logger *slog.Logger) func(context.Context) (api.StreamPrincipal, bool) {
	return func(requestContext context.Context) (api.StreamPrincipal, bool) {
		principal, ok := auth.PrincipalFromContext(requestContext)
		if !ok {
			return api.StreamPrincipal{}, false
		}
		streamPrincipal := api.StreamPrincipal{
			AccountID: principal.AccountID,
			DeviceID:  principal.DeviceID,
			Role:      string(principal.Role),
			TokenID:   strconv.FormatInt(principal.TokenID, 10),
		}
		if principal.Role == auth.RoleHarness {
			harnessID, err := store.LookupHarnessID(requestContext, db, principal.AccountID, principal.DeviceID)
			if err != nil {
				if errors.Is(err, store.ErrNotFound) {
					// 设备尚未注册 harness：保留身份返回，由 /stream handler 映射
					// 400 harness_not_registered（草案 §8.5 建连前置）。
					return streamPrincipal, true
				}
				logger.Warn("解析 harness 身份失败（fail closed）",
					"account_id", principal.AccountID, "device_id", principal.DeviceID, "err", err)
				return api.StreamPrincipal{}, false
			}
			agents, err := store.ListHarnessAgents(requestContext, db, harnessID)
			if err != nil {
				logger.Warn("读取 harness agent 列表失败（fail closed）", "harness_id", harnessID, "err", err)
				return api.StreamPrincipal{}, false
			}
			streamPrincipal.HarnessID = harnessID
			streamPrincipal.Agents = agents
		}
		return streamPrincipal, true
	}
}
