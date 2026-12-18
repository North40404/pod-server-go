package api

// SERVER-08 回归：v0.4 §7 规定 GET /auth/devices 仅 app；harness token 必须 403 forbidden_role。
// app token 仍 200；/auth/me 对 harness 仍可读（不波及其它端点）。

import (
	"context"
	"net/http"
	"testing"

	"pod-server-go/internal/auth"
)

func TestGetAuthDevicesRequiresAppRole(t *testing.T) {
	world := newM4HarnessEnv(t)

	rec := world.doJSON(t, http.MethodGet, "/auth/devices", nil, bearer(world.harnessToken))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("harness GET /auth/devices 应 403 forbidden_role，实际 %d: %s", rec.Code, rec.Body.String())
	}
	if code := decodeMap(t, rec)["code"]; code != "forbidden_role" {
		t.Fatalf("harness GET /auth/devices code 应为 forbidden_role，实际 %v: %s", code, rec.Body.String())
	}

	rec = world.doJSON(t, http.MethodGet, "/auth/devices", nil, bearer(world.account.Token))
	if rec.Code != http.StatusOK {
		t.Fatalf("app GET /auth/devices 应 200，实际 %d: %s", rec.Code, rec.Body.String())
	}

	// 服务层同样拒绝 harness（不依赖路由门禁的单点保护）。
	harnessPrincipal := &auth.Principal{AccountID: world.account.AccountID, DeviceID: world.harnessDeviceID, Role: auth.RoleHarness}
	if _, authErr := world.service.ListDevices(context.Background(), harnessPrincipal); authErr == nil || authErr.Code != auth.CodeForbiddenRole {
		t.Fatalf("service.ListDevices(harness) 应 forbidden_role，实际 %v", authErr)
	}

	// 不能误伤 harness 自读 /auth/me（v0.4：bridge 读自身信息用 /auth/me 或 hello）。
	rec = world.doJSON(t, http.MethodGet, "/auth/me", nil, bearer(world.harnessToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("harness GET /auth/me 应仍 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
}
