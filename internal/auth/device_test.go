package auth

// 本文件覆盖 v0.4 设备管理：设备列表（roles/fingerprint/current）、改名、吊销（S4 §3.3/§3.5、v0.4 §7）。
//
// 说明：v0.4 已删除配对码与新设备自助注册（POST /auth/pairings、POST /auth/devices）；
// 新设备唯一主路径是 pending + 老设备批准，见 device_request_test.go。

import (
	"context"
	"strings"
	"testing"
)

// testPubkey2Base64URL 是 RFC 8032 Test 2 公开公钥（新增设备 d2 用，非真实密钥）。
const testPubkey2Base64URL = "PUAXw-hDiVqStwqnTRt-vJyYLM8uxJaMwM1V8Sr0Zgw"

// appPrincipal 构造 app 角色 Principal（测试直接调用 service 用）。
func appPrincipal(accountID, deviceID string) *Principal {
	return &Principal{AccountID: accountID, DeviceID: deviceID, Role: RoleApp}
}

// TestDeviceListRenameRevoke 覆盖设备列表/改名/吊销与事件。
func TestDeviceListRenameRevoke(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
	env.repo.seedDevice(storeDevice("acc0000000001", "d2", testPubkey2Base64URL, env.clock.ms+1))
	env.grantRole("d2", string(RoleApp))

	// 列表：按创建时间升序、current 标记请求来源，roles/fingerprint 为 v0.4 必带字段。
	list, authErr := env.service.ListDevices(context.Background(), appPrincipal("acc0000000001", "d1"))
	if authErr != nil {
		t.Fatalf("ListDevices: %+v", authErr)
	}
	if len(list.Devices) != 2 || list.Limit != 10 {
		t.Fatalf("列表不符: %+v", list)
	}
	if list.Devices[0].DeviceID != "d1" || !list.Devices[0].Current {
		t.Fatalf("首项应为当前设备 d1: %+v", list.Devices[0])
	}
	if list.Devices[1].DeviceID != "d2" || list.Devices[1].Current {
		t.Fatalf("次项应为 d2 且非 current: %+v", list.Devices[1])
	}
	for _, device := range list.Devices {
		if len(device.Roles) != 1 || device.Roles[0] != string(RoleApp) {
			t.Fatalf("设备 %s 角色应为 [app]: %+v", device.DeviceID, device.Roles)
		}
		if len(device.Fingerprint) != FingerprintHexLength {
			t.Fatalf("设备 %s 指纹长度应为 16: %q", device.DeviceID, device.Fingerprint)
		}
	}

	// 改名：仅当前设备（d1）可改；改本账号另一台未吊销设备 d2 → 403 forbidden_device；
	// harness 403；未知/跨账号 404；当前设备空名 400。
	if _, authErr := env.service.RenameDevice(context.Background(), appPrincipal("acc0000000001", "d1"), "d2", "改过的设备名"); authErr == nil || authErr.Code != CodeForbiddenDevice {
		t.Fatalf("改本账号其它设备应 403 forbidden_device，实际 %+v", authErr)
	}
	patched, authErr := env.service.RenameDevice(context.Background(), appPrincipal("acc0000000001", "d1"), "d1", "  改过的设备名  ")
	if authErr != nil || patched.Device.Name != "改过的设备名" {
		t.Fatalf("RenameDevice: %+v err=%+v", patched, authErr)
	}
	if !patched.Device.Current {
		t.Fatalf("当前设备改名响应 current 应为 true: %+v", patched.Device)
	}
	harness := &Principal{AccountID: "acc0000000001", DeviceID: "d1", Role: RoleHarness}
	if _, authErr := env.service.RenameDevice(context.Background(), harness, "d2", "x"); authErr == nil || authErr.Code != CodeForbiddenRole {
		t.Fatalf("harness 改名应 403 forbidden_role，实际 %+v", authErr)
	}
	if _, authErr := env.service.RenameDevice(context.Background(), appPrincipal("acc0000000001", "d1"), "d99", "x"); authErr == nil || authErr.Code != CodeDeviceNotFound {
		t.Fatalf("未知设备应 404 device_not_found，实际 %+v", authErr)
	}
	if _, authErr := env.service.RenameDevice(context.Background(), appPrincipal("acc0000000001", "d1"), "d1", "  "); authErr == nil || authErr.Code != CodeInvalidDeviceName {
		t.Fatalf("当前设备空名应 400 invalid_device_name，实际 %+v", authErr)
	}

	// 吊销 d2：token 失效、事件 device_revoked、列表带 revokedAt；重复吊销幂等。
	issued, err := env.service.issueToken(context.Background(), "acc0000000001", "d2", RoleApp)
	if err != nil {
		t.Fatalf("issueToken: %v", err)
	}
	if authErr := env.service.RevokeDevice(context.Background(), appPrincipal("acc0000000001", "d1"), "d2"); authErr != nil {
		t.Fatalf("RevokeDevice: %+v", authErr)
	}
	if _, authErr := env.service.Authenticate(context.Background(), issued.Plain, ""); authErr == nil || authErr.Code != CodeInvalidToken {
		t.Fatalf("吊销设备的 token 应 401 invalid_token，实际 %+v", authErr)
	}
	if !hasEvent(env.events, EventDeviceRevoked) {
		t.Fatalf("应发出 device_revoked 事件，实际 %+v", env.events)
	}
	list, authErr = env.service.ListDevices(context.Background(), appPrincipal("acc0000000001", "d1"))
	if authErr != nil || len(list.Devices) != 2 || list.Devices[1].RevokedAt == nil {
		t.Fatalf("吊销后列表应带 revokedAt: %+v err=%+v", list, authErr)
	}
	if authErr := env.service.RevokeDevice(context.Background(), appPrincipal("acc0000000001", "d1"), "d2"); authErr != nil {
		t.Fatalf("重复吊销应幂等成功，实际 %+v", authErr)
	}
}

// TestDefaultDeviceNameHelper 覆盖服务端默认设备名 helper：android（trim+大小写归一）→ Pod移动端，
// 其余平台/未知/缺省 → Pod桌面端。
func TestDefaultDeviceNameHelper(t *testing.T) {
	cases := []struct {
		platform string
		want     string
	}{
		{"android", "Pod移动端"},
		{"  Android  ", "Pod移动端"},
		{"ANDROID", "Pod移动端"},
		{"windows", "Pod桌面端"},
		{"linux", "Pod桌面端"},
		{"macos", "Pod桌面端"},
		{"other", "Pod桌面端"},
		{"ios", "Pod桌面端"},
		{"", "Pod桌面端"},
		{"   ", "Pod桌面端"},
	}
	for _, testCase := range cases {
		if got := DefaultDeviceName(testCase.platform); got != testCase.want {
			t.Errorf("DefaultDeviceName(%q) = %q，期望 %q", testCase.platform, got, testCase.want)
		}
	}
	if DefaultDeviceNameAndroid != "Pod移动端" || DefaultDeviceNameDesktop != "Pod桌面端" {
		t.Fatalf("默认设备名常量不符: android=%q desktop=%q", DefaultDeviceNameAndroid, DefaultDeviceNameDesktop)
	}
}

// TestRenameDeviceOnlyCurrentDevice 覆盖改名收紧：仅当前设备可改；其它设备 403 forbidden_device，
// 跨账号/未知/已吊销 404，仍允许重名、trim、1–32 校验；不改 rev。
func TestRenameDeviceOnlyCurrentDevice(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
	env.repo.seedDevice(storeDevice("acc0000000001", "d2", testPubkey2Base64URL, env.clock.ms+1))
	env.grantRole("d2", string(RoleApp))
	env.seedLoginAccount("acc0000000002", "bob", "d3", testPubkey2Base64URL)
	ctx := context.Background()
	revBefore := env.repo.rev

	// 本账号另一台未吊销设备 d2：拒绝（403 forbidden_device），名字不改。
	if _, authErr := env.service.RenameDevice(ctx, appPrincipal("acc0000000001", "d1"), "d2", "越权改名"); authErr == nil || authErr.Code != CodeForbiddenDevice {
		t.Fatalf("改其它设备应 403 forbidden_device，实际 %+v", authErr)
	}
	if device, _ := env.repo.GetDevice(ctx, "acc0000000001", "d2"); device == nil || device.Name != "测试设备" {
		t.Fatalf("被拒绝的改名不应改设备名: %+v", device)
	}
	// 跨账号/未知：统一 404 device_not_found（不泄露存在性）。
	if _, authErr := env.service.RenameDevice(ctx, appPrincipal("acc0000000001", "d1"), "d3", "跨账号改名"); authErr == nil || authErr.Code != CodeDeviceNotFound {
		t.Fatalf("跨账号改设备名应 404 device_not_found，实际 %+v", authErr)
	}
	if _, authErr := env.service.RenameDevice(ctx, appPrincipal("acc0000000001", "d1"), "d99", "未知设备"); authErr == nil || authErr.Code != CodeDeviceNotFound {
		t.Fatalf("未知设备改名应 404 device_not_found，实际 %+v", authErr)
	}

	// 当前设备 d1：可改；trim；可重名（与 d2 同名）；成功不改 rev。
	patched, authErr := env.service.RenameDevice(ctx, appPrincipal("acc0000000001", "d1"), "d1", "  我的电脑  ")
	if authErr != nil || patched.Device.Name != "我的电脑" || patched.Device.DeviceID != "d1" || !patched.Device.Current {
		t.Fatalf("当前设备改名失败: %+v err=%+v", patched, authErr)
	}
	if patched, authErr = env.service.RenameDevice(ctx, appPrincipal("acc0000000001", "d1"), "d1", "测试设备"); authErr != nil || patched.Device.Name != "测试设备" {
		t.Fatalf("允许重名（与 d2 同名）应成功: %+v err=%+v", patched, authErr)
	}
	if env.repo.rev != revBefore {
		t.Fatalf("改名不应 bump rev: before=%d after=%d", revBefore, env.repo.rev)
	}
	// 当前设备名长度/非法文本校验沿用 NormalizeDeviceName。
	for _, badName := range []string{"", "   ", strings.Repeat("长", 33), "带\x00控制字符"} {
		if _, authErr := env.service.RenameDevice(ctx, appPrincipal("acc0000000001", "d1"), "d1", badName); authErr == nil || authErr.Code != CodeInvalidDeviceName {
			t.Fatalf("当前设备非法名 %q 应 400 invalid_device_name，实际 %+v", badName, authErr)
		}
	}

	// 当前设备若已吊销：沿用 404 device_not_found（不因收紧改名而变成 403/400）。
	revokedAt := env.clock.ms + 10
	env.repo.devices[deviceKey("acc0000000001", "d1")].RevokedAt = &revokedAt
	if _, authErr := env.service.RenameDevice(ctx, appPrincipal("acc0000000001", "d1"), "d1", "吊销后尝试"); authErr == nil || authErr.Code != CodeDeviceNotFound {
		t.Fatalf("已吊销设备改名应 404 device_not_found，实际 %+v", authErr)
	}
}

// TestListDevicesOnlyOwnAccount 覆盖跨账号隔离：只返回本账号设备。
func TestListDevicesOnlyOwnAccount(t *testing.T) {
	env := newFakeEnv(t, nil)
	env.seedLoginAccount("acc0000000001", "alice", "d1", testPubkeyBase64URL)
	env.seedLoginAccount("acc0000000002", "bob", "d2", testPubkey2Base64URL)

	list, authErr := env.service.ListDevices(context.Background(), appPrincipal("acc0000000001", "d1"))
	if authErr != nil {
		t.Fatalf("ListDevices: %+v", authErr)
	}
	if len(list.Devices) != 1 || list.Devices[0].DeviceID != "d1" {
		t.Fatalf("只应返回本账号设备 d1: %+v", list.Devices)
	}
}
