package config

import "testing"

func TestGroupMaxMembersDefaultValidationAndEnv(t *testing.T) {
	cfg := Default()
	if cfg.GroupMaxMembers != 200 || DefaultGroupHardMaxMembers != 200 {
		t.Fatalf("groupMaxMembers 默认应200，实际 %d / const %d", cfg.GroupMaxMembers, DefaultGroupHardMaxMembers)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Default 应通过 Validate: %v", err)
	}
	for _, bad := range []int{0, -1, 10001} {
		badCfg := Default()
		badCfg.GroupMaxMembers = bad
		if err := badCfg.Validate(); err == nil {
			t.Fatalf("groupMaxMembers=%d 应校验失败", bad)
		}
	}
	low := Default()
	low.GroupMaxMembers = 3 // 服务端硬上限允许配置低于群默认50，实际取 min(50,hard)
	if err := low.Validate(); err != nil {
		t.Fatalf("groupMaxMembers=3 应允许: %v", err)
	}
	t.Setenv("POD_SERVER_GROUP_MAX_MEMBERS", "37")
	loaded, report, err := Load("")
	if err != nil {
		t.Fatalf("Load env: %v", err)
	}
	if loaded.GroupMaxMembers != 37 {
		t.Fatalf("env 覆盖后 groupMaxMembers=%d，期望37", loaded.GroupMaxMembers)
	}
	found := false
	for _, key := range report.EnvOverrides {
		if key == "POD_SERVER_GROUP_MAX_MEMBERS" {
			found = true
		}
	}
	if !found {
		t.Fatalf("LoadReport 未记录 group env: %v", report.EnvOverrides)
	}
}
