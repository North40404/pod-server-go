// Package contracttest 是 Pod App 协议 v4 共享 fixtures（testdata/fixtures/v4）的 Go 对拍执行器。
//
// 被测对象：真实装配的 pod-server HTTP 栈（store + auth/domain/sse/files/drive + api/router），
// 通过 httptest 在进程内启动；fixtures 的 request/expect/asserts/sseListen/setup/mocks 由本包解释执行。
//
// 文件地图：
//
//	fixtures.go   fixtures 加载、结构校验与通用取值助手
//	expand.go     占位符展开（$now、${token_*}、capture、生成器、断言值）与匹配标记类型
//	env.go        进程内真实服务装配（临时 dataDir、真实 store/api/auth/domain/sse/files/drive）、时钟与就绪注入
//	seed.go       seed/base.json（schema v4：recovery_pubkey/fingerprint/device_roles）载入 + setup 动作执行（测试专用直插 SQL）
//	expect.go     JSON 部分深匹配、jsonExact/jsonKeys/jsonAbsent、headers 正则、expectBodySha256、asserts DSL
//	sse.go        SSE 真实连接监听、帧解析与帧断言（子序列/汇总帧/forbiddenKinds）
//	vectors.go    auth/01 纯密码学向量（ed25519/v0.4 canonical/恢复种子 HKDF/指纹/格式）静态对拍
//	staticframes.go sse/01 帧黄金样例与枚举/线格式/顺序契约静态对拍
//	runner.go     pack/case 编排、blocked 判定、结果分类与统计
//
// 用法：
//
//	go test ./internal/contracttest -v                 # 全部 15 文件 / 508 case（fixtures 4.4.1）
//	go test ./internal/contracttest -run 'TestFixtures/auth' -v
//	cmd/fixturecheck 提供命令行入口（--base-url 对运行中服务模式）。
package contracttest

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// FixturesVersion 是本执行器支持的 fixtures 版本（与 fixtures README §8 CI 要求一致）。
// 4.4.1 = 登录与设备信任 v0.4：recoveryPubkey/proof、canonical 含 role、密码登录、
// device-requests pending/批准/拒绝、恢复种子找回、设备 fingerprint/roles、SSE device_request 帧。
const FixturesVersion = "4.4.1"

// ProtocolVersion 是本执行器期望的协议版本（草案 §1.1）。
const ProtocolVersion = 4

// 汇总常量（fixtures README §8 CI 要求 ⑥：15 个 JSON（1 seed + 14 pack）/ 508 case）。
const (
	expectedFixtureFiles = 15
	expectedPackFiles    = 14
	expectedCaseCount    = 508
)

// FixtureSet 是全部 fixtures 的只读视图。
type FixtureSet struct {
	// Dir 是 fixtures 根目录。
	Dir string
	// Seed 是 seed/base.json（kind=seed）；可能为 nil。
	Seed *SeedDoc
	// Packs 是除 seed 外的全部 pack，按路径升序。
	Packs []*Pack
	// Files 是全部 JSON 文件相对路径（含 seed），按升序。
	Files []string
}

// Pack 是一个 fixtures 文件（pack|frames|matrix，或 seed）。
type Pack struct {
	// Rel 是相对 fixtures 根目录的路径（正斜杠、含 .json）。
	Rel string
	// Slug 是 rel 去扩展名（用于 go test 子测试名，如 auth/02-register-login）。
	Slug string
	// Kind 是 pack|frames|matrix|seed。
	Kind string
	// Name 是 JSON 内的 pack 字段。
	Name string
	// Version 是 fixturesVersion。
	Version string
	// Protocol 是 protocol 字段。
	Protocol int
	// Phase 是 P1|R2。
	Phase string
	// Given 是依赖的 seed/前置 pack（本执行器只支持 seed/base）。
	Given []string
	// Precondition 是可选前置（原始 JSON 对象）。
	Precondition map[string]any
	// Cases 是 cases 数组（seed 为空）。
	Cases []*Case
	// ClosedReasons / FriendSubs 是 frames pack 顶层的枚举全集（sse/01）。
	ClosedReasons []string
	FriendSubs    []string
	// Wire 是 frames pack 顶层线格式契约（sse/01）。
	Wire map[string]any
	// Raw 是原始解析结果（只读）。
	Raw map[string]any
}

// Case 是 pack 内的单个用例。
type Case struct {
	// Index 是 pack 内序号（0 起）。
	Index int
	// Name 是 pack 内唯一名。
	Name string
	// Tags 是标签（P1/R2/negative/requiresTestHook/...）。
	Tags []string
	// Request 是 HTTP 请求（request 或 matrix 的 probe）。
	Request map[string]any
	// HasRequest 表示是否存在 request/probe。
	HasRequest bool
	// Expect 是期望断言对象。
	Expect map[string]any
	// Asserts 是断言 DSL 字符串。
	Asserts []string
	// Setup 是前置动作。
	Setup map[string]any
	// Mocks 是测试钩子（clockMs/challenge）。
	Mocks map[string]any
	// SignWith 是签名注入（auth）。
	SignWith map[string]any
	// Capture 是响应取值映射。
	Capture map[string]string
	// SSEListen 是 SSE 监听声明。
	SSEListen map[string]any
	// Frames 是 frames pack 的期望帧（黄金样例）。
	Frames []any
	// Vector 是纯密码学向量（auth/01）。
	Vector map[string]any
	// DependsOn 是依赖的前置 case 名。
	DependsOn []string
	// Notes 是语义说明（仅报告用）。
	Notes string
	// Raw 是原始 JSON 对象（只读）。
	Raw map[string]any
}

// HasTag 判断 case 是否带指定 tag。
func (c *Case) HasTag(tag string) bool {
	for _, item := range c.Tags {
		if item == tag {
			return true
		}
	}
	return false
}

// LoadFixtures 读取并校验 fixtures 目录（只读）。
func LoadFixtures(dir string) (*FixtureSet, error) {
	var filePaths []string
	walkErr := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			return nil
		}
		relative, relErr := filepath.Rel(dir, path)
		if relErr != nil {
			return relErr
		}
		filePaths = append(filePaths, filepath.ToSlash(relative))
		return nil
	})
	if walkErr != nil {
		return nil, fmt.Errorf("遍历 fixtures 目录 %s: %w", dir, walkErr)
	}
	sort.Strings(filePaths)
	if len(filePaths) != expectedFixtureFiles {
		return nil, fmt.Errorf("fixtures 文件数 = %d，期望 %d（README §8）", len(filePaths), expectedFixtureFiles)
	}

	set := &FixtureSet{Dir: dir}
	for _, rel := range filePaths {
		raw, readErr := os.ReadFile(filepath.Join(dir, rel))
		if readErr != nil {
			return nil, fmt.Errorf("读取 %s: %w", rel, readErr)
		}
		var doc map[string]any
		decoder := json.NewDecoder(strings.NewReader(string(raw)))
		decoder.UseNumber()
		if decodeErr := decoder.Decode(&doc); decodeErr != nil {
			return nil, fmt.Errorf("解析 %s: %w", rel, decodeErr)
		}
		kind := getString(doc, "kind")
		switch kind {
		case "seed":
			seed, seedErr := parseSeed(rel, doc)
			if seedErr != nil {
				return nil, seedErr
			}
			if set.Seed != nil {
				return nil, fmt.Errorf("存在多个 seed 文件")
			}
			set.Seed = seed
		case "pack", "frames", "matrix":
			pack, packErr := parsePack(rel, doc)
			if packErr != nil {
				return nil, packErr
			}
			set.Packs = append(set.Packs, pack)
		default:
			return nil, fmt.Errorf("%s: 未知 kind %q", rel, kind)
		}
		set.Files = append(set.Files, rel)
	}
	if set.Seed == nil {
		return nil, fmt.Errorf("缺少 seed/base.json")
	}
	if len(set.Packs) != expectedPackFiles {
		return nil, fmt.Errorf("pack 文件数 = %d，期望 %d", len(set.Packs), expectedPackFiles)
	}

	// 校验：version / protocol / pack 名与路径一致 / case 名唯一 / 总 case 数。
	total := 0
	for _, pack := range set.Packs {
		if pack.Version != FixturesVersion {
			return nil, fmt.Errorf("%s: fixturesVersion = %q，期望 %q（所有 pack 必须一致）", pack.Rel, pack.Version, FixturesVersion)
		}
		if pack.Protocol != ProtocolVersion {
			return nil, fmt.Errorf("%s: protocol = %d，期望 %d", pack.Rel, pack.Protocol, ProtocolVersion)
		}
		if pack.Name != pack.Slug {
			return nil, fmt.Errorf("%s: pack 字段 %q 与相对路径 %q 不一致", pack.Rel, pack.Name, pack.Slug)
		}
		seen := make(map[string]struct{}, len(pack.Cases))
		for _, testCase := range pack.Cases {
			if _, duplicate := seen[testCase.Name]; duplicate {
				return nil, fmt.Errorf("%s: case 名重复 %q", pack.Rel, testCase.Name)
			}
			seen[testCase.Name] = struct{}{}
			total += 1
		}
	}
	if total != expectedCaseCount {
		return nil, fmt.Errorf("case 总数 = %d，期望 %d（fixtures README §1）", total, expectedCaseCount)
	}
	if set.Seed.Version != FixturesVersion {
		return nil, fmt.Errorf("seed/base.json: fixturesVersion = %q，期望 %q", set.Seed.Version, FixturesVersion)
	}
	return set, nil
}

// parsePack 解析一个 pack|frames|matrix 文件。
func parsePack(rel string, doc map[string]any) (*Pack, error) {
	slug := strings.TrimSuffix(rel, ".json")
	pack := &Pack{
		Rel:          rel,
		Slug:         slug,
		Kind:         getString(doc, "kind"),
		Name:         getString(doc, "pack"),
		Version:      getString(doc, "fixturesVersion"),
		Protocol:     getInt(doc, "protocol"),
		Phase:        getString(doc, "phase"),
		Raw:          doc,
		Precondition: getMap(doc, "precondition"),
	}
	if pack.Name == "" {
		return nil, fmt.Errorf("%s: 缺少 pack 字段", rel)
	}
	for _, item := range getSlice(doc, "given") {
		if text, ok := item.(string); ok {
			pack.Given = append(pack.Given, text)
		}
	}
	if pack.Phase != "P1" && pack.Phase != "R2" {
		return nil, fmt.Errorf("%s: phase = %q，期望 P1|R2", rel, pack.Phase)
	}
	for _, item := range getSlice(doc, "closedReasons") {
		if text, ok := item.(string); ok {
			pack.ClosedReasons = append(pack.ClosedReasons, text)
		}
	}
	for _, item := range getSlice(doc, "friendSubs") {
		if text, ok := item.(string); ok {
			pack.FriendSubs = append(pack.FriendSubs, text)
		}
	}
	pack.Wire = getMap(doc, "wire")

	rawCases := getSlice(doc, "cases")
	pack.Cases = make([]*Case, 0, len(rawCases))
	for index, item := range rawCases {
		rawCase, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%s: cases[%d] 不是对象", rel, index)
		}
		testCase, err := parseCase(index, rawCase)
		if err != nil {
			return nil, fmt.Errorf("%s: cases[%d]: %w", rel, index, err)
		}
		pack.Cases = append(pack.Cases, testCase)
	}
	return pack, nil
}

// parseCase 解析单个 case。
func parseCase(index int, raw map[string]any) (*Case, error) {
	testCase := &Case{
		Index:      index,
		Name:       getString(raw, "name"),
		Raw:        raw,
		Expect:     getMap(raw, "expect"),
		Setup:      getMap(raw, "setup"),
		Mocks:      getMap(raw, "mocks"),
		SignWith:   getMap(raw, "signWith"),
		SSEListen:  getMap(raw, "sseListen"),
		Frames:     getSlice(raw, "frames"),
		Vector:     getMap(raw, "vector"),
		Notes:      getString(raw, "notes"),
		DependsOn:  nil,
		HasRequest: false,
	}
	if testCase.Name == "" {
		return nil, fmt.Errorf("缺少 name")
	}
	if request := getMap(raw, "request"); request != nil {
		testCase.Request = request
		testCase.HasRequest = true
	}
	if probe := getMap(raw, "probe"); probe != nil {
		testCase.Request = probe
		testCase.HasRequest = true
	}
	if testCase.Expect == nil {
		testCase.Expect = map[string]any{}
	}
	for _, item := range getSlice(raw, "tags") {
		if text, ok := item.(string); ok {
			testCase.Tags = append(testCase.Tags, text)
		}
	}
	for _, item := range getSlice(raw, "asserts") {
		if text, ok := item.(string); ok {
			testCase.Asserts = append(testCase.Asserts, text)
		}
	}
	for _, item := range getSlice(raw, "dependsOn") {
		if text, ok := item.(string); ok {
			testCase.DependsOn = append(testCase.DependsOn, text)
		}
	}
	if rawCapture := getMap(raw, "capture"); rawCapture != nil {
		testCase.Capture = make(map[string]string, len(rawCapture))
		for name, value := range rawCapture {
			if path, ok := value.(string); ok {
				testCase.Capture[name] = path
			}
		}
	}
	return testCase, nil
}

// IsRequestCase 判断 case 是否有 HTTP 请求。
func (c *Case) IsRequestCase() bool { return c.HasRequest }

// ExpectedStatus 返回 expect.status（缺省 0）。
func (c *Case) ExpectedStatus() int {
	if value, ok := c.Expect["status"]; ok {
		if number, ok := asInt(value); ok {
			return int(number)
		}
	}
	return 0
}

// ExpectedCode 返回 expect.json.code（缺省空串）。
func (c *Case) ExpectedCode() string {
	jsonExpect := getMap(c.Expect, "json")
	if jsonExpect == nil {
		return ""
	}
	return getString(jsonExpect, "code")
}

// ---------------------------------------------------------------- 通用取值助手

// getString 取对象中的字符串字段（缺失/类型不符返回空串）。
func getString(object map[string]any, key string) string {
	if object == nil {
		return ""
	}
	value, ok := object[key]
	if !ok {
		return ""
	}
	text, _ := value.(string)
	return text
}

// getInt 取对象中的整数字段（缺失/类型不符返回 0）。
func getInt(object map[string]any, key string) int {
	number, _ := asInt(object[key])
	return int(number)
}

// getMap 取对象中的子对象（缺失/类型不符返回 nil）。
func getMap(object map[string]any, key string) map[string]any {
	if object == nil {
		return nil
	}
	value, ok := object[key]
	if !ok {
		return nil
	}
	child, _ := value.(map[string]any)
	return child
}

// getSlice 取对象中的数组（缺失/类型不符返回 nil）。
func getSlice(object map[string]any, key string) []any {
	if object == nil {
		return nil
	}
	value, ok := object[key]
	if !ok {
		return nil
	}
	items, _ := value.([]any)
	return items
}

// asInt 把 JSON 数字/浮点/整型统一为 int64。
func asInt(value any) (int64, bool) {
	switch typed := value.(type) {
	case json.Number:
		if number, err := typed.Int64(); err == nil {
			return number, true
		}
		if float, err := typed.Float64(); err == nil {
			return int64(float), true
		}
	case int64:
		return typed, true
	case int:
		return int64(typed), true
	case int32:
		return int64(typed), true
	case float64:
		return int64(typed), true
	}
	return 0, false
}
