package contracttest

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"pod-server-go/internal/api"
	"pod-server-go/internal/auth"
	"pod-server-go/internal/config"
)

// CaseStatus 是 case 执行结果分类。
type CaseStatus string

const (
	// StatusPassed 表示通过（服务器执行或静态契约检查）。
	StatusPassed CaseStatus = "passed"
	// StatusFailed 表示真失败（实现与 fixtures 不一致）。
	StatusFailed CaseStatus = "failed"
	// StatusSkippedR2 表示按 phase=R2 跳过（fixtures README：R2 预留不阻塞 P1）。
	StatusSkippedR2 CaseStatus = "skipped-r2"
	// StatusBlocked 表示依赖缺失端点/能力，无法执行（blocked-by-endpoints）。
	StatusBlocked CaseStatus = "blocked"
	// StatusSkippedHook 表示 requiresTestHook 且实现未提供钩子。
	StatusSkippedHook CaseStatus = "skipped-hook"
)

// CaseResult 是单个 case 的执行结果。
type CaseResult struct {
	// Pack 是 pack slug。
	Pack string
	// Name 是 case 名。
	Name string
	// Status 是结果分类。
	Status CaseStatus
	// Reason 是 skip/blocked 的原因。
	Reason string
	// Err 是失败原因。
	Err string
	// Detail 是通过时的补充说明（如静态对拍）。
	Detail string
}

// Summary 是整轮统计。
type Summary struct {
	// Total 是 case 总数。
	Total int
	// Passed / Failed / SkippedR2 / Blocked / SkippedHook 是分类计数。
	Passed      int
	Failed      int
	SkippedR2   int
	Blocked     int
	SkippedHook int
	// Results 是逐 case 结果。
	Results []CaseResult
	// FixturesVersion 是 fixtures 版本。
	FixturesVersion string
	// BaseURL 是外部模式地址（进程内为空）。
	BaseURL string
	// StartedAt / DurationMs 是运行时间。
	StartedAt  time.Time
	DurationMs int64
}

// Add 累计一条结果。
func (s *Summary) Add(result CaseResult) {
	s.Total += 1
	s.Results = append(s.Results, result)
	switch result.Status {
	case StatusPassed:
		s.Passed += 1
	case StatusFailed:
		s.Failed += 1
	case StatusSkippedR2:
		s.SkippedR2 += 1
	case StatusBlocked:
		s.Blocked += 1
	case StatusSkippedHook:
		s.SkippedHook += 1
	}
}

// RunnerConfig 是 PackRunner 的配置。
type RunnerConfig struct {
	// BaseURL 非空时对运行中服务执行（外部模式）。
	BaseURL string
	// Logf 是可选的进度日志函数。
	Logf func(format string, args ...any)
}

// packState 是 setup 动作可用的状态（token/capture/设备映射）。
type packState struct {
	expand       *ExpandContext
	tokens       map[string]string
	deviceTokens map[string]string
}

// tokenForDevice 返回设备的 app token 明文（seed tokenAliases 已知映射）。
func (s *packState) tokenForDevice(deviceID string) string { return s.deviceTokens[deviceID] }

// primaryDevice 返回账号的首个 app 设备。
func (s *packState) primaryDevice(accountID string) string {
	for deviceID := range s.deviceTokens {
		_ = accountID
		return deviceID
	}
	return "d1"
}

// listenerSpec 是 sseListen 声明（openBefore case 执行前建连）。
type listenerSpec struct {
	ownerCase    string
	openBefore   string
	token        string
	timeoutMs    int
	expectSSE    []any
	hasExpectSSE bool
}

// PackRunner 按顺序执行一个 pack 的全部 case（共享 DB/capture/SSE 监听）。
type PackRunner struct {
	set  *FixtureSet
	pack *Pack
	env  *Env

	baseNow      int64
	tokens       map[string]string
	deviceTokens map[string]string
	captures     map[string]any
	captureFrom  map[string]string
	blockedCases map[string]string
	state        *packState

	listeners      map[string][]listenerSpec // openBefore case → 待建连监听
	ownedListeners map[string]*sseListener   // owner case → 已建连监听
	timeouts       map[string]int            // owner case → 监听超时毫秒
	expects        map[string]listenerSpec   // owner case → 监听声明

	routeCache   map[string]bool
	routeChecked map[string]bool

	setupUndo setupUndo
	packSkip  string
	closed    bool
	logf      func(format string, args ...any)

	// mockClock 是最近一次 mocks 注入的服务端时钟；fixedChallenges 是注入过的固定挑战
	// （nonce → at）。后续 case 若重放同一 nonce（固定签名用例）则沿用该时钟，否则复位到 $now。
	mockClockSet   bool
	mockClockMS    int64
	fixedChallenge map[string]int64
}

// NewPackRunner 构造 pack 执行器（fresh DB + 真实服务；R2 pack 不建服务）。
func NewPackRunner(set *FixtureSet, pack *Pack, runnerConfig RunnerConfig) (*PackRunner, error) {
	logf := runnerConfig.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	runner := &PackRunner{
		set:            set,
		pack:           pack,
		baseNow:        time.Now().UnixMilli(),
		tokens:         make(map[string]string),
		deviceTokens:   make(map[string]string),
		captures:       make(map[string]any),
		captureFrom:    make(map[string]string),
		blockedCases:   make(map[string]string),
		listeners:      make(map[string][]listenerSpec),
		ownedListeners: make(map[string]*sseListener),
		routeCache:     make(map[string]bool),
		routeChecked:   make(map[string]bool),
		fixedChallenge: make(map[string]int64),
		logf:           logf,
	}
	if pack.Phase == "R2" {
		return runner, nil
	}

	external := runnerConfig.BaseURL != ""
	needsSeed := packNeedsSeed(pack)
	if external && needsSeed {
		runner.packSkip = "blocked-by-endpoints: external-mode 无法载入 seed/base（需进程内模式）"
		return runner, nil
	}
	options := EnvOptions{BaseNow: runner.baseNow, BaseURL: runnerConfig.BaseURL}
	if mutator := configMutator(pack); mutator != nil {
		options.MutateConfig = mutator
	}
	env, err := NewEnv(options)
	if err != nil {
		return nil, err
	}
	runner.env = env
	if needsSeed {
		if err := SeedDatabase(env.RawDB(), set.Seed, runner.baseNow); err != nil {
			env.Close()
			return nil, err
		}
	}
	runner.loadTokens()
	runner.state = &packState{expand: runner.expandContext(false), tokens: runner.tokens, deviceTokens: runner.deviceTokens}
	runner.loadListenerSpecs()
	// harness 域整体未实现时，整个 pack 标注 blocked（不逐 case 制造级联失败）。
	if strings.HasPrefix(pack.Slug, "harness/") && !external && !runner.routeExists("POST /harnesses") {
		runner.packSkip = "blocked-by-endpoints: /harnesses、/agents 未实现（harness 域整体待补齐，见 contracttest/README.md）"
	}
	return runner, nil
}

// packNeedsSeed 判断 pack 是否依赖 seed/base。
func packNeedsSeed(pack *Pack) bool {
	for _, given := range pack.Given {
		if given == "seed/base" {
			return true
		}
	}
	return false
}

// loadTokens 从 seed 载入 tokenAliases 与设备 token 映射。
func (r *PackRunner) loadTokens() {
	if r.set.Seed == nil {
		return
	}
	aliases := getMap(r.set.Seed.Raw, "tokenAliases")
	for alias, value := range aliases {
		if text, ok := value.(string); ok {
			r.tokens[alias] = text
		}
	}
	for _, item := range getSlice(r.set.Seed.Raw, "tokens") {
		token, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if role := seedID(token, "role"); role == "app" {
			r.deviceTokens[seedID(token, "deviceId")] = seedID(token, "token")
		}
	}
}

// loadListenerSpecs 预扫描 sseListen 声明，按 openBefore 建索引。
func (r *PackRunner) loadListenerSpecs() {
	for _, testCase := range r.pack.Cases {
		if testCase.SSEListen == nil {
			continue
		}
		openBefore := getString(testCase.SSEListen, "openBefore")
		if openBefore == "" {
			openBefore = testCase.Name
		}
		expectSSE, hasExpectSSE := testCase.Expect["sse"]
		spec := listenerSpec{
			ownerCase:    testCase.Name,
			openBefore:   openBefore,
			token:        getString(testCase.SSEListen, "token"),
			timeoutMs:    getInt(testCase.SSEListen, "timeoutMs"),
			hasExpectSSE: hasExpectSSE,
		}
		if hasExpectSSE {
			spec.expectSSE, _ = expectSSE.([]any)
		}
		r.listeners[openBefore] = append(r.listeners[openBefore], spec)
	}
}

// Close 释放 pack 执行器资源（关闭监听连接与临时服务）。
func (r *PackRunner) Close() {
	if r.env == nil {
		return
	}
	for _, listener := range r.ownedListeners {
		listener.close()
	}
	r.env.Close()
}

// Pack 返回当前 pack。
func (r *PackRunner) Pack() *Pack { return r.pack }

// BaseNow 返回本 pack 的基准毫秒时间戳。
func (r *PackRunner) BaseNow() int64 { return r.baseNow }

// expandContext 构造占位符展开上下文。
func (r *PackRunner) expandContext(keepTimeMarkers bool) *ExpandContext {
	return &ExpandContext{Now: r.baseNow, Tokens: r.tokens, Captures: r.captures, KeepTimeMarkers: keepTimeMarkers}
}

// RunCase 顺序执行一个 case（执行状态跨 case 保留）。
func (r *PackRunner) RunCase(testCase *Case) (result CaseResult) {
	result = CaseResult{Pack: r.pack.Slug, Name: testCase.Name}
	defer func() {
		if recovered := recover(); recovered != nil {
			result.Status = StatusFailed
			result.Err = fmt.Sprintf("panic: %v", recovered)
		}
		if r.setupUndo != nil {
			r.setupUndo()
			r.setupUndo = nil
		}
		if r.pack.Phase != "R2" && r.env != nil {
			if listener, ok := r.ownedListeners[testCase.Name]; ok {
				listener.close()
				delete(r.ownedListeners, testCase.Name)
			}
		}
	}()
	if r.pack.Phase == "R2" {
		result.Status = StatusSkippedR2
		result.Reason = "phase=R2 预留（不阻塞 P1）"
		return result
	}
	if r.packSkip != "" {
		result.Status = StatusBlocked
		result.Reason = r.packSkip
		r.blockedCases[testCase.Name] = r.packSkip
		return result
	}
	if err := r.openScheduledListeners(testCase.Name); err != nil {
		result.Status = StatusFailed
		result.Err = err.Error()
		return result
	}
	// blocked 预判（缺失端点 / 依赖缺失能力的 setup / 依赖已 blocked 的前置 case）。
	if reason := r.blockedReason(testCase); reason != "" {
		result.Status = StatusBlocked
		result.Reason = reason
		r.blockedCases[testCase.Name] = reason
		return result
	}
	// 测试钩子：mocks.clockMs / mocks.challenge。
	// 时钟作用域：有 mocks 的 case 生效；后续「重放固定挑战 nonce」的 case 继续沿用，
	// 其余 case 复位到本次运行基准 $now（避免固定过去时钟影响后续 SSE 握手等真实时间语义）。
	if testCase.Mocks == nil && !r.caseReplaysFixedChallenge(testCase) {
		if r.env != nil && !r.env.external {
			r.env.Clock.Set(r.baseNow)
		}
	}
	if err := r.applyMocks(testCase); err != nil {
		result.Status = StatusFailed
		result.Err = fmt.Sprintf("应用 mocks: %v", err)
		return result
	}
	// setup 动作（可执行则真实执行）。
	if testCase.Setup != nil {
		expandedSetup, err := r.expandContext(false).Expand(testCase.Setup)
		if err != nil {
			result.Status = StatusFailed
			result.Err = fmt.Sprintf("展开 setup: %v", err)
			return result
		}
		setupMap, _ := expandedSetup.(map[string]any)
		undo, skipReason, applyErr := r.env.ApplySetup(setupMap, r.state)
		if applyErr != nil {
			result.Status = StatusFailed
			result.Err = fmt.Sprintf("执行 setup: %v", applyErr)
			return result
		}
		r.setupUndo = undo
		if skipReason != "" {
			if strings.HasPrefix(skipReason, "blocked-by-endpoints") {
				result.Status = StatusBlocked
				result.Reason = skipReason
				r.blockedCases[testCase.Name] = skipReason
				return result
			}
			// fixtures README §3：setup 不可执行时该 case 只做 status+code 静态对拍。
			if statusErr := staticStatusAndCodeCheck(testCase); statusErr != nil {
				result.Status = StatusFailed
				result.Err = "setup 不可执行且 status+code 静态对拍失败: " + statusErr.Error()
				return result
			}
			result.Status = StatusPassed
			result.Detail = "static-status-code（" + skipReason + "）"
			return result
		}
	}
	// 纯静态用例（auth/01 向量、sse/01 帧契约、纯枚举）。
	if testCase.Vector != nil {
		return r.runVectorCase(testCase)
	}
	if !testCase.HasRequest {
		return r.runNoRequestCase(testCase)
	}
	return r.runRequestCase(testCase)
}

// staticStatusAndCodeCheck 对 setup 不可执行的 case 做 status+code 静态对拍
// （fixtures README §3：不可执行时只做「status+code」静态对拍；错误码必须在实现矩阵内且状态码一致）。
func staticStatusAndCodeCheck(testCase *Case) error {
	expectedStatus := testCase.ExpectedStatus()
	expectedCode := testCase.ExpectedCode()
	if expectedStatus == 0 || expectedCode == "" {
		return fmt.Errorf("用例缺少可静态对拍的 status/code")
	}
	actualStatus := api.StatusForCode(expectedCode)
	if actualStatus != expectedStatus {
		return fmt.Errorf("code %q 在实现矩阵中映射 %d，期望 %d", expectedCode, actualStatus, expectedStatus)
	}
	return nil
}

// runVectorCase 执行纯密码学向量用例。
func (r *PackRunner) runVectorCase(testCase *Case) CaseResult {
	result := CaseResult{Pack: r.pack.Slug, Name: testCase.Name}
	if err := validateAuthMaterials(r.pack); err != nil {
		result.Status = StatusFailed
		result.Err = err.Error()
		return result
	}
	roots, err := evalVectorCase(testCase)
	if err != nil {
		result.Status = StatusFailed
		result.Err = err.Error()
		return result
	}
	roots.Expand = r.expandContext(false)
	if err := runAsserts(testCase.Asserts, roots); err != nil {
		result.Status = StatusFailed
		result.Err = err.Error()
		return result
	}
	result.Status = StatusPassed
	result.Detail = "static-vector"
	return result
}

// runNoRequestCase 执行无 HTTP 请求的用例（静态帧契约 / 枚举 / 纯 SSE 监听断言）。
func (r *PackRunner) runNoRequestCase(testCase *Case) CaseResult {
	result := CaseResult{Pack: r.pack.Slug, Name: testCase.Name}
	expect := testCase.Expect
	// 纯 sseListen 断言（无 request：监听连接在 openBefore case 前建立，此 case 只等待并断言帧）。
	if testCase.SSEListen != nil && r.hasListenerAssertion(testCase) {
		expandedExpect, err := r.expandContext(true).Expand(expect)
		if err != nil {
			result.Status = StatusFailed
			result.Err = fmt.Sprintf("展开 expect: %v", err)
			return result
		}
		expectMap, _ := expandedExpect.(map[string]any)
		frames, sseErr := r.evaluateSSEListener(testCase, expectMap)
		if sseErr != nil {
			result.Status = StatusFailed
			result.Err = sseErr.Error()
			return result
		}
		if err := runAsserts(testCase.Asserts, &assertRoots{Frames: framesByKind(frames), Expand: r.expandContext(false)}); err != nil {
			result.Status = StatusFailed
			result.Err = err.Error()
			return result
		}
		result.Status = StatusPassed
		return result
	}
	if len(testCase.Frames) > 0 || getMap(expect, "wire") != nil || getMap(expect, "order") != nil {
		roots, err := evalStaticFramesCase(r.pack, testCase, r.expandContext(false))
		if err != nil {
			result.Status = StatusFailed
			result.Err = err.Error()
			return result
		}
		roots.Expand = r.expandContext(false)
		if err := runAsserts(testCase.Asserts, roots); err != nil {
			result.Status = StatusFailed
			result.Err = err.Error()
			return result
		}
		result.Status = StatusPassed
		result.Detail = "static-frames"
		return result
	}
	if enum := getMap(expect, "enum"); enum != nil {
		if err := evalEnum(enum); err != nil {
			result.Status = StatusFailed
			result.Err = err.Error()
			return result
		}
		result.Status = StatusPassed
		result.Detail = "static-enum"
		return result
	}
	result.Status = StatusFailed
	result.Err = "用例既无 request 也无可执行的静态断言"
	return result
}

// runRequestCase 执行 HTTP/SSE 请求用例。
func (r *PackRunner) runRequestCase(testCase *Case) CaseResult {
	result := CaseResult{Pack: r.pack.Slug, Name: testCase.Name}
	prepared, expandedJSON, err := r.prepareRequest(testCase)
	if err != nil {
		if reason := r.dependencyBlocked(testCase, err); reason != "" {
			result.Status = StatusBlocked
			result.Reason = reason
			r.blockedCases[testCase.Name] = reason
			return result
		}
		result.Status = StatusFailed
		result.Err = fmt.Sprintf("展开请求: %v", err)
		return result
	}
	// signWith 在请求 JSON 展开之后注入签名。
	if testCase.SignWith != nil {
		if err := r.applySignWith(testCase, expandedJSON); err != nil {
			result.Status = StatusFailed
			result.Err = fmt.Sprintf("signWith: %v", err)
			return result
		}
	}
	prepared.JSONBody = expandedJSON

	expectedStatus := testCase.ExpectedStatus()
	streamMode := strings.HasPrefix(prepared.Path, "/stream") && (expectedStatus == 0 || expectedStatus == 200)
	expectedFrames, framesErr := r.expandExpectedFrames(testCase)
	if framesErr != nil {
		result.Status = StatusFailed
		result.Err = fmt.Sprintf("展开期望帧: %v", framesErr)
		return result
	}
	stop := streamStopPredicate(prepared.Path)
	timeout := 8 * time.Second
	if !strings.Contains(prepared.Path, "since=") {
		timeout = 3 * time.Second
	}
	response, err := r.env.Execute(prepared, streamMode, stop, timeout)
	if err != nil {
		result.Status = StatusFailed
		result.Err = fmt.Sprintf("执行请求: %v", err)
		return result
	}

	// 期望断言（expect）。
	expandedExpect, err := r.expandContext(true).Expand(testCase.Expect)
	if err != nil {
		result.Status = StatusFailed
		result.Err = fmt.Sprintf("展开 expect: %v", err)
		return result
	}
	expectMap, _ := expandedExpect.(map[string]any)
	if err := evaluateHTTPExpectations(expectMap, response); err != nil {
		result.Status = StatusFailed
		result.Err = err.Error()
		return result
	}
	if len(expectedFrames) > 0 {
		if err := matchFrames(expectedFrames, response.Frames); err != nil {
			result.Status = StatusFailed
			result.Err = fmt.Sprintf("frames 断言: %v（status=%d, frames=%s）", err, response.Status, describeFrames(response.Frames))
			return result
		}
	}
	if forbidden := getSlice(expectMap, "forbiddenKinds"); len(forbidden) > 0 {
		if err := checkForbiddenKinds(forbidden, response.Frames); err != nil {
			result.Status = StatusFailed
			result.Err = err.Error()
			return result
		}
	}

	// sseListen 断言（监听连接在 openBefore case 前建立）。
	sseFrames := response.Frames
	if r.hasListenerAssertion(testCase) {
		frames, sseErr := r.evaluateSSEListener(testCase, expectMap)
		if sseErr != nil {
			result.Status = StatusFailed
			result.Err = sseErr.Error()
			return result
		}
		sseFrames = frames
	}
	// asserts DSL（json/frames 根）。
	assertExpand := r.expandContext(false)
	roots := &assertRoots{JSON: response.JSON, Frames: framesByKind(sseFrames), Expand: assertExpand}
	if err := runAsserts(testCase.Asserts, roots); err != nil {
		result.Status = StatusFailed
		result.Err = err.Error()
		return result
	}
	// capture 变量注入。
	if err := r.applyCaptures(testCase, response); err != nil {
		result.Status = StatusFailed
		result.Err = fmt.Sprintf("capture: %v", err)
		return result
	}
	result.Status = StatusPassed
	return result
}

// prepareRequest 展开请求（method/path/headers/body）。
func (r *PackRunner) prepareRequest(testCase *Case) (PreparedRequest, any, error) {
	request := testCase.Request
	expand := r.expandContext(false)
	prepared := PreparedRequest{Method: strings.ToUpper(getString(request, "method")), Headers: map[string]string{}}
	if prepared.Method == "" {
		prepared.Method = "GET"
	}
	pathValue, err := expand.Expand(getString(request, "path"))
	if err != nil {
		return prepared, nil, err
	}
	prepared.Path, _ = pathValue.(string)
	if rawHeaders := getMap(request, "headers"); rawHeaders != nil {
		expandedHeaders, err := expand.Expand(rawHeaders)
		if err != nil {
			return prepared, nil, err
		}
		headerMap, _ := expandedHeaders.(map[string]any)
		for name, value := range headerMap {
			rendered, renderErr := placeholderString(value)
			if renderErr != nil {
				return prepared, nil, fmt.Errorf("请求头 %s: %w", name, renderErr)
			}
			prepared.Headers[name] = rendered
		}
	}
	var expandedJSON any
	switch {
	case request["json"] != nil:
		value, err := expand.Expand(request["json"])
		if err != nil {
			return prepared, nil, err
		}
		expandedJSON = value
		prepared.BodyKind = "json"
	case request["bodyRaw"] != nil:
		value, err := expand.Expand(request["bodyRaw"])
		if err != nil {
			return prepared, nil, err
		}
		text, _ := value.(string)
		prepared.BodyKind = "raw"
		prepared.RawBody = []byte(text)
	case request["bodyBase64"] != nil:
		encoded := getString(request, "bodyBase64")
		decoded, decodeErr := decodeStandardBase64(encoded)
		if decodeErr != nil {
			decoded, decodeErr = base64URLEncoding.DecodeString(strings.TrimRight(encoded, "="))
			if decodeErr != nil {
				return prepared, nil, fmt.Errorf("解码 bodyBase64: %w", decodeErr)
			}
		}
		prepared.BodyKind = "base64"
		prepared.RawBody = decoded
	case request["bodySynthetic"] != nil:
		synthetic := getMap(request, "bodySynthetic")
		length, ok := asInt(synthetic["length"])
		if !ok || length < 0 {
			return prepared, nil, fmt.Errorf("bodySynthetic.length 非法")
		}
		prepared.BodyKind = "synthetic"
		prepared.SyntheticLen = length
	}
	// 模拟真实客户端：非「缺 Content-Length」负例时按 body 长度自动带 Content-Length。
	headerHasLength := false
	for name := range prepared.Headers {
		if strings.EqualFold(name, "Content-Length") {
			headerHasLength = true
			break
		}
	}
	if !headerHasLength && prepared.BodyKind != "" && prepared.BodyKind != "synthetic" &&
		!strings.Contains(testCase.Name, "missing-content-length") {
		switch prepared.BodyKind {
		case "base64":
			prepared.DeclaredLength = int64(len(prepared.RawBody))
		case "raw":
			prepared.DeclaredLength = int64(len(prepared.RawBody))
		}
	}
	return prepared, expandedJSON, nil
}

// applySignWith 用公开测试 seed 计算签名并注入请求 JSON 的指定路径。
func (r *PackRunner) applySignWith(testCase *Case, expandedJSON any) error {
	signWith := testCase.SignWith
	seedHex := getString(signWith, "seedHex")
	canonicalTemplate := getString(signWith, "canonical")
	if seedHex == "" || canonicalTemplate == "" {
		return fmt.Errorf("signWith 缺少 seedHex/canonical")
	}
	seed, err := hex.DecodeString(seedHex)
	if err != nil || len(seed) != ed25519.SeedSize {
		return fmt.Errorf("signWith.seedHex 非法: %v", err)
	}
	canonical, err := r.expandContext(false).StringSubstitute(canonicalTemplate)
	if err != nil {
		return fmt.Errorf("展开 canonical: %w", err)
	}
	signature := ed25519.Sign(ed25519.NewKeyFromSeed(seed), []byte(canonical))
	inject := getString(signWith, "inject")
	if inject == "" {
		inject = "request.json.signature"
	}
	body, ok := expandedJSON.(map[string]any)
	if !ok {
		return fmt.Errorf("signWith 需要 JSON 请求体")
	}
	// inject 形如 request.json.signature / request.json.proof.signature（v0.4 注册恢复公钥持有证明）；
	// 支持任意深度嵌套对象路径。
	parts := strings.Split(inject, ".")
	if len(parts) < 3 || parts[1] != "json" || (parts[0] != "request" && parts[0] != "probe") {
		return fmt.Errorf("signWith.inject 路径非法: %q", inject)
	}
	target := body
	for _, key := range parts[2 : len(parts)-1] {
		child, ok := target[key].(map[string]any)
		if !ok {
			child = map[string]any{}
			target[key] = child
		}
		target = child
	}
	target[parts[len(parts)-1]] = encodeBase64URL(signature)
	return nil
}

// caseReplaysFixedChallenge 判断 case 是否重放之前注入的固定挑战（mocks.challenge 的 nonce），
// 这类 case 必须沿用注入时的服务端时钟，否则挑战会被判过期。
func (r *PackRunner) caseReplaysFixedChallenge(testCase *Case) bool {
	if len(r.fixedChallenge) == 0 || testCase.Request == nil {
		return false
	}
	if body := getMap(testCase.Request, "json"); body != nil {
		if nonce := getString(body, "nonce"); nonce != "" {
			if _, ok := r.fixedChallenge[nonce]; ok {
				return true
			}
		}
	}
	if testCase.SignWith != nil {
		canonical := getString(testCase.SignWith, "canonical")
		for nonce := range r.fixedChallenge {
			if strings.Contains(canonical, nonce) {
				return true
			}
		}
	}
	return false
}

// applyMocks 应用 mocks.clockMs / mocks.challenge（真实注入服务端时钟与挑战 nonce）。
func (r *PackRunner) applyMocks(testCase *Case) error {
	if testCase.Mocks == nil {
		return nil
	}
	clockSet := false
	if rawClock, ok := testCase.Mocks["clockMs"]; ok {
		expanded, err := r.expandContext(false).Expand(rawClock)
		if err != nil {
			return fmt.Errorf("clockMs: %w", err)
		}
		millis, ok := asInt(expanded)
		if !ok {
			return fmt.Errorf("clockMs 必须是整数，实际 %v", expanded)
		}
		r.env.Clock.Set(millis)
		r.mockClockSet = true
		r.mockClockMS = millis
		clockSet = true
	}
	challenge := getMap(testCase.Mocks, "challenge")
	if challenge == nil {
		return nil
	}
	nonce := getString(challenge, "nonce")
	at, _ := asInt(challenge["at"])
	expiresAt, _ := asInt(challenge["expiresAt"])
	if nonce == "" {
		return fmt.Errorf("mocks.challenge 缺少 nonce")
	}
	if !clockSet && at != 0 {
		r.env.Clock.Set(at)
		r.mockClockSet = true
		r.mockClockMS = at
	}
	r.fixedChallenge[nonce] = at
	requestPath := ""
	if testCase.Request != nil {
		requestPath = getString(testCase.Request, "path")
	}
	if strings.HasSuffix(requestPath, "/auth/challenge") {
		nonceBytes, err := decodeBase64URL(nonce)
		if err != nil {
			return fmt.Errorf("mocks.challenge.nonce 非法: %w", err)
		}
		// /auth/challenge 返回的 nonce 来自 CSPRNG：注入前缀固定字节 + 之后随机。
		return r.env.SetAuthRandom(io.MultiReader(strings.NewReader(string(nonceBytes)), rand.Reader))
	}
	// 直接登录用例：把固定挑战写入服务端挑战表（key = 请求体 accountId/deviceId）。
	accountID, deviceID := "", ""
	if requestBody := getMap(testCase.Request, "json"); requestBody != nil {
		accountID = getString(requestBody, "accountId")
		deviceID = getString(requestBody, "deviceId")
	}
	if accountID == "" || deviceID == "" {
		return fmt.Errorf("mocks.challenge 无法确定 accountId/deviceId")
	}
	r.env.Auth.Challenges().Seed(auth.Challenge{
		AccountID: accountID,
		DeviceID:  deviceID,
		Nonce:     nonce,
		At:        at,
		ExpiresAt: expiresAt,
	})
	return nil
}

// openScheduledListeners 在 openBefore case 执行前建立 sseListen 连接。
func (r *PackRunner) openScheduledListeners(caseName string) error {
	specs := r.listeners[caseName]
	for _, spec := range specs {
		token, err := r.expandContext(false).ExpandString(spec.token)
		if err != nil {
			return fmt.Errorf("展开 sseListen.token: %w", err)
		}
		tokenText, _ := token.(string)
		listener, err := r.env.startSSEListener(tokenText)
		if err != nil {
			return err
		}
		r.ownedListeners[spec.ownerCase] = listener
		if spec.timeoutMs == 0 {
			spec.timeoutMs = 2000
		}
		// 记录超时参数到 ownedListeners 旁路映射（复用 owner case 查找）。
		specCopy := spec
		r.listenerTimeouts()[spec.ownerCase] = specCopy.timeoutMs
		r.listenerExpects()[spec.ownerCase] = spec
	}
	return nil
}

// listenerTimeouts 是 owner case → 超时毫秒的旁路映射。
func (r *PackRunner) listenerTimeouts() map[string]int {
	if r.timeouts == nil {
		r.timeouts = make(map[string]int)
	}
	return r.timeouts
}

// listenerExpects 是 owner case → 监听声明。
func (r *PackRunner) listenerExpects() map[string]listenerSpec {
	if r.expects == nil {
		r.expects = make(map[string]listenerSpec)
	}
	return r.expects
}

// hasListenerAssertion 判断当前 case 是否需要 sseListen 断言。
func (r *PackRunner) hasListenerAssertion(testCase *Case) bool {
	if testCase.SSEListen == nil {
		return false
	}
	_, exists := r.ownedListeners[testCase.Name]
	return exists
}

// evaluateSSEListener 等待并断言 sseListen 收集的帧。
func (r *PackRunner) evaluateSSEListener(testCase *Case, expectMap map[string]any) ([]map[string]any, error) {
	listener := r.ownedListeners[testCase.Name]
	if listener == nil {
		return nil, fmt.Errorf("sseListen 连接未建立")
	}
	spec := r.listenerExpects()[testCase.Name]
	timeout := time.Duration(r.listenerTimeouts()[testCase.Name]) * time.Millisecond
	expectedRaw, hasExpected := expectMap["sse"]
	var frames []map[string]any
	if hasExpected {
		expectedFrames, _ := expectedRaw.([]any)
		if len(expectedFrames) == 0 {
			frames, _ = listener.waitFull(timeout)
		} else {
			frames, _ = listener.waitForExpected(expectedFrames, timeout)
		}
	} else {
		frames, _ = listener.waitFull(timeout)
	}
	_ = spec
	nonHello := nonHelloFrames(frames)
	// expect.forbiddenKinds（窗口内禁帧）。
	if forbidden := getSlice(expectMap, "forbiddenKinds"); len(forbidden) > 0 {
		if err := checkForbiddenKinds(forbidden, frames); err != nil {
			return frames, err
		}
	}
	if hasExpected {
		expectedFrames, _ := expectedRaw.([]any)
		if len(expectedFrames) == 0 {
			if len(nonHello) != 0 {
				return frames, fmt.Errorf("sse: 期望窗口内无帧，实际收到 %d 帧（%v）", len(nonHello), frameKinds(nonHello))
			}
		} else if err := matchFrames(expectedFrames, frames); err != nil {
			return frames, fmt.Errorf("sse: %w", err)
		}
	}
	return frames, nil
}

// frameKinds 返回帧 kind 列表（错误信息用）。
func frameKinds(frames []map[string]any) []string {
	kinds := make([]string, 0, len(frames))
	for _, frame := range frames {
		kinds = append(kinds, getString(frame, "kind"))
	}
	return kinds
}

// expandExpectedFrames 展开 frames pack 的期望帧（$now/占位符）。
func (r *PackRunner) expandExpectedFrames(testCase *Case) ([]any, error) {
	if len(testCase.Frames) == 0 {
		return nil, nil
	}
	expanded, err := r.expandContext(true).Expand(testCase.Frames)
	if err != nil {
		return nil, err
	}
	frames, _ := expanded.([]any)
	return frames, nil
}

// applyCaptures 从响应 JSON 取值写入 capture 变量。
func (r *PackRunner) applyCaptures(testCase *Case, response *Response) error {
	for name, path := range testCase.Capture {
		const prefix = "json."
		if !strings.HasPrefix(path, prefix) {
			return fmt.Errorf("不支持的 capture 路径 %q（仅 json.*）", path)
		}
		if !response.HasJSON {
			return fmt.Errorf("capture %s: 响应不是 JSON", name)
		}
		value, exists := resolvePath(response.JSON, strings.TrimPrefix(path, prefix))
		if !exists {
			return fmt.Errorf("capture %s: 响应路径 %q 不存在", name, path)
		}
		r.captures[name] = value
		r.captureFrom[name] = testCase.Name
	}
	return nil
}

// blockedReason 判断 case 是否因缺失端点/能力/前置 blocked 而无法执行。
func (r *PackRunner) blockedReason(testCase *Case) string {
	for _, dependency := range testCase.DependsOn {
		if reason, blocked := r.blockedCases[dependency]; blocked {
			return "blocked-by-endpoints: 依赖的前置 case " + dependency + " 未执行（" + reason + "）"
		}
	}
	// setup 动作依赖的端点域。
	if setup := testCase.Setup; setup != nil {
		action := getString(setup, "action")
		var requiredRoute string
		switch action {
		case "createGroup":
			requiredRoute = "POST /groups"
		case "createSecondHarness", "fillHarnesses":
			requiredRoute = "POST /harnesses"
		}
		if requiredRoute != "" && !r.routeExists(requiredRoute) {
			return "blocked-by-endpoints: setup." + action + " 依赖未实现端点 " + requiredRoute
		}
	}
	// 请求路径是否命中未实现端点。
	if testCase.HasRequest {
		method := strings.ToUpper(getString(testCase.Request, "method"))
		path := probePath(r.substituteForProbe(getString(testCase.Request, "path")))
		if !r.routeExists(method + " " + path) {
			expectedStatus := testCase.ExpectedStatus()
			expectedCode := testCase.ExpectedCode()
			if !(expectedStatus == 404 && (expectedCode == "not_found" || expectedCode == "")) {
				return fmt.Sprintf("blocked-by-endpoints: %s %s 未实现（fixtures 期望 %d %s）", method, path, expectedStatus, expectedCode)
			}
		}
	}
	return ""
}

// routeExists 判断 method+path 是否注册（未认证探测：未注册路由返回 404 not_found）。
func (r *PackRunner) routeExists(methodAndPath string) bool {
	if r.env == nil || r.env.external {
		return true
	}
	if r.routeChecked[methodAndPath] {
		return r.routeCache[methodAndPath]
	}
	r.routeChecked[methodAndPath] = true
	parts := strings.SplitN(methodAndPath, " ", 2)
	method, path := "GET", methodAndPath
	if len(parts) == 2 {
		method, path = parts[0], parts[1]
	}
	prepared := PreparedRequest{Method: method, Path: path, BodyKind: "none"}
	response, err := r.env.Execute(prepared, false, nil, 0)
	if err != nil {
		r.routeCache[methodAndPath] = true
		return true
	}
	if response.Status == 404 && response.HasJSON {
		object, _ := response.JSON.(map[string]any)
		if getString(object, "code") == "not_found" {
			r.routeCache[methodAndPath] = false
			return false
		}
	}
	r.routeCache[methodAndPath] = true
	return true
}

// probePath 去掉 query 并替换路径参数占位符。
func probePath(path string) string {
	if index := strings.IndexByte(path, '?'); index >= 0 {
		path = path[:index]
	}
	return path
}

// substituteForProbe 把路径中的占位符替换为安全占位值（仅用于路由探测）。
func (r *PackRunner) substituteForProbe(path string) string {
	return PlaceholderPattern.ReplaceAllStringFunc(path, func(match string) string {
		name := strings.TrimSuffix(strings.TrimPrefix(match, "${"), "}")
		if value, ok := r.captures[name]; ok {
			if text, isString := value.(string); isString && text != "" {
				return text
			}
			if number, isNumber := asInt(value); isNumber {
				return fmt.Sprintf("%d", number)
			}
		}
		return "x"
	})
}

// dependencyBlocked 在展开失败时判断是否由前置 blocked case 的 capture 缺失导致。
func (r *PackRunner) dependencyBlocked(testCase *Case, expandErr error) string {
	text := expandErr.Error()
	index := strings.Index(text, "未知占位符 ${")
	if index < 0 {
		return ""
	}
	rest := text[index+len("未知占位符 ${"):]
	end := strings.IndexByte(rest, '}')
	if end < 0 {
		return ""
	}
	name := rest[:end]
	source, exists := r.captureFrom[name]
	if !exists {
		// capture 声明在后续 blocked 用例（依赖前置 blocked）时也可能缺失。
		for _, candidate := range r.pack.Cases {
			if candidate.Capture == nil {
				continue
			}
			if _, ok := candidate.Capture[name]; ok {
				if reason, blocked := r.blockedCases[candidate.Name]; blocked {
					return "blocked-by-endpoints: 依赖的前置 case " + candidate.Name + " 未执行（" + reason + "）"
				}
			}
		}
		return ""
	}
	if reason, blocked := r.blockedCases[source]; blocked {
		return "blocked-by-endpoints: 依赖的前置 case " + source + " 未执行（" + reason + "）"
	}
	return ""
}

// ------------------------------------------------ 期望断言（HTTP）

// evaluateHTTPExpectations 断言 HTTP 响应（status/ok/json/jsonExact/jsonKeys/jsonAbsent/details/headers/sha256）。
func evaluateHTTPExpectations(expect map[string]any, response *Response) error {
	if expect == nil {
		return nil
	}
	if statusValue, ok := expect["status"]; ok {
		expectedStatus, _ := asInt(statusValue)
		if response.Status != int(expectedStatus) {
			return fmt.Errorf("status = %d，期望 %d（body=%s）", response.Status, expectedStatus, truncateBody(response.Body))
		}
	}
	if okValue, ok := expect["ok"].(bool); ok {
		if !response.HasJSON {
			return fmt.Errorf("expect.ok 需要 JSON 响应")
		}
		actualOK, _ := response.JSON.(map[string]any)["ok"].(bool)
		if actualOK != okValue {
			return fmt.Errorf("ok = %v，期望 %v（body=%s）", actualOK, okValue, truncateBody(response.Body))
		}
	}
	if expectedJSON := getMap(expect, "json"); expectedJSON != nil {
		if !response.HasJSON {
			return fmt.Errorf("expect.json 需要 JSON 响应（body=%s）", truncateBody(response.Body))
		}
		if err := compareJSON("json", expectedJSON, response.JSON); err != nil {
			return err
		}
	}
	if expectedExact := getMap(expect, "jsonExact"); expectedExact != nil {
		if !response.HasJSON {
			return fmt.Errorf("expect.jsonExact 需要 JSON 响应")
		}
		if err := compareJSONExact("json", expectedExact, response.JSON); err != nil {
			return err
		}
	}
	if jsonKeys := getMap(expect, "jsonKeys"); jsonKeys != nil {
		if err := checkJSONKeys("json", jsonKeys, response.JSON); err != nil {
			return err
		}
	}
	if absent := getSlice(expect, "jsonAbsent"); len(absent) > 0 {
		if !response.HasJSON {
			return fmt.Errorf("expect.jsonAbsent 需要 JSON 响应")
		}
		if err := checkJSONAbsent(response.JSON, absent); err != nil {
			return err
		}
	}
	if details := getMap(expect, "details"); details != nil {
		if !response.HasJSON {
			return fmt.Errorf("expect.details 需要 JSON 响应")
		}
		object, _ := response.JSON.(map[string]any)
		actualDetails, exists := object["details"]
		if !exists {
			return fmt.Errorf("expect.details: 响应缺少 details")
		}
		if err := compareJSON("json.details", details, actualDetails); err != nil {
			return err
		}
	}
	if headers := getMap(expect, "headers"); headers != nil {
		if err := checkHeaders(headers, response.Header, response.ContentLength); err != nil {
			return err
		}
	}
	if expectedSHA, ok := expect["expectBodySha256"].(string); ok && expectedSHA != "" {
		if err := checkBodySHA256(expectedSHA, response.Body); err != nil {
			return err
		}
	}
	return nil
}

// truncateBody 截断错误信息中的响应体。
func truncateBody(body []byte) string {
	const limit = 300
	if len(body) <= limit {
		return string(body)
	}
	return string(body[:limit]) + "..."
}

// ------------------------------------------------ 配置映射

// configMutator 把 pack.precondition.config 映射为配置修改函数。
func configMutator(pack *Pack) func(*config.Config) {
	values := getMap(pack.Precondition, "config")
	if len(values) == 0 {
		return nil
	}
	return func(cfg *config.Config) { applyConfigKeys(cfg, values) }
}

// applyConfigKeys 应用 fixtures precondition/setup 的 dotted 配置键。
func applyConfigKeys(cfg *config.Config, values map[string]any) {
	for key, value := range values {
		switch key {
		case "registration.mode":
			cfg.Registration.Mode = valueString(value)
		case "registration.maxAccounts":
			cfg.Registration.MaxAccounts = valueInt(value)
		case "auth.maxDevicesPerAccount":
			cfg.Auth.MaxDevicesPerAccount = valueInt(value)
		case "auth.nonceTtlMs":
			cfg.Auth.NonceTTLMs = int64(valueInt(value))
		case "auth.challengeIpPerMin":
			cfg.Auth.ChallengeIPPerMin = valueInt(value)
		case "auth.loginIpPerMin":
			cfg.Auth.LoginIPPerMin = valueInt(value)
		case "auth.loginAccountPerWindow":
			cfg.Auth.LoginAccountPerWindow = valueInt(value)
		case "auth.recoverIpPerHour":
			cfg.Auth.RecoverIPPerHour = valueInt(value)
		case "auth.recoverGlobalPerHour":
			cfg.Auth.RecoverGlobalPerHour = valueInt(value)
		case "auth.deviceRequestCreateIpPerMin":
			cfg.Auth.DeviceRequestCreateIPPerMin = valueInt(value)
		case "auth.deviceRequestCreateIpPerHour":
			cfg.Auth.DeviceRequestCreateIPPerHour = valueInt(value)
		case "auth.deviceRequestCreateGlobalPerHour":
			cfg.Auth.DeviceRequestCreateGlobalPerHour = valueInt(value)
		case "auth.deviceRequestCreateHarnessIpPerHour":
			cfg.Auth.DeviceRequestCreateHarnessIPPerHour = valueInt(value)
		case "auth.deviceRequestPollPerMin":
			cfg.Auth.DeviceRequestPollPerMin = valueInt(value)
		case "auth.deviceRequestTrustedPerMin":
			cfg.Auth.DeviceRequestTrustedPerMin = valueInt(value)
		case "auth.deviceRequestAccountFailurePerHour":
			cfg.Auth.DeviceRequestAccountFailurePerHour = valueInt(value)
		case "files.fileMaxBytes":
			cfg.Limits.FileMaxBytes = int64(valueInt(value))
		case "files.attachmentQuotaBytes":
			cfg.Limits.AttachmentQuotaBytes = int64(valueInt(value))
		case "files.attachmentPendingTtlMs":
			cfg.Limits.AttachmentPendingTTLMs = int64(valueInt(value))
		case "files.driveFileMaxBytes":
			cfg.Limits.DriveFileMaxBytes = int64(valueInt(value))
		case "files.driveQuotaBytes":
			cfg.Limits.DriveQuotaBytes = int64(valueInt(value))
		case "files.driveListLimitDefault":
			cfg.Limits.DriveListLimit.Default = valueInt(value)
		case "files.driveListLimitMax":
			cfg.Limits.DriveListLimit.Max = valueInt(value)
		}
	}
}

// valueString 取字符串值。
func valueString(value any) string {
	text, _ := value.(string)
	return text
}

// valueInt 取整数值。
func valueInt(value any) int {
	number, _ := asInt(value)
	return int(number)
}

// ------------------------------------------------ 运行入口

// RunOptions 是 Run 的配置。
type RunOptions struct {
	// FixturesDir 是 fixtures 根目录。
	FixturesDir string
	// BaseURL 非空时对运行中服务执行。
	BaseURL string
	// PackFilter 是 pack slug 子串过滤（空表示全部）。
	PackFilter string
	// CaseFilter 是 case 名子串过滤（空表示全部）。
	CaseFilter string
	// Logf 是进度日志。
	Logf func(format string, args ...any)
}

// Run 加载 fixtures 并顺序执行全部 pack，返回统计（命令行入口用）。
func Run(options RunOptions) (*Summary, error) {
	startedAt := time.Now()
	set, err := LoadFixtures(options.FixturesDir)
	if err != nil {
		return nil, err
	}
	summary := &Summary{FixturesVersion: FixturesVersion, BaseURL: options.BaseURL, StartedAt: startedAt}
	logf := options.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	for _, pack := range set.Packs {
		if options.PackFilter != "" && !strings.Contains(pack.Slug, options.PackFilter) {
			continue
		}
		runner, err := NewPackRunner(set, pack, RunnerConfig{BaseURL: options.BaseURL, Logf: logf})
		if err != nil {
			return nil, fmt.Errorf("构造 pack %s 执行器: %w", pack.Slug, err)
		}
		logf("pack %s（%d case）", pack.Slug, len(pack.Cases))
		for _, testCase := range pack.Cases {
			if options.CaseFilter != "" && !strings.Contains(testCase.Name, options.CaseFilter) {
				continue
			}
			result := runner.RunCase(testCase)
			summary.Add(result)
			if result.Status == StatusFailed {
				logf("FAIL %s/%s: %s", pack.Slug, testCase.Name, result.Err)
			}
		}
		runner.Close()
	}
	summary.DurationMs = time.Since(startedAt).Milliseconds()
	return summary, nil
}

// WriteJSON 把统计写入 JSON 文件（tmp/fixtures-run.json）。
func (s *Summary) WriteJSON(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	payload := map[string]any{
		"fixturesVersion": s.FixturesVersion,
		"baseUrl":         s.BaseURL,
		"startedAt":       s.StartedAt.Format(time.RFC3339),
		"durationMs":      s.DurationMs,
		"total":           s.Total,
		"passed":          s.Passed,
		"failed":          s.Failed,
		"skippedR2":       s.SkippedR2,
		"blocked":         s.Blocked,
		"skippedHook":     s.SkippedHook,
		"results":         s.Results,
	}
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o600)
}

// streamStopPredicate 返回 /stream 读帧停止条件：
//   - 带 since 的重连：收到 state{reason:replay_complete} 即停（补发边界）；
//   - 无 since：收到首帧 hello 即停（避免等心跳）。
func streamStopPredicate(path string) func(frames []map[string]any) bool {
	hasSince := strings.Contains(path, "since=")
	if hasSince {
		return func(frames []map[string]any) bool {
			for _, frame := range frames {
				if getString(frame, "kind") == "state" && getString(frame, "reason") == "replay_complete" {
					return true
				}
			}
			return false
		}
	}
	return func(frames []map[string]any) bool { return len(frames) > 0 }
}

// packSubtestName 返回 pack 的 go test 子测试名（保留层级：auth/02-register-login）。
func packSubtestName(pack *Pack) string { return pack.Slug }

// getenv 读取环境变量（测试输出路径覆盖用）。
func getenv(name string) string { return os.Getenv(name) }

// decodeStandardBase64 解码 fixtures 的 bodyBase64（标准/URL、带/不带填充均可）。
func decodeStandardBase64(encoded string) ([]byte, error) {
	encodings := []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding}
	var lastErr error
	for _, encoding := range encodings {
		decoded, err := encoding.DecodeString(encoded)
		if err == nil {
			return decoded, nil
		}
		lastErr = err
	}
	return nil, lastErr
}
