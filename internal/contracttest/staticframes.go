package contracttest

import (
	"fmt"
	"regexp"
	"strings"

	"pod-server-go/internal/config"
	"pod-server-go/internal/sse"
)

// messageIDPattern 是冻结的 messageId 格式（草案 §4.2：m{n}）。
var messageIDPattern = regexp.MustCompile(`^m[0-9]+$`)

// evalStaticFramesCase 执行 frames pack 的静态契约用例（sse/01）：帧黄金样例、枚举、线格式与顺序。
func evalStaticFramesCase(pack *Pack, testCase *Case, expand *ExpandContext) (*assertRoots, error) {
	expect := testCase.Expect
	// 帧黄金样例：先展开 $now，再逐帧按实现帧类型校验形状。
	expandedFramesValue, err := expand.Expand(testCase.Frames)
	if err != nil {
		return nil, fmt.Errorf("展开 frames: %w", err)
	}
	expandedFrames, _ := expandedFramesValue.([]any)
	for index, item := range expandedFrames {
		frame, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("frames[%d] 不是对象", index)
		}
		if err := validateGoldenFrame(pack, frame); err != nil {
			return nil, fmt.Errorf("frames[%d]: %w", index, err)
		}
	}
	// expect.enum：枚举全集对拍。
	if enum := getMap(expect, "enum"); enum != nil {
		if err := evalEnum(enum); err != nil {
			return nil, err
		}
	}
	// expect.wire：线格式契约。
	if wire := getMap(expect, "wire"); wire != nil {
		if err := validateWireContract(pack, wire); err != nil {
			return nil, err
		}
	}
	// expect.order：帧顺序契约。
	if order := getMap(expect, "order"); order != nil {
		if err := validateOrderContract(order); err != nil {
			return nil, err
		}
	}
	// expect.jsonAbsent：对期望帧数组生效（如 frames[0].harnessId）。
	if absent := getSlice(expect, "jsonAbsent"); len(absent) > 0 {
		root := map[string]any{"frames": expandedFrames}
		if err := checkJSONAbsent(root, absent); err != nil {
			return nil, err
		}
	}
	return &assertRoots{Frames: expandedFrames}, nil
}

// anySlice 把 []any 原样返回（保持断言路径解析可用）。
func anySlice(items []any) []any {
	if items == nil {
		return []any{}
	}
	return items
}

// validateGoldenFrame 校验单个黄金帧样例符合实现的帧契约。
func validateGoldenFrame(pack *Pack, frame map[string]any) error {
	kind := getString(frame, "kind")
	if kind == "raw" {
		raw := getString(frame, "raw")
		if raw != ": keep-alive" {
			return fmt.Errorf("raw 帧必须是注释心跳行 \": keep-alive\"，实际 %q", raw)
		}
		return nil
	}
	if kind == "" {
		if _, hasRaw := frame["raw"]; hasRaw {
			return nil
		}
		return fmt.Errorf("缺少 kind")
	}
	switch kind {
	case "hello":
		return validateHelloSample(frame)
	case "message":
		return validateMessageSample(frame)
	case "read":
		if getString(frame, "conversationId") == "" || getInt(frame, "readSeq") < 0 || getString(frame, "deviceId") == "" {
			return fmt.Errorf("read 帧字段非法")
		}
		if _, ok := asInt(frame["at"]); !ok {
			return fmt.Errorf("read.at 必须是整数毫秒")
		}
		return nil
	case "typing":
		conversationID := getString(frame, "conversationId")
		member := getMap(frame, "member")
		state := getString(frame, "state")
		expiresAt, ok := asInt(frame["expiresAt"])
		if !ok {
			return fmt.Errorf("typing.expiresAt 必须是整数毫秒")
		}
		if _, err := sse.NewTypingFrame(conversationID,
			sse.MemberRef{Kind: getString(member, "kind"), ID: getString(member, "id")},
			sse.TypingState(state), expiresAt); err != nil {
			return err
		}
		return nil
	case "state":
		rev, ok := asInt(frame["rev"])
		if !ok {
			return fmt.Errorf("state.rev 必须是整数")
		}
		_, err := sse.NewStateFrame(rev, sse.StateReason(getString(frame, "reason")))
		return err
	case "closed":
		_, err := sse.NewClosedFrame(sse.ClosedReason(getString(frame, "reason")), nil)
		return err
	case "friend":
		at, _ := asInt(frame["at"])
		_, err := sse.NewFriendFrame(getString(frame, "sub"), at, nil)
		return err
	case "device_request":
		expiresAt, ok := asInt(frame["expiresAt"])
		if !ok {
			return fmt.Errorf("device_request.expiresAt 必须是整数毫秒")
		}
		serverTime, _ := asInt(frame["serverTime"])
		roles := stringSlice(getSlice(frame, "roles"))
		if len(roles) == 0 {
			return fmt.Errorf("device_request.roles 不能为空")
		}
		_, err := sse.NewDeviceRequestFrame(getString(frame, "event"),
			getString(frame, "requestId"), getString(frame, "state"), getString(frame, "deviceId"),
			getString(frame, "newDevicePubkey"), getString(frame, "fingerprint"),
			roles, expiresAt, serverTime)
		return err
	default:
		// 未知 kind 不在黄金样例范围（R2 预留之外不允许）。
		return fmt.Errorf("未知帧 kind %q", kind)
	}
}

// validateHelloSample 校验 hello 帧（app/harness 字段集）。
func validateHelloSample(frame map[string]any) error {
	if getInt(frame, "protocol") != ProtocolVersion {
		return fmt.Errorf("hello.protocol = %v，期望 %d", frame["protocol"], ProtocolVersion)
	}
	role := getString(frame, "role")
	if role != "app" && role != "harness" {
		return fmt.Errorf("hello.role 非法 %q", role)
	}
	if getString(frame, "accountId") == "" || getString(frame, "deviceId") == "" {
		return fmt.Errorf("hello 缺少 accountId/deviceId")
	}
	if _, ok := asInt(frame["rev"]); !ok {
		return fmt.Errorf("hello.rev 必须是整数")
	}
	if _, ok := asInt(frame["serverTime"]); !ok {
		return fmt.Errorf("hello.serverTime 必须是整数毫秒")
	}
	if _, ok := frame["replaying"].(bool); !ok {
		return fmt.Errorf("hello.replaying 必须是布尔")
	}
	if getInt(frame, "replayMax") <= 0 {
		return fmt.Errorf("hello.replayMax 必须为正整数")
	}
	if role == "harness" {
		if getString(frame, "harnessId") == "" {
			return fmt.Errorf("harness hello 缺少 harnessId")
		}
		agents := getSlice(frame, "agents")
		if len(agents) == 0 {
			return fmt.Errorf("harness hello 的 agents[] 不能为空")
		}
		for index, item := range agents {
			agent, ok := item.(map[string]any)
			if !ok || getString(agent, "agentId") == "" {
				return fmt.Errorf("harness hello.agents[%d] 缺少 agentId", index)
			}
		}
		if getInt(frame, "heartbeatIntervalSec") <= 0 || getInt(frame, "offlineAfterSec") <= 0 {
			return fmt.Errorf("harness hello 缺少 heartbeatIntervalSec/offlineAfterSec")
		}
	}
	return nil
}

// validateMessageSample 校验 message 帧（负载是完整 Message）。
func validateMessageSample(frame map[string]any) error {
	conversationID := getString(frame, "conversationId")
	message := getMap(frame, "message")
	if message == nil {
		return fmt.Errorf("message 帧缺少 message 负载")
	}
	if getString(message, "conversationId") != conversationID {
		return fmt.Errorf("message.conversationId 与帧不一致")
	}
	if !messageIDPattern.MatchString(getString(message, "messageId")) {
		return fmt.Errorf("message.messageId 不符合 m{n} 冻结格式")
	}
	if getInt(message, "seq") < 1 {
		return fmt.Errorf("message.seq 必须 ≥1")
	}
	sender := getMap(message, "sender")
	senderKind := getString(sender, "kind")
	if senderKind != "account" && senderKind != "agent" && senderKind != "system" {
		return fmt.Errorf("message.sender.kind 非法 %q", senderKind)
	}
	if _, ok := asInt(message["at"]); !ok {
		return fmt.Errorf("message.at 必须是整数毫秒")
	}
	if _, ok := message["attachments"].([]any); !ok {
		return fmt.Errorf("message.attachments 必须是数组")
	}
	if mentions, exists := message["mentions"]; exists && mentions != nil {
		if _, ok := mentions.([]any); !ok {
			return fmt.Errorf("message.mentions 必须是数组或 null")
		}
	}
	return nil
}

// evalEnum 执行 expect.enum 枚举全集对拍（按 field 分派到实现枚举）。
func evalEnum(enum map[string]any) error {
	field := getString(enum, "field")
	values := stringSlice(getSlice(enum, "values"))
	exact := getBool(enum, "exact")
	if field == "" || len(values) == 0 {
		return fmt.Errorf("enum 缺少 field/values")
	}
	switch field {
	case "closed.reason":
		if len(values) != 13 {
			return fmt.Errorf("closed.reason 枚举应为 13 项，实际 %d", len(values))
		}
		if exact && len(values) != 13 {
			return fmt.Errorf("closed.reason exact 全集不一致")
		}
		for _, value := range values {
			if !sse.ClosedReason(value).Valid() {
				return fmt.Errorf("closed.reason 值 %q 不在实现枚举内", value)
			}
		}
		if _, err := sse.NewClosedFrame(sse.ClosedReason("internal"), nil); err == nil {
			return fmt.Errorf("实现未拒绝枚举外 closed.reason（internal）")
		}
		return nil
	case "friend.sub":
		if len(values) != 8 {
			return fmt.Errorf("friend.sub 枚举应为 8 项，实际 %d", len(values))
		}
		for _, value := range values {
			if _, err := sse.NewFriendFrame(value, 0, nil); err != nil {
				return fmt.Errorf("friend.sub 值 %q 不在实现枚举内: %v", value, err)
			}
		}
		return nil
	case "device_request.event":
		if len(values) != 2 {
			return fmt.Errorf("device_request.event 枚举应为 2 项，实际 %d", len(values))
		}
		for _, value := range values {
			if _, err := sse.NewDeviceRequestFrame(value, "dr1", "pending", "d1",
				"11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo", "21fe31dfa154a261",
				[]string{"app"}, 1, 0); err != nil {
				return fmt.Errorf("device_request.event 值 %q 不在实现枚举内: %v", value, err)
			}
		}
		if _, err := sse.NewDeviceRequestFrame("other", "dr1", "pending", "d1",
			"11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo", "21fe31dfa154a261",
			[]string{"app"}, 1, 0); err == nil {
			return fmt.Errorf("实现未拒绝枚举外 device_request.event（other）")
		}
		return nil
	case "typing.state":
		member := sse.MemberRef{Kind: "account", ID: "acc0000000001"}
		for _, value := range values {
			if _, err := sse.NewTypingFrame("c1", member, sse.TypingState(value), 1); err != nil {
				return fmt.Errorf("typing.state 值 %q 不在实现枚举内: %v", value, err)
			}
		}
		if _, err := sse.NewTypingFrame("c1", member, sse.TypingState("typing"), 1); err == nil {
			return fmt.Errorf("实现未拒绝枚举外 typing.state")
		}
		return nil
	case "registrationMode":
		known := map[string]bool{config.ModeOpen: true, config.ModeCode: true, config.ModeClosed: true}
		if len(values) != 3 {
			return fmt.Errorf("registrationMode 枚举应为 3 项，实际 %d", len(values))
		}
		for _, value := range values {
			if !known[value] {
				return fmt.Errorf("registrationMode 值 %q 不在 config 枚举内", value)
			}
		}
		return nil
	case "readyz.checks.name":
		if len(values) != len(checksOrder) {
			return fmt.Errorf("readyz.checks.name 应为 %d 项，实际 %d", len(checksOrder), len(values))
		}
		for index, name := range checksOrder {
			if values[index] != name {
				return fmt.Errorf("readyz.checks.name[%d] = %q，期望 %q（固定顺序）", index, values[index], name)
			}
		}
		return nil
	default:
		return fmt.Errorf("不支持的 enum.field %q", field)
	}
}

// validateWireContract 校验线格式契约与实现一致（data-only JSON、禁 event:/id:/retry: 行）。
func validateWireContract(pack *Pack, wire map[string]any) error {
	contract := pack.Wire
	if contract != nil {
		// pack 级线格式（sse/01 顶层 wire）与 case 级断言必须一致。
		if endpoint := getString(contract, "endpoint"); endpoint != "/stream" && endpoint != "GET /stream" {
			return fmt.Errorf("wire.endpoint = %q，期望 /stream", endpoint)
		}
		if !getBool(contract, "dataOnly") {
			return fmt.Errorf("wire.dataOnly 必须为 true")
		}
		if first := getString(contract, "firstFrame"); first != "hello" {
			return fmt.Errorf("wire.firstFrame = %q，期望 hello", first)
		}
		if getInt(contract, "helloProtocolMustEqualInfoProtocol") != ProtocolVersion {
			return fmt.Errorf("wire.helloProtocolMustEqualInfoProtocol 与实现协议版本不一致")
		}
		forbid := stringSlice(getSlice(contract, "forbidLines"))
		for _, required := range []string{"event:", "id:", "retry:"} {
			if !containsString(forbid, required) {
				return fmt.Errorf("wire.forbidLines 缺少 %q", required)
			}
		}
		heartbeat := getMap(contract, "heartbeat")
		if getString(heartbeat, "rawLine") != ": keep-alive" {
			return fmt.Errorf("wire.heartbeat.rawLine 必须是注释行 \": keep-alive\"")
		}
		if getInt(heartbeat, "intervalMs") <= 0 {
			return fmt.Errorf("wire.heartbeat.intervalMs 必须为正")
		}
		if getBool(contract, "relyOnLastEventId") {
			return fmt.Errorf("wire.relyOnLastEventId 必须为 false（禁止 Last-Event-ID 依赖）")
		}
	}
	if getString(wire, "linePrefix") != "data: " {
		return fmt.Errorf("wire.linePrefix = %q，期望 \"data: \"", getString(wire, "linePrefix"))
	}
	if getString(wire, "frameSeparator") != "\n\n" {
		return fmt.Errorf("wire.frameSeparator 必须是空行分隔（\\n\\n）")
	}
	if !getBool(wire, "dataOnly") {
		return fmt.Errorf("wire.dataOnly 必须为 true")
	}
	forbid := stringSlice(getSlice(wire, "forbidLinePrefixes"))
	for _, required := range []string{"event:", "id:", "retry:"} {
		if !containsString(forbid, required) {
			return fmt.Errorf("wire.forbidLinePrefixes 缺少 %q", required)
		}
	}
	if !getBool(wire, "noLastEventId") {
		return fmt.Errorf("wire.noLastEventId 必须为 true")
	}
	if !getBool(wire, "jsonSingleLine") {
		return fmt.Errorf("wire.jsonSingleLine 必须为 true")
	}
	if naming := getString(wire, "jsonFieldNaming"); naming != "camelCase" {
		return fmt.Errorf("wire.jsonFieldNaming = %q，期望 camelCase", naming)
	}
	return nil
}

// validateOrderContract 校验帧顺序契约的静态结构。
func validateOrderContract(order map[string]any) error {
	prefix := stringSlice(getSlice(order, "prefix"))
	if len(prefix) == 0 || prefix[0] != "hello" {
		return fmt.Errorf("order.prefix 必须以 hello 开头")
	}
	reconnect := stringSlice(getSlice(order, "reconnectPrefix"))
	if len(reconnect) < 3 || reconnect[0] != "hello" {
		return fmt.Errorf("order.reconnectPrefix 必须以 hello 开头且含补发边界")
	}
	boundaryIndex := -1
	for index, item := range reconnect {
		if item == "state(replay_complete)" {
			boundaryIndex = index
			break
		}
	}
	if boundaryIndex < 1 {
		return fmt.Errorf("order.reconnectPrefix 缺少 state(replay_complete) 补发边界")
	}
	if !strings.HasPrefix(reconnect[1], "message") {
		return fmt.Errorf("order.reconnectPrefix 第 2 项应为补发 message*")
	}
	return nil
}

// containsString 判断字符串数组是否包含指定值。
func containsString(items []string, target string) bool {
	for _, item := range items {
		if item == target {
			return true
		}
	}
	return false
}
