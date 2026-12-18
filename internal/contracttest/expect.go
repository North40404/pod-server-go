package contracttest

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
)

// base64URLEncoding 是 fixtures 使用的 base64url 无填充编码。
var base64URLEncoding = base64.RawURLEncoding

// ------------------------------------------------ 期望树（占位符已展开）与响应匹配

// compareJSON 执行 fixtures README §4 的部分深匹配：
//   - 对象：只校验期望中出现的键，额外键允许；
//   - 数组：长度必须相等，逐元素同规则匹配（顺序敏感）；
//   - 数字：精确相等；TimeInt（$now 展开）允许 ±5000ms 容差。
func compareJSON(path string, expected, actual any) error {
	switch expectedValue := expected.(type) {
	case nil:
		if actual != nil {
			return fmt.Errorf("%s: 期望 null，实际 %v", path, actual)
		}
		return nil
	case TimeInt:
		number, ok := asInt(actual)
		if !ok {
			if float, isFloat := asFloat(actual); isFloat {
				number = int64(float)
			} else {
				return fmt.Errorf("%s: 期望时间戳 %d，实际 %v", path, int64(expectedValue), actual)
			}
		}
		if math.Abs(float64(number-int64(expectedValue))) > 5000 {
			return fmt.Errorf("%s: 期望时间戳 %d（±5000ms），实际 %d", path, int64(expectedValue), number)
		}
		return nil
	case AnyInt:
		if _, ok := asInt(actual); !ok {
			return fmt.Errorf("%s: 期望任意整数，实际 %v", path, actual)
		}
		return nil
	case AnyIntString:
		text, ok := actual.(string)
		if !ok || !regexp.MustCompile(`^-?[0-9]+$`).MatchString(text) {
			return fmt.Errorf("%s: 期望整数字符串，实际 %v", path, actual)
		}
		return nil
	case map[string]any:
		actualObject, ok := actual.(map[string]any)
		if !ok {
			return fmt.Errorf("%s: 期望对象，实际 %T", path, actual)
		}
		for key, expectedChild := range expectedValue {
			actualChild, exists := actualObject[key]
			if !exists {
				return fmt.Errorf("%s.%s: 缺少键", path, key)
			}
			if err := compareJSON(path+"."+key, expectedChild, actualChild); err != nil {
				return err
			}
		}
		return nil
	case []any:
		actualArray, ok := actual.([]any)
		if !ok {
			return fmt.Errorf("%s: 期望数组，实际 %T", path, actual)
		}
		if len(actualArray) != len(expectedValue) {
			return fmt.Errorf("%s: 数组长度 %d，期望 %d", path, len(actualArray), len(expectedValue))
		}
		for index := range expectedValue {
			if err := compareJSON(fmt.Sprintf("%s[%d]", path, index), expectedValue[index], actualArray[index]); err != nil {
				return err
			}
		}
		return nil
	default:
		if err := compareScalar(path, expected, actual); err != nil {
			return err
		}
		return nil
	}
}

// compareJSONExact 执行完整深匹配（对象键集合也必须完全一致）。
func compareJSONExact(path string, expected, actual any) error {
	switch expectedValue := expected.(type) {
	case map[string]any:
		actualObject, ok := actual.(map[string]any)
		if !ok {
			return fmt.Errorf("%s: 期望对象，实际 %T", path, actual)
		}
		if len(actualObject) != len(expectedValue) {
			keys := make([]string, 0, len(actualObject))
			for key := range actualObject {
				keys = append(keys, key)
			}
			return fmt.Errorf("%s: 键数量 %d，期望 %d（实际键 %v）", path, len(actualObject), len(expectedValue), keys)
		}
		for key, expectedChild := range expectedValue {
			actualChild, exists := actualObject[key]
			if !exists {
				return fmt.Errorf("%s.%s: 缺少键", path, key)
			}
			if err := compareJSONExact(path+"."+key, expectedChild, actualChild); err != nil {
				return err
			}
		}
		return nil
	case []any:
		actualArray, ok := actual.([]any)
		if !ok {
			return fmt.Errorf("%s: 期望数组，实际 %T", path, actual)
		}
		if len(actualArray) != len(expectedValue) {
			return fmt.Errorf("%s: 数组长度 %d，期望 %d", path, len(actualArray), len(expectedValue))
		}
		for index := range expectedValue {
			if err := compareJSONExact(fmt.Sprintf("%s[%d]", path, index), expectedValue[index], actualArray[index]); err != nil {
				return err
			}
		}
		return nil
	default:
		return compareJSON(path, expected, actual)
	}
}

// compareScalar 比较标量（数字按数值、其余按类型+值）。
func compareScalar(path string, expected, actual any) error {
	if expectedNumber, ok := asFloat(expected); ok {
		if actualNumber, actualOK := asFloat(actual); actualOK {
			if expectedNumber != actualNumber {
				return fmt.Errorf("%s: 期望 %v，实际 %v", path, expected, actual)
			}
			return nil
		}
		return fmt.Errorf("%s: 期望数字 %v，实际 %T(%v)", path, expected, actual, actual)
	}
	if expectedText, ok := expected.(string); ok {
		actualText, actualOK := actual.(string)
		if !actualOK || expectedText != actualText {
			return fmt.Errorf("%s: 期望 %q，实际 %v", path, expectedText, actual)
		}
		return nil
	}
	if expectedBool, ok := expected.(bool); ok {
		actualBool, actualOK := actual.(bool)
		if !actualOK || expectedBool != actualBool {
			return fmt.Errorf("%s: 期望 %v，实际 %v", path, expectedBool, actual)
		}
		return nil
	}
	expectedJSON, err := marshalJSON(expected)
	if err != nil {
		return fmt.Errorf("%s: 序列化期望值: %w", path, err)
	}
	actualJSON, err := marshalJSON(actual)
	if err != nil {
		return fmt.Errorf("%s: 序列化实际值: %w", path, err)
	}
	if string(expectedJSON) != string(actualJSON) {
		return fmt.Errorf("%s: 期望 %s，实际 %s", path, expectedJSON, actualJSON)
	}
	return nil
}

// asFloat 把 JSON 数字统一为 float64 用于等值比较。
func asFloat(value any) (float64, bool) {
	switch typed := value.(type) {
	case json.Number:
		if integer, err := typed.Int64(); err == nil {
			return float64(integer), true
		}
		if float, err := typed.Float64(); err == nil {
			return float, true
		}
	case float64:
		return typed, true
	case float32:
		return float64(typed), true
	case int64:
		return float64(typed), true
	case int:
		return float64(typed), true
	case TimeInt:
		return float64(typed), true
	}
	return 0, false
}

// ------------------------------------------------ jsonKeys / jsonAbsent / details

// checkJSONKeys 校验顶层键形状（required 必备、optional 可缺，不允许其它键）。
func checkJSONKeys(path string, expect map[string]any, actual any) error {
	actualObject, ok := actual.(map[string]any)
	if !ok {
		return fmt.Errorf("%s: jsonKeys 需要对象响应，实际 %T", path, actual)
	}
	required := stringSet(getSlice(expect, "required"))
	optional := stringSet(getSlice(expect, "optional"))
	for key := range required {
		if _, exists := actualObject[key]; !exists {
			return fmt.Errorf("%s: 缺少必需键 %q", path, key)
		}
	}
	for key := range actualObject {
		if _, exists := required[key]; exists {
			continue
		}
		if _, exists := optional[key]; exists {
			continue
		}
		return fmt.Errorf("%s: 出现未声明键 %q（required/optional 均未列出）", path, key)
	}
	return nil
}

// stringSet 把 JSON 字符串数组转为集合。
func stringSet(items []any) map[string]struct{} {
	set := make(map[string]struct{}, len(items))
	for _, item := range items {
		if text, ok := item.(string); ok {
			set[text] = struct{}{}
		}
	}
	return set
}

// resolvePath 在 JSON 值中按 a.b[0].c 路径取值（返回 nil,true 表示显式 null）。
func resolvePath(root any, path string) (any, bool) {
	current := root
	for _, segment := range strings.Split(path, ".") {
		if segment == "" {
			continue
		}
		name := segment
		indexes := make([]int, 0, 1)
		for {
			open := strings.IndexByte(name, '[')
			if open < 0 {
				break
			}
			close := strings.IndexByte(name, ']')
			if close < 0 || close < open {
				return nil, false
			}
			index, err := strconv.Atoi(name[open+1 : close])
			if err != nil {
				return nil, false
			}
			indexes = append(indexes, index)
			name = name[:open] + name[close+1:]
		}
		if name != "" {
			object, ok := current.(map[string]any)
			if !ok {
				return nil, false
			}
			value, exists := object[name]
			if !exists {
				return nil, false
			}
			current = value
		}
		for _, index := range indexes {
			array, ok := current.([]any)
			if !ok || index < 0 || index >= len(array) {
				return nil, false
			}
			current = array[index]
		}
	}
	return current, true
}

// checkJSONAbsent 校验 jsonAbsent 列出的路径均不存在。
func checkJSONAbsent(root any, absent []any) error {
	for _, item := range absent {
		path, ok := item.(string)
		if !ok {
			continue
		}
		if _, exists := resolvePath(root, path); exists {
			return fmt.Errorf("jsonAbsent: 路径 %q 不应出现", path)
		}
	}
	return nil
}

// ------------------------------------------------ headers / expectBodySha256

// checkHeaders 校验期望响应头：精确字符串、/regex/、${anyIntAsString}。
func checkHeaders(expected map[string]any, header http.Header, contentLength int64) error {
	for name, rawExpected := range expected {
		actualValues := header.Values(name)
		actual := ""
		if len(actualValues) > 0 {
			actual = actualValues[0]
		} else if strings.EqualFold(name, "Content-Length") && contentLength >= 0 {
			actual = strconv.FormatInt(contentLength, 10)
		}
		switch expectedValue := rawExpected.(type) {
		case string:
			if err := matchHeaderValue(name, expectedValue, actual); err != nil {
				return err
			}
		case AnyIntString:
			if !regexp.MustCompile(`^[0-9]+$`).MatchString(actual) {
				return fmt.Errorf("header %s: 期望整数字符串，实际 %q", name, actual)
			}
		case AnyInt:
			if _, err := strconv.ParseInt(actual, 10, 64); err != nil {
				return fmt.Errorf("header %s: 期望整数，实际 %q", name, actual)
			}
		default:
			return fmt.Errorf("header %s: 不支持的期望类型 %T", name, rawExpected)
		}
	}
	return nil
}

// matchHeaderValue 匹配单个响应头值（正则字面量或精确字符串）。
func matchHeaderValue(name, expected, actual string) error {
	if len(expected) >= 2 && strings.HasPrefix(expected, "/") && strings.HasSuffix(expected, "/") {
		pattern, err := regexp.Compile(expected[1 : len(expected)-1])
		if err != nil {
			return fmt.Errorf("header %s: 非法正则 %q: %w", name, expected, err)
		}
		if !pattern.MatchString(actual) {
			return fmt.Errorf("header %s: %q 不匹配 %q", name, actual, expected)
		}
		return nil
	}
	if expected != actual {
		return fmt.Errorf("header %s: 期望 %q，实际 %q", name, expected, actual)
	}
	return nil
}

// checkBodySHA256 校验响应原始字节 sha256。
func checkBodySHA256(expected string, body []byte) error {
	if expected == "" {
		return nil
	}
	actual := sha256Hex(body)
	if !strings.EqualFold(expected, actual) {
		return fmt.Errorf("expectBodySha256: 期望 %s，实际 %s（字节数 %d）", expected, actual, len(body))
	}
	return nil
}

// ------------------------------------------------ asserts DSL

// assertRoots 是断言路径的根集合。
type assertRoots struct {
	// JSON 是响应 JSON 根。
	JSON any
	// Frames 是帧根（HTTP SSE 用例按 kind 分组；静态 frames pack 为期望帧数组）。
	Frames any
	// Static 是纯向量用例的静态根（pubkey/signature/canonical）。
	Static map[string]any
	// Expand 是断言值占位符展开上下文（$now 展开为 int64）。
	Expand *ExpandContext
}

// runAsserts 执行 asserts DSL（支持 == != =~ > >= < <=、&&、length、absent()/has()）。
func runAsserts(asserts []string, roots *assertRoots) error {
	for _, assert := range asserts {
		if err := runAssert(assert, roots); err != nil {
			return fmt.Errorf("assert %q: %w", assert, err)
		}
	}
	return nil
}

// runAssert 执行一条断言（&& 拆分为多个条件）。
func runAssert(assert string, roots *assertRoots) error {
	for _, condition := range strings.Split(assert, "&&") {
		condition = strings.TrimSpace(condition)
		if condition == "" {
			continue
		}
		if err := runAssertCondition(condition, roots); err != nil {
			return err
		}
	}
	return nil
}

// 运算符按最长优先匹配。
var assertOperators = []string{" =~ ", " == ", " != ", " >= ", " <= ", " > ", " < "}

// runAssertCondition 执行单个比较条件。
func runAssertCondition(condition string, roots *assertRoots) error {
	trimmed := strings.TrimSpace(condition)
	if strings.HasPrefix(trimmed, "absent(") && strings.HasSuffix(trimmed, ")") {
		path := strings.TrimSpace(trimmed[len("absent(") : len(trimmed)-1])
		if _, exists := resolveAssertPath(path, roots); exists {
			return fmt.Errorf("absent(%s): 路径不应存在", path)
		}
		return nil
	}
	if strings.HasPrefix(trimmed, "has(") && strings.HasSuffix(trimmed, ")") {
		path := strings.TrimSpace(trimmed[len("has(") : len(trimmed)-1])
		if _, exists := resolveAssertPath(path, roots); !exists {
			return fmt.Errorf("has(%s): 路径不存在", path)
		}
		return nil
	}
	for _, operator := range assertOperators {
		index := strings.Index(trimmed, operator)
		if index < 0 {
			continue
		}
		left := strings.TrimSpace(trimmed[:index])
		right := strings.TrimSpace(trimmed[index+len(operator):])
		return compareAssert(left, operator, right, roots)
	}
	return fmt.Errorf("无法解析断言条件")
}

// compareAssert 执行一个比较。
func compareAssert(left, operator, right string, roots *assertRoots) error {
	// absent(path) / has(path)
	if strings.HasPrefix(left, "absent(") && strings.HasSuffix(left, ")") {
		path := strings.TrimSpace(left[len("absent(") : len(left)-1])
		_, exists := resolveAssertPath(path, roots)
		if exists {
			return fmt.Errorf("absent(%s): 路径不应存在", path)
		}
		return nil
	}
	if strings.HasPrefix(left, "has(") && strings.HasSuffix(left, ")") {
		path := strings.TrimSpace(left[len("has(") : len(left)-1])
		_, exists := resolveAssertPath(path, roots)
		if !exists {
			return fmt.Errorf("has(%s): 路径不存在", path)
		}
		return nil
	}
	leftValue, exists := resolveAssertPath(left, roots)
	if !exists {
		return fmt.Errorf("左侧路径 %s 不存在", left)
	}
	rightValue, err := parseAssertValue(right, roots)
	if err != nil {
		return err
	}
	switch operator {
	case " =~ ":
		patternText, ok := rightValue.(*regexp.Regexp)
		if !ok {
			return fmt.Errorf("=~ 右侧必须是 /regex/")
		}
		text, ok := leftValue.(string)
		if !ok {
			return fmt.Errorf("=~ 左侧必须是字符串，实际 %T", leftValue)
		}
		if !patternText.MatchString(text) {
			return fmt.Errorf("%s=%q 不匹配 %s", left, text, patternText)
		}
		return nil
	case " == ":
		if equalAssertValues(leftValue, rightValue) {
			return nil
		}
		return fmt.Errorf("%s = %v，期望 %v", left, leftValue, rightValue)
	case " != ":
		if !equalAssertValues(leftValue, rightValue) {
			return nil
		}
		return fmt.Errorf("%s = %v，期望不等于 %v", left, leftValue, rightValue)
	case " > ", " >= ", " < ", " <= ":
		comparison, err := compareOrdered(leftValue, rightValue)
		if err != nil {
			return err
		}
		ok := false
		switch operator {
		case " > ":
			ok = comparison > 0
		case " >= ":
			ok = comparison >= 0
		case " < ":
			ok = comparison < 0
		case " <= ":
			ok = comparison <= 0
		}
		if !ok {
			return fmt.Errorf("%s = %v，期望 %s %v", left, leftValue, strings.TrimSpace(operator), rightValue)
		}
		return nil
	}
	return fmt.Errorf("未知运算符 %q", operator)
}

// resolveAssertPath 解析断言路径（支持 json/frames/静态根、[i] 索引与 .length 属性）。
func resolveAssertPath(path string, roots *assertRoots) (any, bool) {
	segments := strings.Split(path, ".")
	rootName, rootIndexes := parsePathSegment(segments[0])
	var current any
	switch rootName {
	case "json":
		current = roots.JSON
	case "frames":
		current = roots.Frames
	default:
		if roots.Static == nil {
			return nil, false
		}
		value, exists := roots.Static[rootName]
		if !exists {
			return nil, false
		}
		current = value
	}
	for _, index := range rootIndexes {
		array, ok := current.([]any)
		if !ok || index < 0 || index >= len(array) {
			return nil, false
		}
		current = array[index]
	}
	for _, segment := range segments[1:] {
		name, indexes := parsePathSegment(segment)
		if name != "" {
			if name == "length" {
				if length, ok := lengthOf(current); ok {
					current = int64(length)
					continue
				}
				return nil, false
			}
			object, ok := current.(map[string]any)
			if !ok {
				return nil, false
			}
			value, exists := object[name]
			if !exists {
				return nil, false
			}
			current = value
		}
		for _, index := range indexes {
			array, ok := current.([]any)
			if !ok || index < 0 || index >= len(array) {
				return nil, false
			}
			current = array[index]
		}
	}
	return current, true
}

// parsePathSegment 把 a[0][1] 形式的段解析为名字与索引列表。
func parsePathSegment(segment string) (string, []int) {
	name := segment
	indexes := make([]int, 0, 1)
	for {
		open := strings.IndexByte(name, '[')
		if open < 0 {
			break
		}
		closeIndex := strings.IndexByte(name, ']')
		if closeIndex < 0 || closeIndex < open {
			return name, indexes
		}
		index, err := strconv.Atoi(name[open+1 : closeIndex])
		if err != nil {
			return name, indexes
		}
		indexes = append(indexes, index)
		name = name[:open] + name[closeIndex+1:]
	}
	return name, indexes
}

// lengthOf 返回数组/字符串/对象的长度。
func lengthOf(value any) (int, bool) {
	switch typed := value.(type) {
	case []any:
		return len(typed), true
	case string:
		return len([]rune(typed)), true
	case map[string]any:
		return len(typed), true
	}
	return 0, false
}

// parseAssertValue 解析断言右侧值（正则 /re/、JSON 字面量、占位符或路径引用）。
func parseAssertValue(text string, roots *assertRoots) (any, error) {
	if len(text) >= 2 && strings.HasPrefix(text, "/") && strings.HasSuffix(text, "/") {
		pattern, err := regexp.Compile(text[1 : len(text)-1])
		if err != nil {
			return nil, fmt.Errorf("非法正则 %q: %w", text, err)
		}
		return pattern, nil
	}
	if strings.HasPrefix(text, "\"") {
		var decoded string
		if err := json.Unmarshal([]byte(text), &decoded); err != nil {
			return nil, fmt.Errorf("解析字符串字面量 %q: %w", text, err)
		}
		expanded, err := roots.Expand.ExpandString(decoded)
		if err != nil {
			return nil, err
		}
		return expanded, nil
	}
	if strings.HasPrefix(text, "$") || strings.HasPrefix(text, "${") {
		expanded, err := roots.Expand.ExpandString(text)
		if err != nil {
			return nil, err
		}
		return expanded, nil
	}
	switch text {
	case "null":
		return nil, nil
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	if number, err := strconv.ParseInt(text, 10, 64); err == nil {
		return number, nil
	}
	if strings.HasPrefix(text, "json.") || strings.HasPrefix(text, "frames.") {
		value, exists := resolveAssertPath(text, roots)
		if !exists {
			return nil, fmt.Errorf("右侧路径 %s 不存在", text)
		}
		return value, nil
	}
	if roots.Static != nil {
		if value, exists := resolveAssertPath(text, roots); exists {
			return value, nil
		}
	}
	return nil, fmt.Errorf("无法解析断言值 %q", text)
}

// equalAssertValues 比较两个断言值（数字按数值比较）。
func equalAssertValues(left, right any) bool {
	if leftNumber, ok := asFloat(left); ok {
		if rightNumber, rightOK := asFloat(right); rightOK {
			return leftNumber == rightNumber
		}
		return false
	}
	switch rightTyped := right.(type) {
	case string:
		leftText, ok := left.(string)
		return ok && leftText == rightTyped
	case bool:
		leftBool, ok := left.(bool)
		return ok && leftBool == rightTyped
	case nil:
		return left == nil
	}
	return false
}

// compareOrdered 比较两个可排序值（数字或字符串），返回 -1/0/1。
func compareOrdered(left, right any) (int, error) {
	if leftNumber, ok := asFloat(left); ok {
		rightNumber, rightOK := asFloat(right)
		if !rightOK {
			return 0, fmt.Errorf("无法比较 %v 与 %v", left, right)
		}
		switch {
		case leftNumber < rightNumber:
			return -1, nil
		case leftNumber > rightNumber:
			return 1, nil
		default:
			return 0, nil
		}
	}
	if leftText, ok := left.(string); ok {
		rightText, rightOK := right.(string)
		if !rightOK {
			return 0, fmt.Errorf("无法比较 %v 与 %v", left, right)
		}
		return strings.Compare(leftText, rightText), nil
	}
	return 0, fmt.Errorf("无法比较 %T 与 %T", left, right)
}
