package contracttest

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// TimeInt 是期望值中由 $now / $now±N 展开得到的毫秒时间戳。
//
// 比较时按 fixtures README §5 允许的 ±5000ms 容差（实现把服务端时钟固定为 $now 后通常精确相等；
// 容差只用于容忍真实时钟与注入时钟的微小差异）。
type TimeInt int64

// AnyInt 是断言占位 ${anyInt}（任意整数）。
type AnyInt struct{}

// AnyIntString 是断言占位 ${anyIntAsString}（任意整数的十进制字符串）。
type AnyIntString struct{}

// PlaceholderPattern 匹配 ${...} 占位符。
var PlaceholderPattern = regexp.MustCompile(`\$\{([^}]+)\}`)

// nowPattern 匹配 $now / $now+N / $now-N。
var nowPattern = regexp.MustCompile(`^\$now(?:([+-])(\d+))?$`)

// ExpandContext 是占位符展开上下文。
type ExpandContext struct {
	// Now 是本次运行的基准毫秒时间戳（fixtures README §5 的 $now）。
	Now int64
	// Tokens 是 seed tokenAliases（别名 → 固定 token 明文）。
	Tokens map[string]string
	// Captures 是之前 case 捕获的变量。
	Captures map[string]any
	// KeepTimeMarkers 为 true 时把 $now 展开为 TimeInt（expect 侧），否则展开为 int64（请求/断言侧）。
	KeepTimeMarkers bool
}

// Expand 递归展开 JSON 值中的占位符；字符串整体是占位符时保留被捕获值的类型。
func (ctx *ExpandContext) Expand(value any) (any, error) {
	switch typed := value.(type) {
	case string:
		return ctx.ExpandString(typed)
	case map[string]any:
		expanded := make(map[string]any, len(typed))
		for key, child := range typed {
			value, err := ctx.Expand(child)
			if err != nil {
				return nil, err
			}
			expanded[key] = value
		}
		return expanded, nil
	case []any:
		expanded := make([]any, 0, len(typed))
		for _, child := range typed {
			value, err := ctx.Expand(child)
			if err != nil {
				return nil, err
			}
			expanded = append(expanded, value)
		}
		return expanded, nil
	default:
		return value, nil
	}
}

// ExpandString 展开单个字符串：整体占位符保留类型，内嵌占位符按字符串插值。
func (ctx *ExpandContext) ExpandString(text string) (any, error) {
	if match := nowPattern.FindStringSubmatch(text); match != nil {
		offset := int64(0)
		if match[1] != "" {
			parsed, err := strconv.ParseInt(match[2], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("解析 $now 偏移 %q: %w", text, err)
			}
			offset = parsed
			if match[1] == "-" {
				offset = -offset
			}
		}
		if ctx.KeepTimeMarkers {
			return TimeInt(ctx.Now + offset), nil
		}
		return ctx.Now + offset, nil
	}
	if match := PlaceholderPattern.FindStringSubmatch(text); match != nil && match[0] == text {
		return ctx.lookupPlaceholder(match[1])
	}
	if !PlaceholderPattern.MatchString(text) {
		return text, nil
	}
	// 内嵌插值：逐个替换为字符串形式。
	var build strings.Builder
	last := 0
	for _, location := range PlaceholderPattern.FindAllStringSubmatchIndex(text, -1) {
		build.WriteString(text[last:location[0]])
		name := text[location[2]:location[3]]
		value, err := ctx.lookupPlaceholder(name)
		if err != nil {
			return nil, err
		}
		rendered, err := placeholderString(value)
		if err != nil {
			return nil, fmt.Errorf("占位符 ${%s} 无法插值为字符串: %w", name, err)
		}
		build.WriteString(rendered)
		last = location[1]
	}
	build.WriteString(text[last:])
	return build.String(), nil
}

// StringSubstitute 把字符串中的全部占位符替换为字符串形式（用于 canonical 明文）。
func (ctx *ExpandContext) StringSubstitute(text string) (string, error) {
	value, err := ctx.ExpandString(text)
	if err != nil {
		return "", err
	}
	if textValue, ok := value.(string); ok {
		return textValue, nil
	}
	return placeholderString(value)
}

// lookupPlaceholder 解析单个占位符名（不含 ${}）。
func (ctx *ExpandContext) lookupPlaceholder(name string) (any, error) {
	switch {
	case name == "anyInt":
		if !ctx.KeepTimeMarkers {
			return nil, fmt.Errorf("占位符 ${anyInt} 只能用于 expect")
		}
		return AnyInt{}, nil
	case name == "anyIntAsString":
		if !ctx.KeepTimeMarkers {
			return nil, fmt.Errorf("占位符 ${anyIntAsString} 只能用于 expect")
		}
		return AnyIntString{}, nil
	case name == "longText4001":
		return strings.Repeat("a", 4001), nil
	case name == "sinceTooManyItems":
		items := make([]string, 0, 101)
		for index := 1; index <= 101; index++ {
			items = append(items, fmt.Sprintf("c%d:0", index))
		}
		return strings.Join(items, ","), nil
	case name == "tooManyMentions33":
		mentions := make([]any, 0, 33)
		for index := 0; index < 33; index++ {
			mentions = append(mentions, map[string]any{
				"kind": "account",
				"id":   fmt.Sprintf("acc%010d", index+1), // 13 字符 Crockford base32（账号系统 v0.3 §2.1）
			})
		}
		return mentions, nil
	case strings.HasPrefix(name, "seed."):
		return nil, fmt.Errorf("占位符 ${%s}: seed.* 路径 P1 未使用", name)
	}
	if token, ok := ctx.Tokens[name]; ok {
		return token, nil
	}
	if value, ok := ctx.Captures[name]; ok {
		return value, nil
	}
	return nil, fmt.Errorf("未知占位符 ${%s}", name)
}

// placeholderString 把任意占位符值渲染为字符串（数字用十进制，数组/对象用 JSON）。
func placeholderString(value any) (string, error) {
	switch typed := value.(type) {
	case string:
		return typed, nil
	case int64:
		return strconv.FormatInt(typed, 10), nil
	case int:
		return strconv.Itoa(typed), nil
	case int32:
		return strconv.FormatInt(int64(typed), 10), nil
	case float64:
		return strconv.FormatFloat(typed, 'f', -1, 64), nil
	case bool:
		return strconv.FormatBool(typed), nil
	case json.Number:
		return typed.String(), nil
	case nil:
		return "", nil
	default:
		encoded, err := json.Marshal(value)
		if err != nil {
			return "", err
		}
		return string(encoded), nil
	}
}

// ExpandSeedValue 展开 seed 文档中的 $now 相关字符串（seed 时间均为 $now 相对毫秒）。
func ExpandSeedValue(now int64, value any) any {
	switch typed := value.(type) {
	case string:
		if match := nowPattern.FindStringSubmatch(typed); match != nil {
			offset := int64(0)
			if match[1] != "" {
				if parsed, err := strconv.ParseInt(match[2], 10, 64); err == nil {
					offset = parsed
				}
				if match[1] == "-" {
					offset = -offset
				}
			}
			return now + offset
		}
		return typed
	case map[string]any:
		expanded := make(map[string]any, len(typed))
		for key, child := range typed {
			expanded[key] = ExpandSeedValue(now, child)
		}
		return expanded
	case []any:
		expanded := make([]any, 0, len(typed))
		for _, child := range typed {
			expanded = append(expanded, ExpandSeedValue(now, child))
		}
		return expanded
	default:
		return typed
	}
}

// sha256Hex 计算字节串 sha256 小写 hex（expectBodySha256 用）。
func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// decodeBase64URL 解码 base64url（无填充）。
func decodeBase64URL(text string) ([]byte, error) {
	return base64URLEncoding.DecodeString(text)
}

// encodeBase64URL 编码 base64url（无填充）。
func encodeBase64URL(data []byte) string {
	return base64URLEncoding.EncodeToString(data)
}

// zeroReader 是无限 0x00 流（bodySynthetic 用；不分配真实大 body）。
type zeroReader struct{}

// Read 实现 io.Reader。
func (zeroReader) Read(buffer []byte) (int, error) {
	for index := range buffer {
		buffer[index] = 0
	}
	return len(buffer), nil
}

// marshalJSON 用 json.Number 友好的方式序列化展开后的请求 JSON。
func marshalJSON(value any) ([]byte, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buffer.Bytes(), "\n"), nil
}
