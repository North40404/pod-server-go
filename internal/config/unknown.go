// 本文件实现配置文件「未知键只告警不失败」的向前兼容策略（S1 §3.6）。
package config

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
)

// unknownKeys 返回 raw JSON 中无法映射到 target 结构体（含嵌套结构体）的键路径。
// 只做形状检查、不解析值；JSON 语法错误由 Load 中的 Unmarshal 统一报错。
func unknownKeys(raw []byte, target any) []string {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil {
		return nil
	}
	var collected []string
	collectUnknownKeys(top, reflect.TypeOf(target), "", &collected)
	sort.Strings(collected)
	return collected
}

// collectUnknownKeys 递归比对 obj 的键与结构体 json 标签，收集未知键路径（如 "server.foo"）。
func collectUnknownKeys(obj map[string]json.RawMessage, target reflect.Type, prefix string, collected *[]string) {
	for target.Kind() == reflect.Pointer {
		target = target.Elem()
	}
	if target.Kind() != reflect.Struct {
		return
	}

	fields := make(map[string]reflect.Type, target.NumField())
	for index := 0; index < target.NumField(); index++ {
		field := target.Field(index)
		if !field.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if name == "" || name == "-" {
			continue
		}
		fields[name] = field.Type
	}

	for key, value := range obj {
		path := key
		if prefix != "" {
			path = prefix + "." + key
		}
		fieldType, known := fields[key]
		if !known {
			*collected = append(*collected, path)
			continue
		}
		collectUnknownKeysValue(value, fieldType, path, collected)
	}
}

// collectUnknownKeysValue 仅对对象值（结构体/嵌套结构体）继续递归；数组和标量不做键检查。
func collectUnknownKeysValue(value json.RawMessage, target reflect.Type, path string, collected *[]string) {
	for target.Kind() == reflect.Pointer {
		target = target.Elem()
	}
	if target.Kind() != reflect.Struct {
		return
	}
	var nested map[string]json.RawMessage
	if err := json.Unmarshal(value, &nested); err != nil {
		return
	}
	collectUnknownKeys(nested, target, path, collected)
}
