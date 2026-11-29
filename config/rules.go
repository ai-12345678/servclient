package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/ai-12345678/servclient/httpc"
)

// ruleSpec 基于响应内容的声明式规则，用于 [[http.failure_rules]] 与 [[http.retry.rules]]。
// 写了的条件全部满足才算命中；按顺序匹配，第一条命中的规则生效。只对收到 HTTP 响应的情况生效
// （网络错误、超时仍按内置规则处理）。
//
//	[[http.failure_rules]]          # 200 + {"status":"error"} 计入熔断
//	json_field = "status"
//	equals     = ["error", "fail"]
//
//	[[http.retry.rules]]            # {"code":1001}（引擎繁忙）换实例重试
//	json_field = "code"
//	equals     = ["1001"]
type ruleSpec struct {
	Status       []int    `toml:"status"`        // 状态码在其中（不写表示任意）
	JSONField    string   `toml:"json_field"`    // 响应体 JSON 字段，点号分隔，如 "data.code"
	Equals       []string `toml:"equals"`        // 配合 json_field：字段值（数字 / 布尔转为字符串）等于其一；不写表示字段存在即可
	BodyContains string   `toml:"body_contains"` // 响应体包含该字符串
	Header       string   `toml:"header"`        // 响应头存在
	HeaderEquals []string `toml:"header_equals"` // 配合 header：响应头值等于其一
	Decision     string   `toml:"decision"`      // yes（默认：算失败 / 重试）或 no（不算失败 / 不重试）
}

type rule struct {
	spec   ruleSpec
	path   []string
	equals map[string]bool
	status map[int]bool
	yes    bool
}

func compileRules(specs []ruleSpec, where string) ([]rule, error) {
	out := make([]rule, 0, len(specs))
	for i, s := range specs {
		r := rule{spec: s, yes: true}
		switch strings.ToLower(s.Decision) {
		case "", "yes":
		case "no":
			r.yes = false
		default:
			return nil, fmt.Errorf("%s[%d].decision: unknown %q (yes / no)", where, i, s.Decision)
		}
		if len(s.Status) == 0 && s.JSONField == "" && s.BodyContains == "" && s.Header == "" {
			return nil, fmt.Errorf("%s[%d]: at least one of status / json_field / body_contains / header is required", where, i)
		}
		if len(s.Equals) > 0 && s.JSONField == "" {
			return nil, fmt.Errorf("%s[%d]: equals requires json_field", where, i)
		}
		if len(s.HeaderEquals) > 0 && s.Header == "" {
			return nil, fmt.Errorf("%s[%d]: header_equals requires header", where, i)
		}
		if s.JSONField != "" {
			r.path = strings.Split(s.JSONField, ".")
		}
		if len(s.Equals) > 0 {
			r.equals = map[string]bool{}
			for _, v := range s.Equals {
				r.equals[v] = true
			}
		}
		if len(s.Status) > 0 {
			r.status = map[int]bool{}
			for _, c := range s.Status {
				r.status[c] = true
			}
		}
		out = append(out, r)
	}
	return out, nil
}

func (r *rule) match(resp *httpc.Response) bool {
	if resp == nil {
		return false
	}
	if r.status != nil && !r.status[resp.StatusCode] {
		return false
	}
	if r.spec.BodyContains != "" && !bytes.Contains(resp.Body, []byte(r.spec.BodyContains)) {
		return false
	}
	if h := r.spec.Header; h != "" {
		vals := resp.Header.Values(h)
		if len(vals) == 0 {
			return false
		}
		if len(r.spec.HeaderEquals) > 0 && !containsAny(r.spec.HeaderEquals, vals) {
			return false
		}
	}
	if r.path != nil {
		v, ok := jsonField(resp.Body, r.path)
		if !ok {
			return false
		}
		if r.equals != nil && !r.equals[v] {
			return false
		}
	}
	return true
}

// evalRules 返回第一条命中规则的判定（matched=false 表示都没命中）。
func evalRules(rules []rule, resp *httpc.Response) (yes, matched bool) {
	for i := range rules {
		if rules[i].match(resp) {
			return rules[i].yes, true
		}
	}
	return false, false
}

func containsAny(want, got []string) bool {
	for _, w := range want {
		for _, g := range got {
			if w == g {
				return true
			}
		}
	}
	return false
}

// jsonField 取 JSON 中点号路径的值并转为字符串（字符串原样、数字按最短格式、布尔 true/false、null 为 "null"）。
func jsonField(body []byte, path []string) (string, bool) {
	if len(body) == 0 {
		return "", false
	}
	var v any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return "", false
	}
	for _, p := range path {
		switch x := v.(type) {
		case map[string]any:
			var ok bool
			if v, ok = x[p]; !ok {
				return "", false
			}
		case []any:
			i, err := strconv.Atoi(p)
			if err != nil || i < 0 || i >= len(x) {
				return "", false
			}
			v = x[i]
		default:
			return "", false
		}
	}
	switch x := v.(type) {
	case string:
		return x, true
	case json.Number:
		return x.String(), true
	case bool:
		return strconv.FormatBool(x), true
	case nil:
		return "null", true
	default:
		b, _ := json.Marshal(x)
		return string(b), true
	}
}

// failureFunc 组合声明式规则与命名函数：规则优先，未命中再交给命名函数，最后内置规则。
func failureFunc(rules []rule, named httpc.FailureFunc) httpc.FailureFunc {
	if len(rules) == 0 {
		return named
	}
	return func(req *httpc.Request, resp *httpc.Response, err error) httpc.FailureDecision {
		if err == nil {
			if yes, ok := evalRules(rules, resp); ok {
				if yes {
					return httpc.FailureYes
				}
				return httpc.FailureNo
			}
		}
		if named != nil {
			return named(req, resp, err)
		}
		return httpc.FailureDefault
	}
}

func retryFunc(rules []rule, named httpc.RetryFunc) httpc.RetryFunc {
	if len(rules) == 0 {
		return named
	}
	return func(req *httpc.Request, resp *httpc.Response, err error) httpc.RetryDecision {
		if err == nil {
			if yes, ok := evalRules(rules, resp); ok {
				if yes {
					return httpc.RetryYes
				}
				return httpc.RetryNo
			}
		}
		if named != nil {
			return named(req, resp, err)
		}
		return httpc.RetryDefault
	}
}

// degradeFunc 组合路径过滤与命名函数：skip_paths 命中 → 不降级；only_paths 未命中 → 不降级；
// 其余交给命名函数，最后按 Triggers。
func degradeFunc(skip, only []string, named httpc.DegradeFunc) httpc.DegradeFunc {
	if len(skip) == 0 && len(only) == 0 {
		return named
	}
	return func(req *httpc.Request, resp *httpc.Response, cause error) httpc.DegradeDecision {
		path := req.Path
		if i := strings.IndexByte(path, '?'); i >= 0 {
			path = path[:i]
		}
		for _, p := range skip {
			if strings.HasPrefix(path, p) {
				return httpc.DegradeNo
			}
		}
		if len(only) > 0 {
			hit := false
			for _, p := range only {
				if strings.HasPrefix(path, p) {
					hit = true
					break
				}
			}
			if !hit {
				return httpc.DegradeNo
			}
		}
		if named != nil {
			return named(req, resp, cause)
		}
		return httpc.DegradeDefault
	}
}
