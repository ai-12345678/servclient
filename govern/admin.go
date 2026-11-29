package govern

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// AdminHandler 返回运维管理接口（人工摘除、权重、降级开关、状态查询）：
//
//	GET  /services                                   所有服务的状态
//	GET  /services/{svc}                             单个服务的状态
//	POST /services/{svc}/instances/{addr}/disable    摘除实例  body: {"mode":"hard|drain","ttl":"2h","drain":"30s","reason":"","operator":"","force":false}
//	POST /services/{svc}/instances/{addr}/enable     恢复实例
//	POST /services/{svc}/instances/{addr}/weight     调整权重  body: {"weight":50}
//	POST /services/{svc}/disable?tag=key:value       按标签摘除 body 同上
//	POST /services/{svc}/enable?tag=key:value        按标签恢复
//	POST /services/{svc}/degrade                     降级开关  body: {"on":true}
//	POST /services/{svc}/instances                   注入全量实例列表 body: [{"addr":"10.0.0.1:80","weight":100,"tags":{"idc":"bj"}}]
//	POST /services/{svc}/instances/retained/remove   立即删除保留中的实例（确认缩容是真实的）
//	POST /services/{svc}/instances/retained/keep     保留中的实例不再自动删除（判断注册中心数据有误）
//	GET  /services/{svc}/features                    治理能力开关状态
//	POST /services/{svc}/features                    切换治理能力 body: {"rate_limit":false,"service_breaker":true}
//
// 该接口可直接改变线上流量，务必只监听内网/本机地址或加上鉴权中间件。
// 挂载到子路径时请配合 http.StripPrefix 使用。
func (g *Governor) AdminHandler() http.Handler {
	c := g
	mux := http.NewServeMux()

	mux.HandleFunc("GET /services", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, c.AllStats())
	})
	mux.HandleFunc("GET /services/{svc}", func(w http.ResponseWriter, r *http.Request) {
		st, err := c.Stats(r.PathValue("svc"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, st)
	})
	mux.HandleFunc("POST /services/{svc}/instances/{addr}/disable", func(w http.ResponseWriter, r *http.Request) {
		opt, err := decodeDisable(r)
		if err != nil {
			writeErr(w, err)
			return
		}
		if err := c.DisableInstance(r.PathValue("svc"), r.PathValue("addr"), opt); err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "affected": 1})
	})
	mux.HandleFunc("POST /services/{svc}/instances/{addr}/enable", func(w http.ResponseWriter, r *http.Request) {
		if err := c.EnableInstance(r.PathValue("svc"), r.PathValue("addr")); err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "affected": 1})
	})
	mux.HandleFunc("POST /services/{svc}/instances/{addr}/weight", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Weight *int `json:"weight"`
		}
		if err := decodeBody(r, &body); err != nil {
			writeErr(w, err)
			return
		}
		if body.Weight == nil || *body.Weight < 0 {
			writeErr(w, badRequest("weight is required and must be >= 0"))
			return
		}
		if err := c.SetInstanceWeight(r.PathValue("svc"), r.PathValue("addr"), *body.Weight); err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})
	mux.HandleFunc("POST /services/{svc}/disable", func(w http.ResponseWriter, r *http.Request) {
		k, v, err := parseTag(r)
		if err != nil {
			writeErr(w, err)
			return
		}
		opt, err := decodeDisable(r)
		if err != nil {
			writeErr(w, err)
			return
		}
		n, err := c.DisableByTag(r.PathValue("svc"), k, v, opt)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "affected": n})
	})
	mux.HandleFunc("POST /services/{svc}/enable", func(w http.ResponseWriter, r *http.Request) {
		k, v, err := parseTag(r)
		if err != nil {
			writeErr(w, err)
			return
		}
		n, err := c.EnableByTag(r.PathValue("svc"), k, v)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "affected": n})
	})
	mux.HandleFunc("POST /services/{svc}/degrade", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			On *bool `json:"on"`
		}
		if err := decodeBody(r, &body); err != nil {
			writeErr(w, err)
			return
		}
		if body.On == nil {
			writeErr(w, badRequest(`"on" is required`))
			return
		}
		if err := c.SetDegrade(r.PathValue("svc"), *body.On); err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "manual_degrade": *body.On})
	})
	mux.HandleFunc("POST /services/{svc}/instances", func(w http.ResponseWriter, r *http.Request) {
		var list []InstanceConfig
		if err := decodeBody(r, &list); err != nil {
			writeErr(w, err)
			return
		}
		res, err := c.SetInstances(r.PathValue("svc"), list)
		if err != nil {
			if !errors.Is(err, ErrServiceNotFound) {
				err = badRequest(err.Error())
			}
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": res})
	})
	mux.HandleFunc("POST /services/{svc}/instances/retained/remove", func(w http.ResponseWriter, r *http.Request) {
		res, ok, err := c.RemoveRetainedInstances(r.PathValue("svc"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": ok, "result": res})
	})
	mux.HandleFunc("POST /services/{svc}/instances/retained/keep", func(w http.ResponseWriter, r *http.Request) {
		ok, err := c.KeepRetainedInstances(r.PathValue("svc"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": ok})
	})
	mux.HandleFunc("GET /services/{svc}/features", func(w http.ResponseWriter, r *http.Request) {
		fs, err := c.Features(r.PathValue("svc"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, fs)
	})
	mux.HandleFunc("POST /services/{svc}/features", func(w http.ResponseWriter, r *http.Request) {
		var body map[Feature]bool
		if err := decodeBody(r, &body); err != nil {
			writeErr(w, err)
			return
		}
		if len(body) == 0 {
			writeErr(w, badRequest(`body like {"rate_limit": false} is required`))
			return
		}
		svc := r.PathValue("svc")
		s, err := c.Service(svc)
		if err != nil {
			writeErr(w, err)
			return
		}
		// 先整体校验，避免部分生效
		for f, on := range body {
			if !s.knownFeature(f) {
				writeErr(w, badRequest(fmt.Sprintf("unknown feature %q", f)))
				return
			}
			if on {
				if err := s.featureConfigured(f); err != nil {
					writeErr(w, err)
					return
				}
			}
		}
		for f, on := range body {
			if err := c.SetFeature(svc, f, on); err != nil {
				writeErr(w, err)
				return
			}
		}
		fs, _ := c.Features(svc)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "features": fs})
	})
	return mux
}

type badRequestError string

func (e badRequestError) Error() string { return string(e) }
func badRequest(msg string) error       { return badRequestError(msg) }

func decodeBody(r *http.Request, v any) error {
	err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(v)
	if err != nil && !errors.Is(err, io.EOF) {
		return badRequest("invalid json: " + err.Error())
	}
	return nil
}

func decodeDisable(r *http.Request) (DisableOptions, error) {
	var body struct {
		Mode     string `json:"mode"`
		TTL      string `json:"ttl"`
		Drain    string `json:"drain"`
		Reason   string `json:"reason"`
		Operator string `json:"operator"`
		Force    bool   `json:"force"`
	}
	if err := decodeBody(r, &body); err != nil {
		return DisableOptions{}, err
	}
	opt := DisableOptions{Mode: ManualMode(body.Mode), Reason: body.Reason, Operator: body.Operator, Force: body.Force}
	switch opt.Mode {
	case "", ModeHard, ModeDrain:
	default:
		return opt, badRequest("mode must be hard or drain")
	}
	var err error
	if body.TTL != "" {
		if body.TTL == "never" {
			opt.TTL = -1
		} else if opt.TTL, err = time.ParseDuration(body.TTL); err != nil || opt.TTL <= 0 {
			return opt, badRequest(`invalid ttl, use e.g. "30m" or "never"`)
		}
	}
	if body.Drain != "" {
		if opt.DrainDuration, err = time.ParseDuration(body.Drain); err != nil || opt.DrainDuration <= 0 {
			return opt, badRequest(`invalid drain, use e.g. "30s"`)
		}
	}
	return opt, nil
}

func parseTag(r *http.Request) (string, string, error) {
	k, v, ok := strings.Cut(r.URL.Query().Get("tag"), ":")
	if !ok || k == "" {
		return "", "", badRequest("query parameter tag=key:value is required")
	}
	return k, v, nil
}

func writeErr(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	var br badRequestError
	switch {
	case errors.As(err, &br):
		code = http.StatusBadRequest
	case errors.Is(err, ErrServiceNotFound), errors.Is(err, ErrInstanceNotFound):
		code = http.StatusNotFound
	case errors.Is(err, ErrOffRatioExceeded), errors.Is(err, ErrFeatureNotConfigured):
		code = http.StatusConflict
	case errors.Is(err, ErrUnknownFeature):
		code = http.StatusBadRequest
	}
	writeJSON(w, code, map[string]any{"ok": false, "error": err.Error()})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
