package provider

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/ai-12345678/servclient/govern"
	"github.com/ai-12345678/servclient/httpc"
	"github.com/ai-12345678/servclient/ws"
)

func TestClassify(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"explicit fatal", Fatal("v", "E_AUTH", errors.New("bad key")), ClassFatal},
		{"explicit failover", Failover("v", "E_BUSY", nil), ClassFailover},
		{"wrapped explicit", fmt.Errorf("wrap: %w", Fatal("v", "x", nil)), ClassFatal},
		{"canceled", context.Canceled, ClassCanceled},
		{"rate limited", govern.ErrRateLimited, ClassFailover},
		{"breaker open", fmt.Errorf("x: %w", govern.ErrServiceBreakerOpen), ClassFailover},
		{"no instance", govern.ErrNoAvailableInstance, ClassFailover},
		{"timeout", context.DeadlineExceeded, ClassFailover},
		{"http 503", &httpc.StatusError{StatusCode: 503}, ClassFailover},
		{"http 429", &httpc.StatusError{StatusCode: 429}, ClassFailover},
		{"http 400", &httpc.StatusError{StatusCode: 400}, ClassFatal},
		{"http biz failure", &httpc.FailureError{StatusCode: 200}, ClassFailover},
		{"marshal", &httpc.CodecError{Op: "marshal"}, ClassFatal},
		{"unmarshal", &httpc.CodecError{Op: "unmarshal"}, ClassFailover},
		{"ws dial network", &ws.DialError{Err: errors.New("refused")}, ClassFailover},
		{"ws dial 502", &ws.DialError{StatusCode: 502, Err: errors.New("x")}, ClassFailover},
		{"ws dial 401", &ws.DialError{StatusCode: 401, Err: errors.New("x")}, ClassFatal},
		{"ws idle timeout", ws.ErrIdleTimeout, ClassFailover},
		{"unknown", errors.New("connection reset"), ClassFailover},
	} {
		if got := Classify(tc.err); got != tc.want {
			t.Errorf("%s: got %s want %s", tc.name, got, tc.want)
		}
	}
	if Classify(nil) != 0 {
		t.Fatal("nil")
	}
	e := &Error{Provider: "v", Class: ClassFatal, Code: "E1", Err: errors.New("boom")}
	if e.Error() != "provider v: fatal [E1]: boom" || !errors.Is(e, e.Err) {
		t.Fatalf("Error(): %s", e)
	}
}

func TestBaseAndServiceHealth(t *testing.T) {
	g := govern.New(govern.Options{})
	g.Register(govern.ServiceConfig{Name: "a", Instances: []govern.InstanceConfig{{Addr: "x:1"}}})
	b := Base{ProviderName: "vendor", Health: ServiceHealth(g, "a")}
	if b.Name() != "vendor" || !b.Healthy() || !Healthy(b) {
		t.Fatal("healthy")
	}
	g.SetDegrade("a", true)
	if b.Healthy() {
		t.Fatal("manual degrade → unhealthy")
	}
	if ServiceHealth(g, "missing")() {
		t.Fatal("unregistered service is unhealthy")
	}
	if !Healthy(Base{ProviderName: "x"}) {
		t.Fatal("nil Health → healthy")
	}
}
