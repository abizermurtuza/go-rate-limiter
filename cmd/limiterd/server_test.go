package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/abizermurtuza/go-rate-limiter/limiter"
)

func post(t *testing.T, url, body string) (int, checkResponse) {
	t.Helper()
	resp, err := http.Post(url+"/check", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var cr checkResponse
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&cr); err != nil {
			t.Fatal(err)
		}
	}
	return resp.StatusCode, cr
}

func TestCheck(t *testing.T) {
	s := newServer(map[string]limiter.Rule{"slow": {Rate: 1, Burst: 2}, "other": {Rate: 1, Burst: 1}})
	srv := httptest.NewServer(s.routes())
	defer srv.Close()

	for i, want := range []bool{true, true, false} {
		code, r := post(t, srv.URL, `{"key":"ip:1.2.3.4","rule":"slow"}`)
		if code != 200 || r.Allowed != want {
			t.Fatalf("request %d: %d %+v, want allowed=%v", i, code, r, want)
		}
		if !want && (r.RetryAfterMs < 900 || r.RetryAfterMs > 1000) {
			t.Fatalf("retry_after_ms = %d, want about 1000", r.RetryAfterMs)
		}
	}
	if _, r := post(t, srv.URL, `{"key":"ip:1.2.3.4","rule":"other"}`); !r.Allowed {
		t.Fatal("a different rule must have its own bucket for the same key")
	}

	if _, r := post(t, srv.URL, `{"key":"batch","rule":"slow","n":5}`); r.Granted != 2 || r.Remaining != 0 {
		t.Fatalf("asking for 5 with a burst of 2: %+v, want 2 granted", r)
	}

	for _, bad := range []string{`{"key":"k","rule":"slow","n":-1}`, `not json`, `{"key":"","rule":"slow"}`, `{"key":"k","rule":"nope"}`, `{"key":"` + strings.Repeat("x", 300) + `","rule":"slow"}`} {
		if code, _ := post(t, srv.URL, bad); code != http.StatusBadRequest {
			t.Errorf("%.40s: got %d, want 400", bad, code)
		}
	}

	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	for _, want := range []string{
		`limiter_decisions_total{rule="slow",result="allowed"} 4`, // 2 single checks + a batch of 2
		`limiter_decisions_total{rule="slow",result="denied"} 1`,
		`limiter_keys 3`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("metrics missing %q:\n%s", want, body)
		}
	}
}

func TestParseRules(t *testing.T) {
	if _, err := parseRules([]byte(`{"rules":{"default":{"rate":10,"burst":20}}}`)); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		`{"rules":{}}`,
		`{"rules":{"a b":{"rate":1,"burst":1}}}`,
		`{"rules":{"x":{"rate":0,"burst":1}}}`,
		`{"rules":{"x":{"rate":1,"brust":1}}}`,
	} {
		if _, err := parseRules([]byte(bad)); err == nil {
			t.Errorf("%s should be rejected", bad)
		}
	}
}

func TestWatchRules(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.json")
	write := func(s string) {
		if err := os.WriteFile(path, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	first := `{"rules":{"a":{"rate":1,"burst":1}}}`
	write(first)
	rules, _ := parseRules([]byte(first))
	s := newServer(rules)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.watchRules(ctx, path, []byte(first), 10*time.Millisecond)

	write(`{"rules":{"b":`) // a broken edit
	time.Sleep(100 * time.Millisecond)
	if _, ok := (*s.rules.Load())["a"]; !ok {
		t.Fatal("an invalid edit must keep the old rules")
	}
	write(`{"rules":{"b":{"rate":1,"burst":1}}}`)
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, ok := (*s.rules.Load())["b"]; ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("valid edit was not applied")
		}
	}
}
