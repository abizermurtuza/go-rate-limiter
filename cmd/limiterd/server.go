package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/abizermurtuza/go-rate-limiter/limiter"
)

type server struct {
	rules  atomic.Pointer[map[string]limiter.Rule]
	lim    *limiter.Limiter
	counts sync.Map // rule name -> *[2]atomic.Uint64: allowed, denied
}

func newServer(rules map[string]limiter.Rule) *server {
	s := &server{lim: limiter.New()}
	s.rules.Store(&rules)
	return s
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /check", s.check)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "ok") })
	mux.HandleFunc("GET /metrics", s.metrics)
	return mux
}

type checkRequest struct {
	Key  string `json:"key"`
	Rule string `json:"rule"`
	N    int    `json:"n"` // tokens wanted, for callers that spend them locally; 0 means 1
}

type checkResponse struct {
	Allowed      bool  `json:"allowed"`
	Granted      int   `json:"granted"` // at most n; 0 when denied
	Remaining    int   `json:"remaining"`
	RetryAfterMs int64 `json:"retry_after_ms"`
}

func (s *server) check(w http.ResponseWriter, r *http.Request) {
	var req checkRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<10)).Decode(&req); err != nil {
		http.Error(w, "body must be JSON like {\"key\":\"...\",\"rule\":\"...\"}", http.StatusBadRequest)
		return
	}
	if req.Key == "" || len(req.Key) > 256 {
		http.Error(w, "key must be 1-256 bytes", http.StatusBadRequest)
		return
	}
	if req.N < 0 {
		http.Error(w, "n must be >= 0", http.StatusBadRequest)
		return
	}
	rule, ok := (*s.rules.Load())[req.Rule]
	if !ok {
		http.Error(w, "unknown rule", http.StatusBadRequest)
		return
	}
	granted, res := s.lim.Take(req.Rule+"\x00"+req.Key, rule, req.N) // the rule is part of the key, so rules never share buckets

	c, ok := s.counts.Load(req.Rule)
	if !ok {
		c, _ = s.counts.LoadOrStore(req.Rule, new([2]atomic.Uint64))
	}
	if res.Allowed {
		c.(*[2]atomic.Uint64)[0].Add(uint64(granted))
	} else {
		c.(*[2]atomic.Uint64)[1].Add(1)
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(checkResponse{
		Allowed:      res.Allowed,
		Granted:      granted,
		Remaining:    res.Remaining,
		RetryAfterMs: int64((res.RetryAfter + time.Millisecond - 1) / time.Millisecond), // round up, never early
	})
}

// metrics writes the Prometheus text format by hand. Rule names need no escaping: parseRules restricts them.
func (s *server) metrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	var names []string
	s.counts.Range(func(k, _ any) bool { names = append(names, k.(string)); return true })
	slices.Sort(names)

	fmt.Fprint(w, "# HELP limiter_decisions_total Tokens granted and checks denied, by rule.\n# TYPE limiter_decisions_total counter\n")
	for _, n := range names {
		c, _ := s.counts.Load(n)
		fmt.Fprintf(w, "limiter_decisions_total{rule=%q,result=\"allowed\"} %d\n", n, c.(*[2]atomic.Uint64)[0].Load())
		fmt.Fprintf(w, "limiter_decisions_total{rule=%q,result=\"denied\"} %d\n", n, c.(*[2]atomic.Uint64)[1].Load())
	}
	fmt.Fprintf(w, "# HELP limiter_keys Keys held in memory.\n# TYPE limiter_keys gauge\nlimiter_keys %d\n", s.lim.Len())
}
