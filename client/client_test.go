package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abizermurtuza/go-rate-limiter/limiter"
)

// fakeNode is a stand-in for limiterd that counts the checks it answers.
func fakeNode(t *testing.T, r limiter.Rule) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	l := limiter.New()
	var calls atomic.Int64
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/health" {
			return
		}
		calls.Add(1)
		var cr checkRequest
		_ = json.NewDecoder(req.Body).Decode(&cr)
		res := l.Allow(cr.Key, r)
		_ = json.NewEncoder(w).Encode(checkResponse{res.Allowed, res.Remaining, res.RetryAfter.Milliseconds() + 1})
	}))
	t.Cleanup(s.Close)
	return s, &calls
}

func newClient(t *testing.T, nodes ...string) *Client {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c, err := New(ctx, Config{Nodes: nodes, Rule: "default", HealthInterval: 10 * time.Millisecond, Fallback: limiter.Rule{Rate: 1, Burst: 2}})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestOwnershipSpreadsAndMovesOnlyTheDeadNodesKeys(t *testing.T) {
	c := newClient(t, "http://a:9200", "http://b:9200", "http://c:9200")
	const keys = 30000
	before := make([]*node, keys)
	count := map[string]int{}
	for i := range before {
		before[i] = c.owner(fmt.Sprint("ip:", i))
		count[before[i].url]++
	}
	for u, n := range count {
		if n < keys/3*95/100 || n > keys/3*105/100 {
			t.Errorf("%s owns %d of %d keys, want about a third", u, n, keys)
		}
	}

	c.nodes[2].alive.Store(false)
	for i, was := range before {
		now := c.owner(fmt.Sprint("ip:", i))
		if was != c.nodes[2] && now != was {
			t.Fatalf("key %d moved from %s to %s, though its node is still alive", i, was.url, now.url)
		}
		if now == c.nodes[2] {
			t.Fatal("a dead node must own no keys")
		}
	}
}

func TestOwnerIgnoresNodeOrder(t *testing.T) {
	a := newClient(t, "http://a:9200", "http://b:9200", "http://c:9200")
	b := newClient(t, "http://c:9200", "http://a:9200", "http://b:9200")
	for i := range 1000 {
		k := fmt.Sprint("ip:", i)
		if a.owner(k).url != b.owner(k).url {
			t.Fatalf("callers listing the same nodes in a different order disagree on %s", k)
		}
	}
}

func TestDenialIsCached(t *testing.T) {
	s, calls := fakeNode(t, limiter.Rule{Rate: 1, Burst: 1})
	c := newClient(t, s.URL)
	ctx := context.Background()

	if res, src := c.Allow(ctx, "k"); !res.Allowed || src != Remote {
		t.Fatalf("first: %+v from %v", res, src)
	}
	if res, src := c.Allow(ctx, "k"); res.Allowed || src != Remote {
		t.Fatalf("second: %+v from %v, want a denial from the node", res, src)
	}
	for range 10 {
		if res, src := c.Allow(ctx, "k"); res.Allowed || src != Cached || res.RetryAfter <= 0 {
			t.Fatalf("while denied: %+v from %v, want the cached denial", res, src)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("node got %d checks, want 2: cached denials must not reach it", calls.Load())
	}
	if res, src := c.Allow(ctx, "other"); !res.Allowed || src != Remote {
		t.Fatal("a denial must only cover its own key")
	}
}

func TestFallbackWhenNoNodeAnswers(t *testing.T) {
	s, _ := fakeNode(t, limiter.Rule{Rate: 1, Burst: 100})
	c := newClient(t, s.URL)
	s.Close()

	want := []bool{true, true, false} // the fallback rule's burst is 2
	for i, w := range want {
		res, src := c.Allow(context.Background(), "k")
		if res.Allowed != w || src != Fallback {
			t.Fatalf("request %d: %+v from %v, want allowed=%v from the fallback", i, res, src, w)
		}
	}
	if c.Nodes()[0].Alive {
		t.Fatal("a node that failed a check must be marked dead")
	}
}

func TestDeadNodeRejoins(t *testing.T) {
	s, _ := fakeNode(t, limiter.Rule{Rate: 1, Burst: 100})
	c := newClient(t, s.URL)
	c.nodes[0].alive.Store(false)
	for deadline := time.Now().Add(2 * time.Second); !c.Nodes()[0].Alive; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("a healthy node must rejoin after a passing probe")
		}
	}
	if _, src := c.Allow(context.Background(), "k"); src != Remote {
		t.Fatalf("after rejoining: decided by %v, want the node", src)
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	for _, cfg := range []Config{
		{Rule: "default", Fallback: limiter.Rule{Rate: 1, Burst: 1}},
		{Nodes: []string{"localhost:9200"}, Rule: "default", Fallback: limiter.Rule{Rate: 1, Burst: 1}},
		{Nodes: []string{"http://a:9200"}, Fallback: limiter.Rule{Rate: 1, Burst: 1}},
		{Nodes: []string{"http://a:9200"}, Rule: "default"},
	} {
		if _, err := New(context.Background(), cfg); err == nil {
			t.Errorf("%+v should be rejected", cfg)
		}
	}
}
