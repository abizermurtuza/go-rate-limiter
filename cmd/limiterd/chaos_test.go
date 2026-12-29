package main

import (
	"context"
	"fmt"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abizermurtuza/go-rate-limiter/client"
	"github.com/abizermurtuza/go-rate-limiter/limiter"
)

// TestChaosNodeKilledUnderLoad runs 3 limiter nodes and 2 callers (two balancers) sharing
// them, kills one node partway through, and checks that the limit still holds across both
// callers: at most one extra burst per key from the move, plus the fallback bursts, plus
// with batching the tokens each caller still holds from the dead node.
func TestChaosNodeKilledUnderLoad(t *testing.T) {
	for _, batch := range []int{1, 5} {
		t.Run(fmt.Sprint("batch=", batch), func(t *testing.T) { chaos(t, batch) })
	}
}

func chaos(t *testing.T, batch int) {
	rule := limiter.Rule{Rate: 50, Burst: 20}
	fallback := limiter.Rule{Rate: 10, Burst: 5}
	const keys, callers, workers = 30, 2, 8 // enough keys that every node owns some: with 10, one owns none 1.7% of the time

	var nodes []*httptest.Server
	var urls []string
	for range 3 {
		s := httptest.NewServer(newServer(map[string]limiter.Rule{"default": rule}).routes())
		defer s.Close()
		nodes, urls = append(nodes, s), append(urls, s.URL)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var cs []*client.Client
	for range callers {
		c, err := client.New(ctx, client.Config{Nodes: urls, Rule: "default", HealthInterval: 50 * time.Millisecond, Fallback: fallback, Batch: batch})
		if err != nil {
			t.Fatal(err)
		}
		cs = append(cs, c)
	}

	var allowed [keys]atomic.Int64
	var bySource [client.Leased + 1]atomic.Int64
	start := time.Now()
	deadline := start.Add(1500 * time.Millisecond)
	var wg sync.WaitGroup
	for _, c := range cs {
		for w := range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := w; time.Now().Before(deadline); i++ {
					k := i % keys
					res, src := c.Allow(ctx, fmt.Sprint("ip:", k))
					bySource[src].Add(1)
					if res.Allowed {
						allowed[k].Add(1)
					}
				}
			}()
		}
	}
	time.Sleep(500 * time.Millisecond)
	nodes[1].Close()
	wg.Wait()
	elapsed := time.Since(start).Seconds()

	steady := float64(rule.Burst) + rule.Rate*elapsed
	limit := steady + float64(rule.Burst) + callers*float64(fallback.Burst+batch)
	var total int64
	for k := range allowed {
		n := allowed[k].Load()
		total += n
		if float64(n) > limit {
			t.Errorf("key %d: %d allowed in %.2fs, limit %.0f", k, n, elapsed, limit)
		}
	}
	t.Logf("%d allowed across %d keys in %.2fs (steady-state %.0f per key); decided by limiter %d, lease %d, cache %d, fallback %d",
		total, keys, elapsed, steady, bySource[client.Remote].Load(), bySource[client.Leased].Load(), bySource[client.Cached].Load(), bySource[client.Fallback].Load())
	if float64(total) < 0.8*keys*rule.Rate*elapsed {
		t.Errorf("only %d allowed: the limiter must not deny traffic that is within the limit", total)
	}
	for i, c := range cs {
		if c.Nodes()[1].Alive {
			t.Errorf("caller %d still sends checks to the killed node", i)
		}
	}
}
