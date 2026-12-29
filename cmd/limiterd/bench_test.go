package main

import (
	"context"
	"fmt"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/abizermurtuza/go-rate-limiter/client"
	"github.com/abizermurtuza/go-rate-limiter/limiter"
)

func benchClient(b *testing.B, rule limiter.Rule, batch int) *client.Client {
	s := httptest.NewServer(newServer(map[string]limiter.Rule{"default": rule}).routes())
	b.Cleanup(s.Close)
	ctx, cancel := context.WithCancel(context.Background())
	b.Cleanup(cancel)
	c, err := client.New(ctx, client.Config{Nodes: []string{s.URL}, Rule: "default", Fallback: limiter.Rule{Rate: 1, Burst: 1}, Batch: batch})
	if err != nil {
		b.Fatal(err)
	}
	return c
}

// BenchmarkRemoteCheck is one allowed check over loopback HTTP: the cost the balancer adds per request.
func BenchmarkRemoteCheck(b *testing.B) {
	c := benchClient(b, limiter.Rule{Rate: 1e6, Burst: 1e6}, 0)
	var n atomic.Int64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, src := c.Allow(context.Background(), fmt.Sprint("ip:", n.Add(1)%1000)); src != client.Remote {
				b.Error("decided by", src)
				return
			}
		}
	})
}

// BenchmarkBatchedCheck is an allowed request with Batch 10: one check in ten goes to the node.
func BenchmarkBatchedCheck(b *testing.B) {
	c := benchClient(b, limiter.Rule{Rate: 1e6, Burst: 1e6}, 10)
	var n atomic.Int64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if res, _ := c.Allow(context.Background(), fmt.Sprint("ip:", n.Add(1)%1000)); !res.Allowed {
				b.Error("denied")
				return
			}
		}
	})
}

// BenchmarkCachedDenial is a request from a client that is already over its limit.
func BenchmarkCachedDenial(b *testing.B) {
	c := benchClient(b, limiter.Rule{Rate: 0.001, Burst: 1}, 0)
	c.Allow(context.Background(), "k")
	c.Allow(context.Background(), "k") // denied by the node; cached from here on
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, src := c.Allow(context.Background(), "k"); src != client.Cached {
				b.Error("decided by", src)
				return
			}
		}
	})
}
