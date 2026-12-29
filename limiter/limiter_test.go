package limiter

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func fake() (*Limiter, *int64) {
	var now int64
	l := New()
	l.clock = func() int64 { return now }
	return l, &now
}

func TestAllow(t *testing.T) {
	l, now := fake()
	r := Rule{Rate: 10, Burst: 3} // one request per 100 ms, 3 at once
	steps := []struct {
		at        time.Duration
		allowed   bool
		remaining int
		retry     time.Duration
	}{
		{0, true, 2, 0},
		{0, true, 1, 0},
		{0, true, 0, 0},
		{0, false, 0, 100 * time.Millisecond}, // burst used up
		{50 * time.Millisecond, false, 0, 50 * time.Millisecond},
		{100 * time.Millisecond, true, 0, 0}, // one token refilled
		{100 * time.Millisecond, false, 0, 100 * time.Millisecond},
		{10 * time.Second, true, 2, 0}, // idle for long: a full bucket, never more than burst
	}
	for i, s := range steps {
		*now = int64(s.at)
		got := l.Allow("k", r)
		if got.Allowed != s.allowed || got.Remaining != s.remaining || got.RetryAfter != s.retry {
			t.Fatalf("step %d at %v: got %+v, want allowed=%v remaining=%d retry=%v", i, s.at, got, s.allowed, s.remaining, s.retry)
		}
	}
	if l.Allow("other", r).Remaining != 2 {
		t.Fatal("keys must not share a bucket")
	}
}

func TestTake(t *testing.T) {
	l, now := fake()
	r := Rule{Rate: 10, Burst: 5}
	steps := []struct {
		at               time.Duration
		n, granted, left int
		retry            time.Duration
	}{
		{0, 3, 3, 2, 0},
		{0, 3, 2, 0, 0}, // only 2 left: a partial grant
		{0, 3, 0, 0, 100 * time.Millisecond},
		{250 * time.Millisecond, 3, 2, 0, 0}, // 2.5 tokens refilled; only whole tokens are granted
		{300 * time.Millisecond, 0, 1, 0, 0}, // n < 1 counts as 1
	}
	for i, s := range steps {
		*now = int64(s.at)
		granted, res := l.Take("k", r, s.n)
		if granted != s.granted || res.Allowed != (s.granted > 0) || res.Remaining != s.left || res.RetryAfter != s.retry {
			t.Fatalf("step %d: granted %d, %+v; want granted %d, remaining %d, retry %v", i, granted, res, s.granted, s.left, s.retry)
		}
	}
}

func TestSweep(t *testing.T) {
	l, now := fake()
	r := Rule{Rate: 1, Burst: 5}
	l.Allow("idle", r)
	*now = int64(2 * time.Second)
	l.Allow("busy", r)
	l.Sweep()
	if l.Len() != 1 {
		t.Fatalf("after sweep: %d keys, want only the busy one", l.Len())
	}
	if got := l.Allow("idle", r); got.Remaining != 4 {
		t.Fatalf("a swept key must behave like a fresh one: %+v", got)
	}
}

func TestValidate(t *testing.T) {
	for _, r := range []Rule{{0, 1}, {-1, 1}, {1, 0}, {2e6, 1}, {1, 2e6}} {
		if r.Validate() == nil {
			t.Errorf("%+v should be rejected", r)
		}
	}
	if err := (Rule{Rate: 100, Burst: 200}).Validate(); err != nil {
		t.Error(err)
	}
}

func TestConcurrentAllowNeverExceedsBurst(t *testing.T) {
	l := New()
	r := Rule{Rate: 0.001, Burst: 1000} // effectively no refill during the test
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				if l.Allow("k", r).Allowed {
					allowed.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if allowed.Load() != 1000 {
		t.Fatalf("allowed %d of 5000, want exactly the burst of 1000", allowed.Load())
	}
}

func BenchmarkAllow(b *testing.B) {
	l := New()
	r := Rule{Rate: 1e6, Burst: 1e6}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			l.Allow("ip:192.0.2.1", r)
		}
	})
}
