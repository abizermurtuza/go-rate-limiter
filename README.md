# go-rate-limiter

A distributed rate limiter written in Go using only the standard library. It sits behind my [load balancer](https://github.com/abizermurtuza/go-load-balancer), so every balancer instance enforces the same limit per client instead of each keeping its own.

- GCRA, a token bucket stored as one number per key: the time the key's next request is due. A check is O(1) and gives an exact `Retry-After`. It runs on the monotonic clock, so wall-clock jumps change nothing.
- Each key is owned by one `limiterd` node. Callers pick the node by rendezvous hashing over the healthy nodes, so nodes never talk to each other, and any number of balancers agree on where a key lives without coordinating.
- When a node fails a check, the caller stops using it at once and its keys move to the next node. A health probe brings it back. Only the dead node's keys move.
- A denial is cached in the caller until its retry time, so a client over its limit costs no network calls. In the chaos test the cache answered 98% of decisions.
- If no node answers, the caller applies a fallback rule locally. A limiter outage loosens limits instead of removing them.
- Rules reload within 2 s of an edit. An invalid edit is logged and ignored.
- `GET /metrics` serves decisions by rule and result, and the number of keys held, in the Prometheus format.
- A sweeper drops keys whose bucket has refilled, so idle clients cost no memory.

## Run it

```sh
cp rules.example.json rules.json
go run ./cmd/limiterd -listen :9200 -rules rules.json

curl -X POST localhost:9200/check -d '{"key":"ip:1.2.3.4","rule":"default"}'
# {"allowed":true,"remaining":19,"retry_after_ms":0}
```

Start more nodes on other ports and list them all in each caller.

## Use it from Go

```go
c, err := client.New(ctx, client.Config{
	Nodes:    []string{"http://limiter1:9200", "http://limiter2:9200", "http://limiter3:9200"},
	Rule:     "default",
	Timeout:  50 * time.Millisecond,          // the default
	Fallback: limiter.Rule{Rate: 5, Burst: 10}, // used here when no node answers
})
res, src := c.Allow(ctx, "ip:1.2.3.4") // src: limiter, cache or fallback
```

Every caller must spell the node URLs the same way. Their order doesn't matter.

## Rules

| Field | Meaning |
|---|---|
| `rate` | requests per second, sustained (0.001 to 1e6) |
| `burst` | requests an idle key may send back to back (1 to 1e6) |

Rule names are 1-64 letters, digits, `_` or `-`. A rule is part of the key, so two rules never share a bucket.

## Trade-offs

- A node keeps its buckets only in memory. When a node dies or restarts, each of its keys starts over with a full bucket on the next node, so a client can get one extra burst. The chaos test checks that bound.
- A slow check (over the timeout) also takes a node out until its next probe, about 1 s. Its keys then move and get the same one extra burst.
- The fallback rule applies per balancer. With N balancers and every node down, a client can get N times the fallback rate, so set it to the real limit divided by N.
- If you already run Redis, or limits must survive restarts exactly, GCRA as a Lua script in Redis does the same job with one dependency. I built the nodes myself because the distribution is the interesting part.
- Not done yet: leasing tokens to callers in batches (see Results), replicating buckets to a second node, and authentication. Keep `limiterd` on a private network: anyone who can reach `/check` can spend another client's tokens.

## Test

```sh
go test -race ./...               # includes the chaos test: 3 nodes, 2 callers, one node killed under load
go test -run '^$' -bench . ./...  # per-check cost
```

## Results

All on one laptop (i7-12700H, Windows 11, Go 1.27.5).

Go benchmarks, parallel:

| Benchmark | Cost |
|---|---|
| `limiter.Allow`, in memory | 53 ns |
| A cached denial in the client | 54 ns, 0 allocations |
| A remote check over loopback HTTP | 32-36 µs |

Through the load balancer with `cmd/loadtest` (32 workers, 10 s, one backend, 3 limiter nodes). Every worker shares one IP, so all checks go to one key on one node:

| Setup | Throughput | p50 | p99 |
|---|---|---|---|
| Balancer without rate limiting | 17,581-18,948 req/s | 1.7 ms | 4.1-4.6 ms |
| Rate limiting, every request allowed | 12,446-12,960 req/s | 2.3-2.4 ms | 5.1-5.2 ms |
| Client over a 100/s limit (burst 100) | 35,480 req/s answered, 110 req/s allowed | 2.7 ms | 24 ms |
| Rate limiting, all limiter nodes down | 16,786 req/s | 1.7 ms | 4.6 ms |

Checking every allowed request with a node costs about 0.7 ms at p50 and 30% of throughput, because the limiter shares the CPU with everything else here. Over-limit traffic is cheap: cached denials answered 35k req/s, and 110 req/s got through, which is the 100/s rate plus the burst of 100 spread over the 10 s run. With every node down the fallback runs in-process, so throughput is close to having no limiter. If the 30% matters, the next step is leasing tokens to each balancer in batches, which cuts checks per allowed request.
