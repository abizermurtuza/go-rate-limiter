# go-rate-limiter

A distributed rate limiter written in Go using only the standard library. It sits behind my [load balancer](https://github.com/abizermurtuza/go-load-balancer), so every balancer instance enforces the same limit per client instead of each keeping its own.

- GCRA, a token bucket stored as one number per key: the time the key's next request is due. A check is O(1) and gives an exact `Retry-After`. It runs on the monotonic clock, so wall-clock jumps change nothing.
- Each key is owned by one `limiterd` node. Callers pick the node by rendezvous hashing over the healthy nodes, so nodes never talk to each other, and any number of balancers agree on where a key lives without coordinating.
- When a node fails a check, the caller stops using it at once and its keys move to the next node. A health probe brings it back. Only the dead node's keys move.
- A denial is cached in the caller until its retry time, so a client over its limit costs no network calls. In the chaos test the cache answered 98% of decisions.
- Token batching: with `Batch` set, one check takes that many tokens from the node and the caller spends the rest locally for up to 1 s. A busy client then costs one network call per batch. Two callers can never get more than the bucket holds between them.
- If no node answers, the caller applies a fallback rule locally. A limiter outage loosens limits instead of removing them.
- Rules reload within 2 s of an edit. An invalid edit is logged and ignored.
- `GET /metrics` serves decisions by rule and result, and the number of keys held, in the Prometheus format.
- A sweeper drops keys whose bucket has refilled, so idle clients cost no memory.

## Run it

```sh
cp rules.example.json rules.json
go run ./cmd/limiterd -listen :9200 -rules rules.json

curl -X POST localhost:9200/check -d '{"key":"ip:1.2.3.4","rule":"default"}'
# {"allowed":true,"granted":1,"remaining":19,"retry_after_ms":0}

curl -X POST localhost:9200/check -d '{"key":"ip:5.6.7.8","rule":"default","n":10}'
# {"allowed":true,"granted":10,"remaining":10,"retry_after_ms":0}
```

`n` asks for that many tokens at once (default 1). The node grants as many as the bucket holds, up to `n`, and `granted` says how many.

Start more nodes on other ports and list them all in each caller.

## Use it from Go

```go
c, err := client.New(ctx, client.Config{
	Nodes:    []string{"http://limiter1:9200", "http://limiter2:9200", "http://limiter3:9200"},
	Rule:     "default",
	Timeout:  50 * time.Millisecond,          // the default
	Fallback: limiter.Rule{Rate: 5, Burst: 10}, // used here when no node answers
	Batch:    10,                                // tokens per check; 0 checks every request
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
- Batched tokens are held by the caller that took them. With a burst of 20, two balancers and `Batch: 10`, one balancer can hold all of a client's burst while the client's next request arrives through the other balancer and is denied. Keep `Batch` well under the burst divided by the number of balancers. Unspent tokens expire after 1 s, which only makes the limit stricter.
- When a node dies, the tokens callers leased from it stay spendable, so the extra allowance after a failure grows by up to `Batch` per caller per key. The chaos test runs with and without batching and checks that bound.
- Not done yet: replicating buckets to a second node, and authentication. Keep `limiterd` on a private network: anyone who can reach `/check` can spend another client's tokens.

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
| An allowed request with `Batch: 10` (one check per 10 requests) | 4.7 µs, against 46-49 µs for a remote check in the same run |

Through the load balancer with `cmd/loadtest` (32 workers, 10 s, one backend, 3 limiter nodes). Every worker shares one IP, so all checks go to one key on one node:

| Setup | Throughput | p50 | p99 |
|---|---|---|---|
| Balancer without rate limiting | 17,581-18,948 req/s | 1.7 ms | 4.1-4.6 ms |
| Rate limiting, every request allowed | 12,446-12,960 req/s | 2.3-2.4 ms | 5.1-5.2 ms |
| Client over a 100/s limit (burst 100) | 35,480 req/s answered, 110 req/s allowed | 2.7 ms | 24 ms |
| Rate limiting, all limiter nodes down | 16,786 req/s | 1.7 ms | 4.6 ms |

Checking every allowed request with a node costs about 0.7 ms at p50 and 30% of throughput, because the limiter shares the CPU with everything else here. Over-limit traffic is cheap: cached denials answered 35k req/s, and 110 req/s got through, which is the 100/s rate plus the burst of 100 spread over the 10 s run. With every node down the fallback runs in-process, so throughput is close to having no limiter. Token batching removes most of that cost (below).

### Token batching

A later session on the same laptop, with other apps running, so absolute numbers are lower than above. Each setup ran 3 times, interleaved; the table shows medians and ranges.

| Setup | Throughput | p50 | p99 |
|---|---|---|---|
| Balancer without rate limiting | 9,220 req/s (9,036-9,514) | 3.3 ms | 8.4 ms |
| Rate limiting, every request checked | 6,743 req/s (6,595-6,796) | 4.6 ms | 9.7 ms |
| Rate limiting, `batch: 10` | 9,097 req/s (8,918-9,603) | 3.3 ms | 8.9 ms |
| `batch: 50` (1 run) | 9,734 req/s | 3.1 ms | 8.0 ms |
| Client over a 100/s limit (burst 100), `batch: 10` | 110 req/s allowed | 3.8 ms | 33 ms |

With `batch: 10`, 90% of decisions came from leased tokens and exactly one request in ten reached a node. Throughput was within the run-to-run noise of no rate limiting. The over-limit row allows the same 110 req/s as without batching, so the limit holds. Raising the batch to 50 added nothing measurable.
