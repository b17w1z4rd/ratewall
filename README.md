# ratewall

A rate-limiting, load-balancing **HTTP reverse proxy** written in Go using only the standard library. It sits in front of a pool of backends and provides per-client rate limits, health-aware load balancing, retries, circuit breaking and Prometheus metrics.

```
client ──► rate limiter ──► balancer ──► circuit breaker ──► backend
   ▲      (token bucket /   (round robin /   (closed → open →        │
   │       sliding window)   P2C least-conn / half-open probe)       │
   │                         consistent hash)                        │
   └──────────── streamed response, hop-by-hop headers stripped ◄────┘
             active health checks (rise/fall) run in the background
```

## Quick start

```bash
go build ./cmd/ratewall
cp ratewall.example.json ratewall.json   # edit backends
./ratewall -config ratewall.json
curl -i -H 'X-API-Key: alice' http://127.0.0.1:8000/anything
curl http://127.0.0.1:8000/__ratewall/metrics
```

```json
{
  "listen": "127.0.0.1:8000",
  "backends": ["http://127.0.0.1:9001", "http://127.0.0.1:9002"],
  "strategy": "least_conn",
  "rate_limit": {"algorithm": "token_bucket", "rate": 10, "burst": 20, "key_header": "X-API-Key"},
  "health_check": {"path": "/healthz", "interval": "2s", "timeout": "500ms", "rise": 2, "fall": 2},
  "breaker": {"threshold": 5, "cooldown": "10s"},
  "max_retries": 2
}
```

## Features

### Rate limiting (`limiter/`)
- **Token bucket**: allows bursts up to `burst`, with a sustained `rate`/s. Refill is computed lazily on access, so an idle client costs nothing.
- **Sliding window counter**: a fixed quota per window, approximated with two counters (`prev × (1 − elapsed) + curr`). It uses O(1) memory per key and avoids the 2× burst that naive fixed windows allow at the boundary. The tests check this directly.
- Clients are keyed by a header such as `X-API-Key` or by client IP. `X-Forwarded-For` is only trusted when explicitly enabled.
- State is held in a **64-way sharded map** to reduce lock contention. Idle token buckets are swept, which is lossless because a full bucket is the same as a new one.
- Responses carry `X-RateLimit-Limit` and `X-RateLimit-Remaining`. Rejected requests get `429` with `Retry-After`.

### Load balancing (`balancer/`)
- **Round robin** over the currently available backends, so a failed node's share is spread evenly rather than doubling the load on its neighbour. The tests caught this bug.
- **Least connections** using the *power of two random choices*: sample two backends and take the one with fewer in-flight requests. This is lock-free and close to a global least-connections choice.
- **Consistent hashing** with 160 virtual nodes per backend for sticky sessions. When a backend fails, *only* its own keys move. The test asserts that the number of moved keys equals the number of keys the failed backend owned.

### Resilience
- **Active health checks** with rise/fall hysteresis, so a flapping backend does not bounce in and out.
- **Circuit breaker** per backend: opens after N consecutive failures (connection errors or 5xx), rejects traffic during the cooldown, then sends **one** half-open probe.
- **Retries** go to a *different* backend, and only for idempotent requests without a body (`GET`/`HEAD`/`OPTIONS`). A response is never retried once bytes have reached the client.
- Hop-by-hop headers (RFC 9110 §7.6.1, plus any listed in `Connection`) are stripped in both directions. `X-Forwarded-For`/`-Host`/`-Proto` are set. Responses are streamed with flushing, so SSE and chunked bodies work.
- Graceful shutdown drains in-flight requests.

### Observability
`GET /__ratewall/metrics` returns Prometheus text format, implemented without a client library: requests by backend and status class, rate-limited, no-backend and retry counters, backend up/breaker state, and a latency histogram.

## Tests

```bash
go test -race ./...
```

- **limiter:** burst and refill with an injected clock, accurate sustained rate over 1,000 requests (this caught a floating-point drift bug), lossless sweeping, sliding-window boundary smoothing, and exactness under 16 concurrent goroutines.
- **balancer:** even round-robin distribution with a node down, P2C preferring idle nodes in about the theoretical 43.75% of picks, consistent-hash load balance and minimal remapping, retry exclusion, and the full breaker state machine.
- **proxy:** end-to-end tests with real `httptest` backends covering forwarding and header hygiene, 429s per API key, retry past a dead backend (with no retry for POST), the breaker opening on 5xx, health-check eviction and recovery, metrics output, and config validation.

## License

MIT
