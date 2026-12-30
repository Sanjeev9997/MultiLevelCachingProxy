# Multi-Level Caching Proxy

Asynchronous reverse caching proxy that cuts read latency and protects
the origin from traffic bursts.

**Stack:** Java, Spring WebFlux, Caffeine, Redis, Resilience4j,
Micrometer, k6

## Read path
Client → L1 (Caffeine) → singleflight → L2 (Redis) → Redis lock → origin

## Features
- Two-tier cache: in-memory L1 and shared Redis L2
- Request coalescing per instance, Redis lock across instances
- Probabilistic early refresh (XFetch)
- Invalidation through Redis pub/sub with versioned writes
- Circuit breaker on the origin, Prometheus metrics

## Results
Local k6 test: 200 virtual users, 60 s, 50 keys, 200 ms stub origin.

| Metric     | No cache | With cache (warmed up) |
|------------|----------|------------------------|
| Requests/s | 905      | 16,579                 |
| Median     | 216 ms   | 5.2 ms                 |
| p99        | 290 ms   | 105 ms                 |
| Failed     | 0        | 0                      |

## Run
```
docker run -d -p 6379:6379 redis:7
./mvnw spring-boot:run
curl -i http://localhost:8080/api/products/1
```

## Limitations
- The purge endpoint has no authentication
- Client headers are not forwarded to the origin
- Stale data is possible briefly during a purge race
- Tested on one machine only
