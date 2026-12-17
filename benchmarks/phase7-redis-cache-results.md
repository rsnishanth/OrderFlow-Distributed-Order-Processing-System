# Phase 7: Redis Cache-Aside Benchmark Results

> All numbers below are from this single local benchmark run only, executed sequentially with **concurrency 1** (`100` warmup requests + `1,000` measured requests against `GET /api/products/prod-bench-1`).

## Environment

- **Date:** 2026-12-17
- **OS:** Windows 11 Home Single Language, Version 26H2 (Build 26300.10075)
- **`java -version`:**
  ```text
  openjdk version "21.0.13.1" 2026-11-17 LTS
  OpenJDK Runtime Environment Temurin-21.0.13.1+2 (build 21.0.13.1+2-LTS)
  OpenJDK 64-Bit Server VM Temurin-21.0.13.1+2 (build 21.0.13.1+2-LTS, mixed mode, sharing)
  ```
- **`docker --version`:** `Docker version 29.10.2, build 57d3ebd`
- **`docker compose version`:** `Docker Compose version v5.8.1`
- **Image tags:** `redis:7.4-alpine`, `postgres:16`, `apache/kafka:3.9.0`
- **Concurrency:** `1` (sequential)

## Exact Commands Used

1. **Seed PostgreSQL row (`inventory` table):**

```powershell
docker exec order-service-postgres psql -U orders_user -d orders_db -c "INSERT INTO inventory (id, available_quantity, version) VALUES ('prod-bench-1', 1000, 0) ON CONFLICT (id) DO UPDATE SET available_quantity = EXCLUDED.available_quantity;"
```

2. **Before run (cache OFF):**

```powershell
.\mvnw spring-boot:run "-Dspring-boot.run.arguments=--app.cache.enabled=false"
```

```powershell
.\benchmarks\product-read-benchmark.ps1 -Label "before-cache-off" -WarmupRequests 100 -MeasuredRequests 1000
```

3. **After run (cache ON):**

```powershell
.\mvnw spring-boot:run "-Dspring-boot.run.arguments=--app.cache.enabled=true"
```

```powershell
curl.exe -s http://localhost:8080/api/products/prod-bench-1
docker exec order-service-redis redis-cli EXISTS "products::prod-bench-1"
```

(`EXISTS` returned `1`.)

```powershell
.\benchmarks\product-read-benchmark.ps1 -Label "after-cache-on" -WarmupRequests 100 -MeasuredRequests 1000
```

## Measured Results

### Before — Cache OFF (PostgreSQL)

| Requests | Total Time (s) | Throughput (req/s) | Min (ms) | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1000 | 3.79 | 264.19 | 2.268 | 3.759 | 3.264 | 5.923 | 9.661 | 34.941 |

### After — Cache ON (Redis)

| Requests | Total Time (s) | Throughput (req/s) | Min (ms) | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1000 | 2.67 | 374.19 | 1.638 | 2.648 | 2.349 | 4.034 | 6.829 | 24.559 |

## Before vs. After Deltas

| Metric | Before (Cache OFF) | After (Cache ON) | Absolute Delta | Percent Change |
| :--- | :---: | :---: | :---: | :---: |
| **p50 latency** | 3.264 ms | 2.349 ms | -0.915 ms | -28.03% |
| **p95 latency** | 5.923 ms | 4.034 ms | -1.889 ms | -31.89% |
| **p99 latency** | 9.661 ms | 6.829 ms | -2.832 ms | -29.31% |
| **Avg latency** | 3.759 ms | 2.648 ms | -1.111 ms | -29.56% |
| **Min latency** | 2.268 ms | 1.638 ms | -0.630 ms | -27.78% |
| **Throughput** | 264.19 req/s | 374.19 req/s | +110.00 req/s | +41.64% |

## Raw Benchmark Output

### `before-cache-off`

```text
Benchmark [before-cache-off]: GET http://localhost:8080/api/products/prod-bench-1
Warmup: 100 requests...
Measuring: 1000 requests...

Results (before-cache-off)
----------------------------------------
Requests    : 1000
Total time  : 3.79 s
Throughput  : 264.19 req/s
Min         : 2.268 ms
Avg         : 3.759 ms
p50         : 3.264 ms
p95         : 5.923 ms
p99         : 9.661 ms
Max         : 34.941 ms
```

### `after-cache-on`

```text
Benchmark [after-cache-on]: GET http://localhost:8080/api/products/prod-bench-1
Warmup: 100 requests...
Measuring: 1000 requests...

Results (after-cache-on)
----------------------------------------
Requests    : 1000
Total time  : 2.67 s
Throughput  : 374.19 req/s
Min         : 1.638 ms
Avg         : 2.648 ms
p50         : 2.349 ms
p95         : 4.034 ms
p99         : 6.829 ms
Max         : 24.559 ms
```

## Notes

- Concurrency was **1 (sequential)**.
- Each condition (cache OFF and cache ON) was a **single run**; all numbers above are from this run only.
- The benchmark client, Spring Boot service, and Docker containers (`postgres:16`, `redis:7.4-alpine`, `apache/kafka:3.9.0`) all ran on the **same machine** over loopback, querying a single-row primary-key lookup (`inventory.id = 'prod-bench-1'`).
