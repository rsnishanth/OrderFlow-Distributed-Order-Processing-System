# OrderFlow

OrderFlow is an order processing system built with Spring Boot. It uses Java 21, Spring Boot, PostgreSQL, Kafka, Redis, and Docker. Orders flow through `POST /api/orders` -> transactional outbox -> Kafka -> inventory reservation -> order `CONFIRMED` or `CANCELLED`.

## Prerequisites

- Java 21
- Docker Desktop
- Git

Use `./mvnw` on macOS/Linux and `.\mvnw` on Windows PowerShell for Maven Wrapper commands.

## Quick Start

### Start PostgreSQL, Kafka, and Redis

```bash
docker compose up -d
```

### Run the Application

macOS/Linux:

```bash
./mvnw spring-boot:run
```

Windows PowerShell:

```powershell
.\mvnw spring-boot:run
```

The service starts on `http://localhost:8080`.

## API Examples

### Create an Order

```bash
curl -i -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "cust-123",
    "productId": "prod-456",
    "quantity": 2
  }'
```

Expected response (`201 Created`):

```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "customerId": "cust-123",
  "productId": "prod-456",
  "quantity": 2,
  "status": "PENDING",
  "createdAt": "2026-12-16T05:10:00.123456Z"
}
```

### Fetch an Order by ID

Replace `<order-id>` with the `id` returned from the previous step:

```bash
curl -i http://localhost:8080/api/orders/<order-id>
```

Expected response (`200 OK`):

```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "customerId": "cust-123",
  "productId": "prod-456",
  "quantity": 2,
  "status": "PENDING",
  "createdAt": "2026-12-16T05:10:00.123456Z"
}
```

### Send an Invalid Request (`quantity: 0`)

```bash
curl -i -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "cust-123",
    "productId": "prod-456",
    "quantity": 0
  }'
```

Expected response (`400 Bad Request`):

```json
{
  "timestamp": "2026-12-16T05:10:05.123456Z",
  "status": 400,
  "error": "Bad Request",
  "message": "Validation failed",
  "path": "/api/orders",
  "fieldErrors": {
    "quantity": "Quantity must be at least 1"
  }
}
```

### Fetch Product Inventory

Seed a product row in PostgreSQL:

```bash
docker exec order-service-postgres psql -U orders_user -d orders_db -c "INSERT INTO inventory (id, available_quantity, version) VALUES ('prod-bench-1', 1000, 0) ON CONFLICT (id) DO UPDATE SET available_quantity = EXCLUDED.available_quantity;"
```

Query the cached product endpoint:

```bash
curl -i http://localhost:8080/api/products/prod-bench-1
```

Expected response (`200 OK`):

```json
{
  "productId": "prod-bench-1",
  "availableQuantity": 1000
}
```

## Order Status Flow

Orders are created in `PENDING` status and transition asynchronously after inventory reservation:

- `PENDING` -> `CONFIRMED` when inventory is reserved.
- `PENDING` -> `CANCELLED` when inventory reservation fails due to insufficient stock or a missing product.

## Redis Cache-Aside

First read queries PostgreSQL and populates Redis (`products::prod-bench-1`, JSON-serialized, 5-minute TTL). Subsequent reads hit Redis directly, inventory reservations evict the key after commit, and Redis outages fall back transparently to PostgreSQL.

Local sequential benchmark (`100` warmup + `1,000` measured `GET /api/products/prod-bench-1` requests, concurrency `1`, three alternating before/after pairs, on one machine with the client and server co-located; numbers vary between runs) using [benchmarks/product-read-benchmark.ps1](benchmarks/product-read-benchmark.ps1):

- **p50:** cache OFF `3.264` to `4.099 ms`, cache ON `2.349` to `2.617 ms` (`-28.03%` to `-36.16%`)
- **p95:** cache OFF `5.719` to `6.180 ms`, cache ON `4.034` to `4.647 ms` (`-24.81%` to `-31.89%`)
- **p99:** cache OFF `8.095` to `9.661 ms`, cache ON `6.050` to `6.829 ms` (`-24.31%` to `-29.31%`)
- **Throughput:** cache OFF `230.92` to `264.19 req/s`, cache ON `353.99` to `374.19 req/s` (`+41.64%` to `+53.30%`)

Full environment details, commands, percentile tables, and raw output: [benchmarks/phase7-redis-cache-results.md](benchmarks/phase7-redis-cache-results.md).

## Dead-Letter Handling

Kafka consumers (`orders.created`, `inventory.results`) use `ErrorHandlingDeserializer` and a `DefaultErrorHandler` backed by `DeadLetterPublishingRecoverer`:

- **Transient failures** (such as optimistic locking conflicts or temporary database errors) are retried with bounded fixed backoff (`3` retries at `500 ms` intervals) before routing exhausted records to per-topic dead-letter topics (`orders.created.DLT`, `inventory.results.DLT`).
- **Non-retryable poison pills** (malformed JSON, untrusted payload types, or events missing required identifiers) bypass retries and route directly to the corresponding `.DLT` topic with raw payload bytes preserved and diagnostic headers (`kafka_dlt-original-topic`, `kafka_dlt-original-partition`, `kafka_dlt-original-offset`, and exception metadata), allowing subsequent valid messages on the partition to continue processing.
- **Expected business rejections** (insufficient stock, missing product) are handled normally without retries or DLT publishing via `InventoryReservationFailedEvent` -> `CANCELLED`.
- **Observation:** A read-only DLT listener logs incoming dead-letter metadata and payload previews; DLT messages remain on Kafka for inspection (no automated replay tool is included).

Inspect dead-letter records directly (read-only):

```bash
docker exec order-service-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders.created.DLT \
  --from-beginning \
  --property print.headers=true \
  --property print.key=true
```

## Load Testing

Local `k6` runs (`grafana/k6` Docker fallback, `k6 v2.4.0`, against unmodified default Tomcat/Hikari settings on one machine) using [benchmarks/k6-order-throughput.js](benchmarks/k6-order-throughput.js) and [benchmarks/k6-order-duplicates.js](benchmarks/k6-order-duplicates.js) against `POST /api/orders` (`prod-load-1`, seeded with `1,000,000` units):

| Scenario | Requests | Status split | Latency p50/p95/p99 | Result |
| :--- | :--- | :--- | :--- | :--- |
| Sustained throughput (`20` VUs, `60s`, unique `Idempotency-Key` per request) | `41,547` (`692.10 req/s`) | `41,547` x `201 Created`, `0` x `200 OK`, `0` errors | `26.10 ms` / `45.24 ms` / `66.44 ms` | Synchronous HTTP write path ran ahead of the single-threaded outbox poller and single-partition Kafka consumers; all `41,547` orders (`83,094` outbox events) drained to `CONFIRMED` with `0` consumer lag and `0` new DLT records in `653.25 s` total elapsed time (`prod-load-1` stock decreased by `41,547` to `958,453`). |
| Concurrent duplicate idempotency (`50` VUs, `100` shared keys, `100` requests/key) | `10,000` (`1,576.72 req/s`) | `100` x `201 Created`, `9,900` x `200 OK` replays, `0` errors | `24.98 ms` / `60.84 ms` / `147.98 ms` | PostgreSQL verified `100` rows in `orders` (`100` distinct keys, `0` keys with `COUNT(*) <> 1`), `100` `OrderCreated` + `100` `InventoryReserved` outbox rows, `100` `CONFIRMED` orders, `0` consumer lag, `0` new DLT records, and `prod-load-1` stock decreased by `100` (`1,000,000` -> `999,900`). |

**Limitations:** Single-machine co-located loopback run against single-node Postgres and 1-partition Kafka topics over a short synthetic workload (`quantity: 1`, ample stock); HTTP ingestion rate measures synchronous writes to `orders` + `outbox_events` rather than end-to-end confirmation throughput.

Full environment details, exact commands, raw `k6` summaries, PostgreSQL verification queries, and Kafka consumer-group lag output: [benchmarks/phase9-load-results.md](benchmarks/phase9-load-results.md).

The inventory consumer reads `orders.created` in batches (max poll size `100`, set in `application.yml`) and reserves stock in one database transaction per batch. Across `30s` single-machine `k6` runs, steady-state consumer throughput (`CURRENT-OFFSET` delta while `OrderCreated` rows are pending) was `100.79 records/s` before batching (`diag2`) and `127.22` to `141.05 records/s` after batching (`diag3`, `diag4`). HTTP `k6` throughput was `684.02 req/s` (`diag3`) and `828.46 req/s` (`diag4`), versus `1,036.67 req/s` (`diag2`); because the client and consumer share one machine, the consumer may have taken CPU from the HTTP path. Raw samples and summaries: [benchmarks/diag2-samples.txt](benchmarks/diag2-samples.txt), [benchmarks/diag3-samples.txt](benchmarks/diag3-samples.txt), and [benchmarks/diag4-samples.txt](benchmarks/diag4-samples.txt).

## Known Limitations

- The single-threaded outbox publisher (one row at a time) is now the throughput limit (`OrderCreated` publish rate about `113` to `141` rows/s across `diag2` to `diag4`; in the measured throughput run, draining `41,547` orders took `653.25 s`).
- Optimistic-lock fallback and poison-pill handling for shared batches are not yet implemented (Stage 2), and no test covers a failure inside a shared batch.
- Single-node deployment (one application instance, single-node PostgreSQL, Kafka, and Redis).
- One partition per Kafka topic.
- All benchmarks were run on one machine over loopback.

## Run Tests

macOS/Linux:

```bash
./mvnw test
```

Windows PowerShell:

```powershell
.\mvnw test
```

## Stop Everything

```bash
docker compose down
```
