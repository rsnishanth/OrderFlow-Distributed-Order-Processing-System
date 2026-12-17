# OrderFlow — Order Service

## Quick Start & API Examples

### 1. Start PostgreSQL, Kafka, and Redis

```bash
docker compose up -d
```

### 2. Run the Application

```bash
./mvnw spring-boot:run
```

The service starts on `http://localhost:8080`.

### 3. Create an Order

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

### 4. Fetch an Order by ID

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

### 5. Send an Invalid Request (`quantity: 0`)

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

### 6. Fetch Product Inventory (Redis Cache-Aside)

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

First read queries PostgreSQL and populates Redis (`products::prod-bench-1`, JSON-serialized, 5-minute TTL). Subsequent reads hit Redis directly, inventory reservations evict the key after commit, and Redis outages fall back transparently to PostgreSQL.

## Redis Cache Benchmark (Phase 7)

Local sequential benchmark (`100` warmup + `1,000` measured `GET /api/products/prod-bench-1` requests, concurrency `1`, three alternating before/after pairs, on one machine with the client and server co-located; numbers vary between runs) using `benchmarks/product-read-benchmark.ps1`:

- **p50:** cache OFF `3.264` to `4.099 ms`, cache ON `2.349` to `2.617 ms` (`-28.03%` to `-36.16%`)
- **p95:** cache OFF `5.719` to `6.180 ms`, cache ON `4.034` to `4.647 ms` (`-24.81%` to `-31.89%`)
- **p99:** cache OFF `8.095` to `9.661 ms`, cache ON `6.050` to `6.829 ms` (`-24.31%` to `-29.31%`)
- **Throughput:** cache OFF `230.92` to `264.19 req/s`, cache ON `353.99` to `374.19 req/s` (`+41.64%` to `+53.30%`)

Full environment details, commands, percentile tables, and raw output: [benchmarks/phase7-redis-cache-results.md](benchmarks/phase7-redis-cache-results.md).

## Dead-Letter Topics & Poison-Pill Handling (Phase 8)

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
