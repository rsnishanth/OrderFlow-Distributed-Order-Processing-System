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

Local sequential benchmark (`100` warmup + `1,000` measured `GET /api/products/prod-bench-1` requests, concurrency `1`, single run per condition on the same machine) using `benchmarks/product-read-benchmark.ps1`:

- **p50:** `3.264 ms` → `2.349 ms` (`-28.03%`)
- **p95:** `5.923 ms` → `4.034 ms` (`-31.89%`)
- **p99:** `9.661 ms` → `6.829 ms` (`-29.31%`)
- **Throughput:** `264.19` → `374.19 req/s`

Full environment details, commands, percentile tables, and raw output: [benchmarks/phase7-redis-cache-results.md](benchmarks/phase7-redis-cache-results.md).
