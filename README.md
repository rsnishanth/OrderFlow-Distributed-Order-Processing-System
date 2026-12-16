# OrderFlow — Order Service

## Quick Start & API Examples

### 1. Start PostgreSQL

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
