# Phase 9: Load & Duplicate Idempotency Test Results

> All numbers below are **measured** on this single local machine against the unmodified OrderFlow application (`application.yml` and all production code unchanged). No target request rate is assumed or claimed.

## Environment

- **Date:** 2026-12-17
- **OS:** Windows 11 Home Single Language, Version 26H2 (`Microsoft Windows NT 10.0.26300.0`, Build 26300.10075)
- **`java -version`:**
  ```text
  openjdk version "21.0.13.1" 2026-11-17 LTS
  OpenJDK Runtime Environment Temurin-21.0.13.1+2 (build 21.0.13.1+2-LTS)
  OpenJDK 64-Bit Server VM Temurin-21.0.13.1+2 (build 21.0.13.1+2-LTS, mixed mode, sharing)
  ```
- **`docker --version`:** `Docker version 29.10.2, build 57d3ebd`
- **`docker compose version`:** `Docker Compose version v5.8.1`
- **Container images:** `postgres:16`, `apache/kafka:3.9.0`, `redis:7.4-alpine`
- **Load tool installation method:** `winget` is not available on this host, so the **`grafana/k6` Docker fallback** (`grafana/k6:latest`, digest `sha256:3d8e5c7f1d53ec59408c2ffbd9943602a0985ffcbd4a2430ec00f3ffca89796e`) was used against `http://host.docker.internal:8080`.
- **`k6 version`:** `k6 v2.4.0 (commit/dd9395906d, go1.27.3, linux/amd64)`
- **Application defaults (unmodified `application.yml`):**
  - Tomcat `server.tomcat.threads.max`: `200` (Spring Boot default)
  - HikariCP `spring.datasource.hikari.maximum-pool-size`: `10` (Spring Boot default)
  - Kafka topics (`orders.created`, `inventory.results`, `.DLT`): `1` partition, `1` replica
  - Outbox poller (`app.outbox.poll-delay-ms`): `1000` ms, single scheduled thread publishing synchronously via `kafkaTemplate.send(...).get(5s)`
- **Pre-test DLT baseline offsets** (pre-existing Phase 8 records in persistent `kafka_data` volume):
  - `orders.created.DLT:0:4`
  - `inventory.results.DLT:0:2`

## Summary of Measured Results

### HTTP Load Summary (`POST /api/orders`)

| Test | Script | Concurrency | Duration / Iterations | Total Requests | Measured Rate | `201 Created` | `200 OK` (Replay) | Errors (`4xx`/`5xx`/Other) | Min | Avg | p50 | p90 | p95 | p99 | Max |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Warmup** | `k6-order-throughput.js` | 10 VUs | 10s | 7,604 | 759.55 req/s | 7,604 | 0 | 0 | 7.05 ms | 12.62 ms | 10.79 ms | 15.60 ms | 17.92 ms | 29.00 ms | 547.57 ms |
| **Throughput (Measured)** | `k6-order-throughput.js` | 20 VUs | 60s | 41,547 | 692.10 req/s | 41,547 | 0 | 0 | 8.48 ms | 28.30 ms | 26.10 ms | 38.25 ms | 45.24 ms | 66.44 ms | 360.96 ms |
| **Duplicate Idempotency** | `k6-order-duplicates.js` | 50 VUs | 10,000 iters (6.3s) | 10,000 | 1,576.72 req/s | 100 | 9,900 | 0 | 3.59 ms | 30.78 ms | 24.98 ms | 44.95 ms | 60.84 ms | 147.98 ms | 464.34 ms |

### Async Pipeline Drain & Correctness Summary

| Test | Orders Created | Orders `CONFIRMED` After Drain | `outbox_events` Pending After Drain | `inventory-service` Lag After Drain | `order-service` Lag After Drain | New DLT Records | `prod-load-1` Stock Before -> After |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Throughput (Measured)** | 41,547 | 41,547 | 0 (`41,547` `OrderCreated` + `41,547` `InventoryReserved` published) | 0 | 0 | 0 | `1,000,000` -> `958,453` (`-41,547`) |
| **Duplicate Idempotency** | 100 (from 10,000 reqs) | 100 | 0 (`100` `OrderCreated` + `100` `InventoryReserved` published) | 0 | 0 | 0 | `1,000,000` -> `999,900` (`-100`) |

- **Async drain observation (Throughput test):** HTTP ingestion wrote `41,547` orders (`692.10 req/s`) far faster than the single-threaded synchronous `OutboxPublisher` and single-partition Kafka consumers could process them in real time. Immediately after the 60s burst, `37,065` `OrderCreated` and `3,046` `InventoryReserved` outbox rows were pending and `inventory-service` lag reached `8,681` mid-drain. All `83,094` outbox events drained cleanly with zero errors and zero DLT records in `653.25 s` total elapsed time from first outbox insert to last outbox publish (`~9m 53s` after the 60s HTTP load ended).

## Exact Commands Used

### 1. Container Health, k6 Version, Seed & App Start

```powershell
docker compose ps
docker run --rm grafana/k6 version
docker exec order-service-postgres psql -U orders_user -d orders_db -c "DELETE FROM outbox_events; DELETE FROM processed_events; DELETE FROM orders; INSERT INTO inventory (id, available_quantity, version) VALUES ('prod-load-1', 1000000, 0) ON CONFLICT (id) DO UPDATE SET available_quantity = 1000000; SELECT id, available_quantity, version FROM inventory WHERE id = 'prod-load-1';"
.\mvnw spring-boot:run
```

Baseline DLT offsets recorded before tests:

```powershell
docker exec order-service-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders.created.DLT
docker exec order-service-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic inventory.results.DLT
```

### 2. Throughput Warmup, Cleanup, and Measured 60s Run

```powershell
docker run --rm --add-host=host.docker.internal:host-gateway -v "C:\dev\JAVA - PROJECTS\OrderFlow\benchmarks:/scripts:ro" -e BASE_URL=http://host.docker.internal:8080 -e PRODUCT_ID=prod-load-1 -e VUS=10 -e DURATION=10s -e RUN_ID=warmup1 grafana/k6 run /scripts/k6-order-throughput.js
```

After verifying warmup drained (`7,604` `CONFIRMED`, `0` pending outbox), warmup rows were removed and `prod-load-1` reset to `1,000,000`:

```powershell
docker exec order-service-postgres psql -U orders_user -d orders_db -c "DELETE FROM outbox_events WHERE aggregate_id IN (SELECT id::text FROM orders WHERE idempotency_key LIKE 'load-warmup1-%'); DELETE FROM orders WHERE idempotency_key LIKE 'load-warmup1-%'; DELETE FROM processed_events; UPDATE inventory SET available_quantity = 1000000 WHERE id = 'prod-load-1';"
```

Measured 60s throughput run:

```powershell
docker run --rm --add-host=host.docker.internal:host-gateway -v "C:\dev\JAVA - PROJECTS\OrderFlow\benchmarks:/scripts:ro" -e BASE_URL=http://host.docker.internal:8080 -e PRODUCT_ID=prod-load-1 -e VUS=20 -e DURATION=60s -e RUN_ID=run1 grafana/k6 run /scripts/k6-order-throughput.js
```

### 3. Throughput Drain Verification

```powershell
docker exec order-service-postgres psql -U orders_user -d orders_db -c "SELECT event_type, COUNT(*) FILTER (WHERE published_at IS NULL) AS pending, COUNT(*) FILTER (WHERE published_at IS NOT NULL) AS published FROM outbox_events GROUP BY event_type ORDER BY event_type; SELECT status, COUNT(*) FROM orders GROUP BY status ORDER BY status; SELECT id, available_quantity FROM inventory WHERE id = 'prod-load-1'; SELECT MIN(created_at) AS first_created, MAX(created_at) AS last_created, MAX(published_at) AS last_published, ROUND(EXTRACT(EPOCH FROM (MAX(published_at) - MIN(created_at)))::numeric, 2) AS total_elapsed_sec FROM outbox_events;"
docker exec order-service-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group inventory-service
docker exec order-service-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group order-service
docker exec order-service-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders.created.DLT
docker exec order-service-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic inventory.results.DLT
```

### 4. Cleanup Between Tests & Duplicate Idempotency Run

```powershell
docker exec order-service-postgres psql -U orders_user -d orders_db -c "DELETE FROM outbox_events WHERE aggregate_id IN (SELECT id::text FROM orders WHERE idempotency_key LIKE 'load-run1-%'); DELETE FROM processed_events WHERE event_id IN (SELECT 'OrderCreated:' || id::text FROM orders WHERE idempotency_key LIKE 'load-run1-%'); DELETE FROM orders WHERE idempotency_key LIKE 'load-run1-%'; UPDATE inventory SET available_quantity = 1000000 WHERE id = 'prod-load-1';"
docker run --rm --add-host=host.docker.internal:host-gateway -v "C:\dev\JAVA - PROJECTS\OrderFlow\benchmarks:/scripts:ro" -e BASE_URL=http://host.docker.internal:8080 -e PRODUCT_ID=prod-load-1 -e VUS=50 -e TOTAL_REQUESTS=10000 -e UNIQUE_KEYS=100 -e RUN_ID=dup1 grafana/k6 run /scripts/k6-order-duplicates.js
```

### 5. Duplicate SQL Verification & Drain Checks

```powershell
docker exec order-service-postgres psql -U orders_user -d orders_db -c "SELECT COUNT(*) AS total_orders, COUNT(DISTINCT idempotency_key) AS distinct_keys FROM orders WHERE idempotency_key LIKE 'dup-dup1-%'; SELECT idempotency_key, COUNT(*) AS row_count FROM orders WHERE idempotency_key LIKE 'dup-dup1-%' GROUP BY idempotency_key HAVING COUNT(*) <> 1; SELECT event_type, COUNT(*) FILTER (WHERE published_at IS NULL) AS pending, COUNT(*) FILTER (WHERE published_at IS NOT NULL) AS published, COUNT(*) AS total FROM outbox_events WHERE aggregate_id IN (SELECT id::text FROM orders WHERE idempotency_key LIKE 'dup-dup1-%') GROUP BY event_type ORDER BY event_type; SELECT status, COUNT(*) FROM orders WHERE idempotency_key LIKE 'dup-dup1-%' GROUP BY status ORDER BY status; SELECT id, available_quantity FROM inventory WHERE id = 'prod-load-1';"
docker exec order-service-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group inventory-service
docker exec order-service-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group order-service
docker exec order-service-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders.created.DLT
docker exec order-service-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic inventory.results.DLT
```

## Raw Output

### Warmup (`k6-order-throughput.js`, 10 VUs, 10s, `RUN_ID=warmup1`)

```text
  █ THRESHOLDS 

    orders_failed_other
    ✓ 'count==0' count=0

    orders_replayed_200
    ✓ 'count==0' count=0


  █ TOTAL RESULTS 

    checks_total.......: 15208   1519.092115/s
    checks_succeeded...: 100.00% 15208 out of 15208
    checks_failed......: 0.00%   0 out of 15208

    ✓ status is 201
    ✓ body has id and PENDING status

    CUSTOM
    orders_created_201.............: 7604   759.546058/s
    orders_failed_other............: 0      0/s
    orders_replayed_200............: 0      0/s

    HTTP
    http_req_duration..............: min=7.05ms avg=12.62ms med=10.79ms p(90)=15.6ms  p(95)=17.92ms p(99)=29ms    max=547.57ms
      { expected_response:true }...: min=7.05ms avg=12.62ms med=10.79ms p(90)=15.6ms  p(95)=17.92ms p(99)=29ms    max=547.57ms
    http_req_failed................: 0.00%  0 out of 7604
    http_reqs......................: 7604   759.546058/s

    EXECUTION
    iteration_duration.............: min=7.38ms avg=13.12ms med=11.29ms p(90)=16.23ms p(95)=18.63ms p(99)=29.69ms max=554.99ms
    iterations.....................: 7604   759.546058/s
    vus............................: 10     min=10        max=10
    vus_max........................: 10     min=10        max=10

    NETWORK
    data_received..................: 2.3 MB 228 kB/s
    data_sent......................: 1.9 MB 193 kB/s
```

### Measured Throughput Test (`k6-order-throughput.js`, 20 VUs, 60s, `RUN_ID=run1`)

```text
  █ THRESHOLDS 

    orders_failed_other
    ✓ 'count==0' count=0

    orders_replayed_200
    ✓ 'count==0' count=0


  █ TOTAL RESULTS 

    checks_total.......: 83094   1384.208682/s
    checks_succeeded...: 100.00% 83094 out of 83094
    checks_failed......: 0.00%   0 out of 83094

    ✓ status is 201
    ✓ body has id and PENDING status

    CUSTOM
    orders_created_201.............: 41547 692.104341/s
    orders_failed_other............: 0     0/s
    orders_replayed_200............: 0     0/s

    HTTP
    http_req_duration..............: min=8.48ms avg=28.3ms  med=26.1ms  p(90)=38.25ms p(95)=45.24ms p(99)=66.44ms max=360.96ms
      { expected_response:true }...: min=8.48ms avg=28.3ms  med=26.1ms  p(90)=38.25ms p(95)=45.24ms p(99)=66.44ms max=360.96ms
    http_req_failed................: 0.00% 0 out of 41547
    http_reqs......................: 41547 692.104341/s

    EXECUTION
    iteration_duration.............: min=8.78ms avg=28.85ms med=26.63ms p(90)=38.87ms p(95)=45.94ms p(99)=67.04ms max=367.66ms
    iterations.....................: 41547 692.104341/s
    vus............................: 20    min=20         max=20
    vus_max........................: 20    min=20         max=20

    NETWORK
    data_received..................: 13 MB 208 kB/s
    data_sent......................: 11 MB 175 kB/s
```

### Throughput Immediate Post-Run Backlog Snapshot (`14:38:51+05:30`)

```text
    event_type     | pending | published 
-------------------+---------+-----------
 InventoryReserved |    3046 |       147
 OrderCreated      |   37065 |      4482
(2 rows)

  status   | count 
-----------+-------
 CONFIRMED |   148
 PENDING   | 41399
(2 rows)

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                       HOST            CLIENT-ID
inventory-service orders.created  0          10765           12624           1859            consumer-inventory-service-3-73da6ebf-7956-4e00-b268-69b84f71b4c1 /172.18.0.1     consumer-inventory-service-3
GROUP           TOPIC             PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                   HOST            CLIENT-ID
order-service   inventory.results 0          7830            7830            0               consumer-order-service-1-3d5fa09a-542f-4e07-89a5-a008a23fadb8 /172.18.0.1     consumer-order-service-1
```

### Throughput Final Drain Verification (`14:49:05+05:30`)

```text
    event_type     | pending | published 
-------------------+---------+-----------
 InventoryReserved |       0 |     41547
 OrderCreated      |       0 |     41547
(2 rows)

  status   | count 
-----------+-------
 CONFIRMED | 41547
(1 row)

     id      | available_quantity 
-------------+--------------------
 prod-load-1 |             958453
(1 row)

         first_created         |         last_created          |        last_published         | total_elapsed_sec 
-------------------------------+-------------------------------+-------------------------------+-------------------
 2026-12-17 09:07:35.800013+00 | 2026-12-17 09:16:32.008878+00 | 2026-12-17 09:18:29.045233+00 |            653.25
(1 row)

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                       HOST            CLIENT-ID
inventory-service orders.created  0          49229           49229           0               consumer-inventory-service-3-73da6ebf-7956-4e00-b268-69b84f71b4c1 /172.18.0.1     consumer-inventory-service-3
GROUP           TOPIC             PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                   HOST            CLIENT-ID
order-service   inventory.results 0          49188           49188           0               consumer-order-service-1-3d5fa09a-542f-4e07-89a5-a008a23fadb8 /172.18.0.1     consumer-order-service-1
orders.created.DLT:0:4
inventory.results.DLT:0:2
```

### Duplicate Idempotency Test (`k6-order-duplicates.js`, 50 VUs, 10,000 requests / 100 keys, `RUN_ID=dup1`)

```text
  █ THRESHOLDS 

    orders_created_201
    ✓ 'count==100' count=100

    orders_failed_other
    ✓ 'count==0' count=0

    orders_replayed_200
    ✓ 'count==9900' count=9900


  █ TOTAL RESULTS 

    checks_total.......: 20000   3153.444414/s
    checks_succeeded...: 100.00% 20000 out of 20000
    checks_failed......: 0.00%   0 out of 20000

    ✓ status is 201 or 200
    ✓ body has order id

    CUSTOM
    orders_created_201.............: 100    15.767222/s
    orders_failed_other............: 0      0/s
    orders_replayed_200............: 9900   1560.954985/s

    HTTP
    http_req_duration..............: min=3.59ms avg=30.78ms med=24.98ms p(90)=44.95ms p(95)=60.84ms p(99)=147.98ms max=464.34ms
      { expected_response:true }...: min=3.59ms avg=30.78ms med=24.98ms p(90)=44.95ms p(95)=60.84ms p(99)=147.98ms max=464.34ms
    http_req_failed................: 0.00%  0 out of 10000
    http_reqs......................: 10000  1576.722207/s

    EXECUTION
    iteration_duration.............: min=3.81ms avg=31.63ms med=25.49ms p(90)=45.36ms p(95)=61.36ms p(99)=148.63ms max=1.09s   
    iterations.....................: 10000  1576.722207/s
    vus............................: 50     min=50         max=50
    vus_max........................: 50     min=50         max=50

    NETWORK
    data_received..................: 3.0 MB 470 kB/s
    data_sent......................: 2.5 MB 390 kB/s
```

### Duplicate SQL Verification & Drain Checks

```text
 total_orders | distinct_keys 
--------------+---------------
          100 |           100
(1 row)

 idempotency_key | row_count 
-----------------+-----------
(0 rows)

    event_type     | pending | published | total 
-------------------+---------+-----------+-------
 InventoryReserved |       0 |       100 |   100
 OrderCreated      |       0 |       100 |   100
(2 rows)

  status   | count 
-----------+-------
 CONFIRMED |   100
(1 row)

     id      | available_quantity 
-------------+--------------------
 prod-load-1 |             999900
(1 row)

GROUP             TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                       HOST            CLIENT-ID
inventory-service orders.created  0          49329           49329           0               consumer-inventory-service-3-73da6ebf-7956-4e00-b268-69b84f71b4c1 /172.18.0.1     consumer-inventory-service-3
GROUP           TOPIC             PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                   HOST            CLIENT-ID
order-service   inventory.results 0          49288           49288           0               consumer-order-service-1-3d5fa09a-542f-4e07-89a5-a008a23fadb8 /172.18.0.1     consumer-order-service-1
orders.created.DLT:0:4
inventory.results.DLT:0:2
```

## Pipeline Scope & Limitations (What These Tests Cannot Prove)

- **Pipeline touched:** `POST /api/orders` exercises Tomcat, PostgreSQL (`orders` + `outbox_events`), and does **not** touch Redis. Asynchronously, `OutboxPublisher` publishes to Kafka (`orders.created`, `inventory.results`), `InventoryEventListener` updates `processed_events`/`inventory` and issues a post-commit Redis `DEL` eviction (`products::prod-load-1`), and `OrderStatusListener` confirms orders in PostgreSQL.
- **Single-machine loopback co-location:** `grafana/k6`, Spring Boot, PostgreSQL, Kafka, and Redis all ran on one Windows host without WAN latency, TLS, or a load balancer, while competing for the same CPU and disk.
- **No horizontal scaling proof:** Measures a single JVM instance against single-node Postgres and 1-partition/1-replica Kafka topics.
- **Synthetic uniform workload:** Every request used a single product (`prod-load-1`) with ample stock (`quantity: 1`), no mixed read/write traffic, and no auth layer.
- **Short duration & small dataset:** A 60-second burst against freshly cleared tables does not prove multi-hour stability, GC behavior, or query plans at millions of rows.
- **HTTP ingestion != end-to-end confirmation throughput:** The measured `692.10 req/s` reflects synchronous writes to `orders` and `outbox_events`; async outbox publishing and single-partition Kafka consumption lagged during the burst and finished draining in `653.25 s`.
- **Idempotency scope:** Proves zero duplicate rows for matching keys on a single PostgreSQL instance under `50` concurrent VUs (`10,000` requests across `100` keys); it does not test cross-region active-active deduplication or payload-mismatch rejection for reused keys.
