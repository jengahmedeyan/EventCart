# 7. Roadmap

Each phase ends with something you can run, tests that ship with the code, updated docs, and 2 to 4
exercises (at least one breaks something on purpose). We stop after each phase for your approval.

| # | Phase | You can run at the end | Key tests |
|---|---|---|---|
| 1 | **Architecture** (this) | Nothing yet: these docs | |
| 2 | Monorepo, infrastructure, contracts, logging | `pnpm install`, `pnpm build`, `docker compose up` (Kafka, Postgres with per-service databases and users, Kafka UI), topic creation script, a contracts package with envelope + all message schemas, a logger with correlation IDs | Contract schema unit tests, fixture tests, a compose health check |
| 3 | Kafka fundamentals (`apps/kafka-lab`) | Small producer and consumer scripts: keys and partitions, consumer groups, rebalancing with 1/2/3/4 instances, manual commits, a crash before/after commit, increasing partitions, the partitioner check | Integration tests with Testcontainers Kafka |
| 4 | Order Service + transactional outbox | `POST/GET /orders` with seeded products, dev JWT script, outbox relay. **First a naive version that loses a message** (DB commit, then crash before produce), reproduced by a test, then fixed with the outbox | Unit (pricing, idempotency key), repository integration tests, the outbox crash test |
| 5 | Inventory Service: inbox, outbox, safe reservation | Reservations from Kafka commands, admin set stock. **Demo: crash after DB commit, before offset commit**: a duplicate without the inbox, then fixed with the inbox. **Exercise: overselling** with the naive read-then-write, fixed with the conditional update | Concurrency test (N parallel reservations for the last unit), duplicate test, consumer restart test |
| 6 | Payment Service + state machine | Payments with the simulation controls; provider ledger. **Demo: duplicate charge** without an idempotency key, then fixed | State machine unit tests (every cell of the table), crash-before-save charge and refund tests, cancel-before-request test |
| 7 | Complete saga | Compensation, refunds, durable deadlines with the worker, late and duplicate replies, FAILED + redrive script | Saga unit tests (every row of the transition table), e2e: success, out of stock, decline, timeouts, late success → refund, compensation → FAILED |
| 8 | Retries and dead letters | Blocking retries, retry topics, DLT, the replay script, pause on dependency outage | Poison message → DLT, transient → retry → success, replay test, ordering-change demonstration |
| 9 | Product Service + projection | Product CRUD, versioned snapshots, the compacted topic, projection with stale-version rejection, Inventory auto-creates stock records; the seed data is retired | Stale/out-of-order event tests, rebuilding the projection from offset 0 |
| 10 | Notification Service | Simulated emails from `orders.events`, de-duplicated | Duplicate event test |
| 11 | API Gateway + authentication | Routing, JWT and roles, rate limiting, correlation IDs, combined Swagger UI | Auth/role tests, rate-limit test, end-to-end through the gateway |
| 12 | Observability | Traces across HTTP → outbox → Kafka → consumer in Jaeger; Prometheus metrics; a Grafana dashboard (consumer lag, processed/failed messages, HTTP latency, DB health, order completion time, FAILED orders) | Metric presence tests, trace propagation test |
| 13 | Failure drills, 3 brokers, docs review | The 3-broker profile: broker kill, `min.insync.replicas` refusing writes, leader failover; scripted drills for every failure in [08-risks.md](08-risks.md); a final docs review | Drill scripts with expected outcomes |

Test commands (they will exist from Phase 2 on and grow every phase):

| Category | Command |
|---|---|
| Unit | `pnpm test:unit` |
| Integration (Testcontainers; Docker required) | `pnpm test:integration` |
| End-to-end (full compose stack) | `pnpm test:e2e` |
| One service | `pnpm --filter @eventcart/order-service test` |
