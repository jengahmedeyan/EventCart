# 1. Architecture

## 1.1 High-level view

```mermaid
flowchart LR
    client([Client / curl / tests])
    gw[API Gateway<br/>JWT, roles, rate limit,<br/>correlation id, docs]

    subgraph services[Services]
        ps[Product Service]
        os[Order Service<br/>saga orchestrator]
        is[Inventory Service]
        pay[Payment Service]
        ns[Notification Service]
    end

    subgraph kafka[Kafka - KRaft]
        pe[[products.events]]
        oe[[orders.events]]
        ic[[inventory.commands]]
        ie[[inventory.events]]
        pc[[payments.commands]]
        pev[[payments.events]]
    end

    subgraph pg[PostgreSQL server - one database per service]
        pdb[(product_db)]
        odb[(order_db)]
        idb[(inventory_db)]
        paydb[(payment_db)]
        provdb[(provider_db<br/>simulated payment provider)]
        ndb[(notification_db)]
    end

    client --> gw
    gw --> ps & os & is & pay

    ps --> pdb
    os --> odb
    is --> idb
    pay --> paydb
    pay -. "provider API (simulated)" .-> provdb
    ns --> ndb

    ps -- outbox --> pe
    pe --> os
    pe --> is

    os -- outbox --> oe
    os -- outbox --> ic
    os -- outbox --> pc
    ic --> is
    is -- outbox --> ie
    ie --> os
    pc --> pay
    pay -- outbox --> pev
    pev --> os
    oe --> ns
```

Commands (`*.commands`) are sent by the Order Service, which runs the saga. Events (`*.events`)
are facts that a service publishes about its own data. Every arrow into Kafka goes through a
transactional outbox. Every consumer that changes its database goes through an inbox.

The services do not call each other over HTTP. The gateway is the only HTTP client of the services.

## 1.2 Service responsibilities and data ownership

| Service | Owns | Consumes | Produces | Database and main tables |
|---|---|---|---|---|
| **Order Service** | Orders, the order lifecycle, the saga, a local copy (projection) of products | `products.events`, `inventory.events`, `payments.events` | `orders.events`, `inventory.commands`, `payments.commands` | `order_db`: `orders`, `order_lines`, `product_projection`, `outbox`, `inbox` |
| **Inventory Service** | Stock levels and reservations | `inventory.commands`, `products.events` | `inventory.events` | `inventory_db`: `stock_items`, `reservations`, `reservation_lines`, `outbox`, `inbox` |
| **Payment Service** | Payments, refunds and the payment state machine | `payments.commands` | `payments.events` | `payment_db`: `payments`, `outbox`, `inbox` |
| *Simulated provider* (a module inside Payment Service) | The provider's own ledger of charges and refunds | Called by Payment Service | Nothing | `provider_db`: `provider_operations` (unique idempotency key) |
| **Product Service** | The product catalogue | Nothing | `products.events` | `product_db`: `products`, `outbox` |
| **Notification Service** | Records of sent (simulated) emails | `orders.events` | Nothing | `notification_db`: `notifications`, `inbox` |
| **API Gateway** | Nothing (stateless) | Nothing | Nothing | None |

Notes:

- Locally, one PostgreSQL server hosts all databases. Each service has its own database **and its
  own database user**, and that user can connect only to its own database. A service that tried
  to read another service's tables would get a permission error, not just a code-review comment.
- The simulated provider has its **own database** on purpose. A real payment provider does not
  share a database transaction with us. If the provider ledger and `payment_db` could commit
  together, the crash demo in Phase 6 would teach nothing.
- The Notification Service has no outbox because it publishes nothing. The Product Service has no
  inbox because it consumes nothing.

### Who may change which state

| State | Changed only by |
|---|---|
| Order status and saga sub-states | Order Service (consumer handlers, HTTP handler, deadline worker) |
| Stock and reservations | Inventory Service (command handler, admin endpoint, product-event handler) |
| Payment status | Payment Service (command handler, payment worker) |
| Products | Product Service |
| Product projection in the Order Service | Order Service, only from `products.events` (and the seed script until Phase 9) |

## 1.3 Transaction boundaries

Every row below is **one PostgreSQL transaction**. Nothing inside a transaction talks to Kafka or
to the payment provider.

| Where | In one transaction | After commit |
|---|---|---|
| `POST /orders` | idempotency check, read product projection, insert order (PENDING, deadline), insert order lines, outbox `OrderCreated` + `ReserveInventory` | HTTP 202 |
| Order Service, any reply (e.g. `InventoryReserved`) | insert inbox row, lock order row, apply transition, insert outbox messages | commit Kafka offset |
| Order Service, deadline worker | claim overdue orders (`FOR UPDATE SKIP LOCKED`), apply timeout transition, insert outbox messages, set next deadline | none |
| Inventory, `ReserveInventory` | insert inbox row, conditional stock updates for every line, insert reservation, outbox `InventoryReserved` or `InventoryRejected` | commit Kafka offset |
| Payment, `RequestPayment` | insert inbox row, insert payment (NEW) | commit Kafka offset |
| Payment worker, step 1 | claim payment, NEW to PROCESSING | call provider (outside any transaction) |
| Payment worker, step 2 | record outcome (COMPLETED / FAILED / CANCELLED), outbox reply | none |
| Product Service, create or update | write product, increment `aggregate_version`, outbox `ProductCreated` / `ProductUpdated` | HTTP response |
| Notification | insert inbox row, insert notification (unique per order and type) | commit Kafka offset |
| Outbox relay (every producing service) | read a batch of unpublished rows | produce to Kafka (acks=all), wait for acks, then mark the rows published in a new transaction |

Crash at each point (detail and demos come in Phases 4 to 6):

| Crash | Result | Why that is safe |
|---|---|---|
| Before the business transaction commits | Nothing happened; the offset is not committed; Kafka redelivers | The whole transaction rolled back |
| After commit, before the offset commit | Kafka redelivers the message | The inbox row exists, so the redelivered message is recognised and skipped |
| Relay: after producing, before marking rows published | The relay publishes the same rows again | Same `messageId`; consumers' inboxes drop the duplicate |
| Payment worker: after the provider charged, before saving COMPLETED | The payment stays PROCESSING; the worker retries | The provider sees the same idempotency key and returns the existing charge instead of charging again |

## 1.4 Concurrency control (and why)

| Place | Choice | Why |
|---|---|---|
| Stock reservation | **Pessimistic, through an atomic conditional update**: `UPDATE stock_items SET available = available - $q, reserved = reserved + $q WHERE product_id = $p AND available >= $q`. 0 rows updated means not enough stock. All lines are updated in one transaction, in `product_id` order to avoid deadlocks. A `CHECK (available >= 0)` constraint is the last safety net. | The last unit of a popular product is a hot row. With optimistic locking, most concurrent attempts fail and must retry. With the conditional update, PostgreSQL takes the row lock, the second transaction waits and then re-checks `available` itself. No retry loop, and no overselling. |
| Order row in saga handlers | **Pessimistic**: `SELECT ... FOR UPDATE` on the order row inside the handler's transaction | Replies for one order arrive on **different topics** (`inventory.events`, `payments.events`) and may be handled at the same moment as the deadline worker. Contention per order is tiny, and the lock makes "read state, decide, write" atomic and easy to reason about. |
| Deadline worker and outbox relay claims | `FOR UPDATE SKIP LOCKED` | Several instances can run; each takes different rows and none waits. |
| Product update | **Optimistic**: the client sends `If-Match: <aggregateVersion>`, and the update has `WHERE version = $expected` | Two admins editing the same product should not overwrite each other without noticing. The version already exists because the product events need it. |

## 1.5 Order creation without HTTP calls, and the product price policy

`POST /api/v1/orders` uses only the Order Service's own `product_projection` table, which is built
from `products.events` (until Phase 9 it is seeded).

| Situation | Policy |
|---|---|
| Product not in the projection (never existed, or its event has not arrived yet) | Reject with `422 PRODUCT_UNAVAILABLE`. The client may retry later. We do not create an order whose price we do not know. |
| Product inactive | `422 PRODUCT_UNAVAILABLE` |
| Projection price is stale (the Product Service changed the price but the event has not been applied yet) | The order uses the price the Order Service knows. That price is copied into `order_lines.unit_price_minor` and **never changes afterwards**. To protect the customer from paying a price they never saw, the request may include `expectedUnitPriceMinor` per line; if it differs from the projection, the API returns `409 PRICE_CHANGED` with the current price. |
| Stale projection update (event with `aggregateVersion` ≤ stored version) | Ignored and logged (`reason: STALE_VERSION`). This happens with redelivery and replay. |
| Gap in versions (stored 3, received 5) | Applied. Product events carry **full snapshots**, so version 5 contains everything; version 4 is no longer needed. |
| Price changes after the order was accepted | No effect on the order. Payment uses the order's own total. |

Inventory uses the same idea. If a `ReserveInventory` names a product without a stock record, the
reply is `InventoryRejected` with `reason: UNKNOWN_PRODUCT`.

## 1.6 Reliability building blocks (summary)

- **Outbox**: an `outbox` table in each producing service. A relay loop reads unpublished rows in
  insertion order (`bigserial` sequence), produces them with an idempotent producer (`acks=all`,
  `enable.idempotence=true`) and marks them published. **Exactly one relay per service is active**,
  chosen with a PostgreSQL advisory lock. A second instance waits as a standby. This keeps
  per-key order without complicated claiming. Trace context is captured into the outbox row's
  headers at insert time.
- **Inbox**: `inbox(consumer_group, message_id)` primary key. The first statement of every handler
  transaction is `INSERT ... ON CONFLICT DO NOTHING`. 0 rows inserted means a duplicate: log it,
  commit the offset, done.
- **Business-level uniqueness**: one reservation per order (`reservations.order_id UNIQUE`), one
  payment per order (`payments.order_id UNIQUE`), one refund per payment (provider key
  `refund:<paymentId>`), one notification per order and type, one order per customer and
  idempotency key. These catch commands that are **re-sent with a new messageId** (for example
  compensation retries), which the inbox alone cannot detect.
- **Manual offsets**: auto-commit is off. The offset is committed only after the handler's
  transaction commits.
- **Retries**: transient errors get bounded blocking retries (exponential backoff with full jitter),
  then go to retry topics, then to a dead-letter topic. Permanent errors (invalid schema, unknown
  message version) go straight to the dead-letter topic. See [03-kafka-topics.md](03-kafka-topics.md).
- **Durable deadlines**: `orders.deadline_at` plus a polling worker. No in-memory timers.
- **Graceful shutdown**: on SIGTERM, stop accepting HTTP, stop consuming, let the in-flight message
  finish and commit its offset, flush the producer, disconnect, close the database pool, exit.
  A hard timeout guarantees the process exits.

## 1.7 API (through the gateway, under `/api/v1`)

| Method and path | Role | Service | Notes |
|---|---|---|---|
| `POST /products` | admin | Product | 201 |
| `PUT /products/:id` | admin | Product | `If-Match` version, full replacement |
| `GET /products/:id` | any | Product | |
| `GET /products?limit=&cursor=` | any | Product | Cursor pagination (stable under inserts) |
| `POST /orders` | customer | Order | **202**, `Idempotency-Key` header required, customer ID from the token |
| `GET /orders/:id` | owner or admin | Order | Other customers get 404, not 403, so order IDs do not leak |
| `GET /orders/:id/status` | owner or admin | Order | Status plus saga sub-states |
| `PUT /inventory/:productId` | admin | Inventory | Set available stock; refuses a value below what is currently reserved |
| `GET /inventory/:productId` | admin | Inventory | Helpful when doing exercises |
| `PUT /admin/payment-simulation` | admin | Payment | **Added by us**: controls success, decline, delay and crash points, with per-order overrides. Needed for the testing requirement. |

Every service also exposes `GET /health` (the process is alive) and `GET /ready` (the database
and Kafka can be reached, and the consumers are running).

Money is stored as `amount_minor BIGINT` plus `currency CHAR(3)`. One currency per order; mixing
currencies is rejected.

Errors use **RFC 9457 Problem Details** (`application/problem+json`) with a stable `code` and the
`correlationId` in every error response.

Idempotency-Key: `UNIQUE (customer_id, idempotency_key)` on `orders`, plus a stored hash of the
request body. The same key with the same body returns the original 202 response. The same key with
a different body returns `422 IDEMPOTENCY_KEY_REUSED`.

## 1.8 Authentication

There is no user service. `scripts/dev-token.ts` signs development JWTs (`sub` = customer ID,
`roles` = `customer` or `admin`) with a local key pair (EdDSA). The private key is generated on
first run, stored in a git-ignored file, and never committed.

- The gateway verifies the token, checks the role per route, applies rate limits and adds the
  correlation ID.
- **Recommendation:** each service also verifies the token with the public key (a small plugin in
  `packages/`). Then a service never trusts a forwarded `X-Customer-Id` header, and each service
  can run and be tested on its own, without the gateway. This is cheap with an asymmetric key.
- The token script and the service-side plugin arrive in Phase 4, because the Order Service needs
  a customer ID from a token. The gateway arrives in Phase 11.

## 1.9 Directory structure

```text
eventcart/
├─ apps/
│  ├─ api-gateway/
│  ├─ order-service/
│  ├─ inventory-service/
│  ├─ payment-service/
│  ├─ product-service/
│  ├─ notification-service/
│  └─ kafka-lab/                 # Phase 3 experiments: tiny producer/consumer scripts
├─ packages/
│  ├─ contracts/                 # envelope, message types, Zod schemas, topic names
│  ├─ kafka/                     # thin helpers: client config, envelope encode/decode, headers
│  ├─ logger/                    # Pino setup, correlation-id helpers
│  ├─ config/                    # Zod-validated environment loading
│  ├─ observability/             # OpenTelemetry setup, trace-context <-> Kafka headers
│  └─ testing/                   # Testcontainers helpers, fixtures, Kafka test utilities
├─ infra/
│  ├─ compose.yaml               # default: 1 broker, Postgres, Kafka UI
│  ├─ compose.brokers3.yaml      # optional 3-broker profile
│  ├─ compose.observability.yaml # Jaeger, Prometheus, Grafana, lag exporter (Phase 12)
│  ├─ postgres/init/             # creates databases and per-service users from env
│  ├─ kafka/                     # topic creation script and topic config
│  ├─ prometheus/
│  └─ grafana/
├─ scripts/                      # dev-token, seed, dlt-replay, demo scripts
├─ docs/
├─ package.json
├─ pnpm-workspace.yaml
├─ turbo.json
└─ tsconfig.base.json
```

Every service has the same layout:

```text
apps/order-service/
├─ src/
│  ├─ main.ts            # wiring + graceful shutdown
│  ├─ config.ts
│  ├─ http/              # Fastify routes, schemas
│  ├─ domain/            # pure logic: state machines, pricing (no I/O, unit-tested)
│  ├─ db/                # Prisma client, repositories, raw SQL for locking
│  ├─ messaging/         # consumers, handlers, outbox relay
│  └─ workers/           # deadline worker (order), payment worker (payment)
├─ prisma/schema.prisma
├─ test/{unit,integration,e2e}/
├─ Dockerfile
├─ .env.example
├─ package.json
├─ tsconfig.json
└─ README.md
```

Shared packages contain **contracts and infrastructure helpers only**, never business rules. The
Kafka helper stays thin on purpose: in every service you will still see `producer.send(...)`,
`consumer.subscribe(...)`, `consumer.run(...)` and `consumer.commitOffsets(...)`.
