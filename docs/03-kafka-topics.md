# 3. Kafka topic design

## 3.1 Main topics

| Topic | Messages | Key | Producer | Consumer groups | Partitions | Cleanup | Retention |
|---|---|---|---|---|---|---|---|
| `products.events` | ProductCreated, ProductUpdated | productId | product-service | `order-service.product-projection`, `inventory-service.product-catalog` | 3 | **compact** | forever (latest snapshot per product) |
| `orders.events` | OrderCreated, OrderConfirmed, OrderCancelled, OrderFailed | orderId | order-service | `notification-service.order-events` | 3 | delete | 7 days |
| `inventory.commands` | ReserveInventory, ReleaseInventory | orderId | order-service | `inventory-service.commands` | 3 | delete | 7 days |
| `inventory.events` | InventoryReserved, InventoryRejected, InventoryReleased | orderId | inventory-service | `order-service.saga` | 3 | delete | 7 days |
| `payments.commands` | RequestPayment, CancelPayment, RefundPayment | orderId | order-service | `payment-service.commands` | 3 | delete | 7 days |
| `payments.events` | PaymentCompleted, PaymentFailed, PaymentCancelled, PaymentCancellationRejected, PaymentRefunded, PaymentRefundFailed | orderId | payment-service | `order-service.saga` | 3 | delete | 7 days |

Consumer group naming: `<service>.<purpose>`. One service can have several groups. For example,
the Order Service reads products for its projection and reads replies for the saga. These are
separate groups, so a slow projection never delays the saga, and each group has its own offsets
and lag.

### Replication, by environment

| Setting | 1 broker (default) | 3 brokers (profile `brokers3`) |
|---|---|---|
| `replication.factor` | 1 | 3 |
| `min.insync.replicas` | 1 | 2 |
| Producer `acks` | all | all |
| `unclean.leader.election.enable` | false | false |
| `auto.create.topics.enable` (broker) | false | false |

With 3 brokers, RF 3 and `min.insync.replicas` 2 means a write with `acks=all` succeeds while at
least 2 replicas have it. One broker can fail without losing acknowledged data and without stopping
writes. If two brokers are down, producers get `NOT_ENOUGH_REPLICAS` and **stop**, rather than
accepting data that only one machine holds. In Phase 13 you will watch this happen.

Topics are created by a script (`infra/kafka/create-topics.sh`), never automatically. Automatic
creation would give a mistyped topic name 1 partition and default settings without any warning.

### Why 3 partitions

- The partition count is the upper limit of parallelism in one consumer group. With 3 partitions
  you can run 1, 2 or 3 instances of a service and watch the partitions being reassigned
  (Phase 3). A 4th instance would sit idle.
- **Increasing partitions later changes which partition a key maps to** (`hash(key) % n`). Messages
  for an order that is in progress could then be split across two partitions and processed out of
  order. You plan the partition count up front. This is one of the Phase 3 experiments.
- In production, the partition count follows from target throughput divided by per-consumer
  throughput, with room to grow. 3 is a teaching value.

### When compaction is appropriate

Compaction keeps at least the **latest** message per key and removes older ones. It fits when:

1. each message is a **full snapshot** of the entity's state, and
2. consumers only need the current state, not the history.

`products.events` meets both conditions. A new consumer (or a rebuilt projection) can read the
compacted topic from the beginning and get every product's latest state. Consequences we design
for:

- `ProductCreated` for a product may be compacted away if a later `ProductUpdated` exists.
  Consumers therefore treat **every** product event as an upsert. Inventory creates a stock record
  the first time it sees a productId, whichever event type that is.
- We never send tombstones (null values). Deactivating a product is a `ProductUpdated` with
  `active: false`.
- Settings: `cleanup.policy=compact`, `min.compaction.lag.ms=3600000` (1 h, so recent history stays
  visible for learning), `segment.ms=3600000` (compaction only runs on closed segments).

Compaction is **wrong** for commands and order events. Each of those messages is a separate fact or
request (OrderCreated and then OrderConfirmed are not "newer versions" of each other). A consumer
that is catching up must see all of them.

## 3.2 Retry and dead-letter topics

These exist per **consumer group**, because retrying is a decision of the consumer, not of the
topic. Two groups reading `products.events` can fail independently.

| Topic pattern | Example | Partitions | Cleanup | Retention | Consumed by |
|---|---|---|---|---|---|
| `<group>.retry.1` (delay 5 s) | `inventory-service.commands.retry.1` | 3 | delete | 7 days | `<group>.retry` |
| `<group>.retry.2` (delay 30 s) | `inventory-service.commands.retry.2` | 3 | delete | 7 days | `<group>.retry` |
| `<group>.dlt` | `inventory-service.commands.dlt` | 1 | delete | 30 days | nobody automatically; a person and the replay script |

RF and `min.insync.replicas` are the same as for the main topics (1/1 or 3/2). The DLT has 1
partition because it carries little traffic and is easier to browse. Its retention is longer
because a person must have time to react.

Messages keep their original key, value and `messageId`. Retry and DLT messages also carry these
headers: `x-original-topic`, `x-original-partition`, `x-original-offset`, `x-retry-attempt`,
`x-retry-not-before`, `x-error-class` (`TRANSIENT` | `PERMANENT`), `x-error-message`,
`x-first-failed-at`.

The retry consumer uses the **main group's name** for its inbox records. A message that succeeds in
the retry path is then also recognised as a duplicate if the main path sees it again.

### Error classes and retry policy

| Error | Examples | Handling |
|---|---|---|
| **Permanent** | Envelope or data fails the Zod schema; unknown `version` of a known type; JSON parse error | Straight to `<group>.dlt`. Retrying cannot help. |
| **Deliberately ignored** | Unknown message `type`; stale product version; a reply that is invalid in the current state | Logged with a reason (`UNKNOWN_TYPE`, `STALE_VERSION`, `IGNORED_IN_STATE`), inbox row written, offset committed. Not an error. |
| **Transient, specific to this message** | Lock timeout, serialization failure, deadlock detected | Blocking retry in the consumer: up to 3 attempts, backoff `min(cap, base * 2^n)` with full jitter (base 100 ms, cap 2 s). Then `retry.1`, then `retry.2`, then `dlt`. |
| **Transient, dependency down** | Database unreachable | Moving messages to retry topics would not help: every message would fail and end up in the DLT. Instead, the consumer **pauses** its partitions, checks the dependency with capped backoff, and resumes when it is back. `/ready` reports not ready in the meantime. |

### How each retry style affects ordering, throughput and rebalancing

| | Blocking retry (in the consumer) | Retry topics |
|---|---|---|
| Ordering within the partition | Kept: nothing behind the failing message is processed | **Broken**: later messages for the same key can overtake the retried one |
| Throughput | The whole partition stalls while one message retries (head-of-line blocking) | The partition keeps flowing |
| Rebalancing | A long retry inside the handler can exceed `max.poll.interval.ms`. The consumer is then removed from the group and its partitions move elsewhere, and the message is redelivered. We keep blocking retries short (seconds) and use `pause()` for long waits | Retry consumers wait for `x-retry-not-before` by pausing their partition, not by sleeping in the handler, so they stay in the group |
| What protects us | Nothing extra is needed | State machines that tolerate reordering: tombstones in Inventory, cancel-before-request in Payment, state checks in the saga, version checks in the projection |

### Dead-letter replay procedure

1. Inspect the DLT in Kafka UI or with `kafka-console-consumer --topic <group>.dlt --property print.headers=true`.
2. Fix the cause (deploy a fix, correct data).
3. Run `pnpm replay:dlt --group <group> [--message-id <id> | --all] --dry-run`, then again without
   `--dry-run`.
4. The script re-publishes each selected message to `<group>.retry.1` with the **same messageId** and
   adds `x-replayed-at` and `x-replayed-by` headers. Only the failed group sees it again, and other
   groups of the original topic are not disturbed. If the message had already been processed after
   all, the inbox drops it.
5. The script commits its own offset in the group `<group>.dlt-replay`, so nothing is replayed twice
   by accident. Every replay is logged.

## 3.3 Message envelope

```json
{
  "messageId": "0b8a…",
  "type": "OrderCreated",
  "version": 1,
  "occurredAt": "2026-12-07T10:15:30.123Z",
  "correlationId": "c1f…",
  "causationId": "id of the message or HTTP request that caused this one",
  "aggregateId": "order id / product id",
  "aggregateVersion": 12,
  "producer": "order-service",
  "data": {}
}
```

- Encoding: JSON. Schemas: Zod, in `packages/contracts`. No schema registry (see [06-technology.md](06-technology.md)).
- `aggregateVersion` is **required on product events** and omitted elsewhere. Product events are
  snapshots that may arrive late or be replayed, and the version lets the projection reject old
  ones. Order, inventory and payment messages do not need it, because the receiving state machine
  decides whether a message is still meaningful.
- `causationId` lets you follow the chain: HTTP request, then OrderCreated and ReserveInventory,
  then InventoryReserved, then RequestPayment, and so on.

Kafka headers carry: `traceparent`, `tracestate` (W3C trace context), `x-correlation-id`,
`x-message-type`, `x-message-version`. Duplicating type and version in headers lets tools (and the
DLT router) see what a message is without parsing the value.

## 3.4 Schema evolution

Messages stay in topics for days (forever in `products.events`), DLT messages are replayed later,
and services are deployed one at a time. Old and new versions **will** coexist.

| Change | Compatible? | Why |
|---|---|---|
| Add an **optional** field | Yes | Old consumers ignore it (Zod `z.object` strips unknown keys by default; we never use `.strict()` on messages). New consumers handle its absence in old messages. |
| Add a **required** field | No | New consumers reject old messages still in the topic. Add it as optional with a default instead. |
| Remove or rename a field, change a type or a unit, change a meaning | No | Needs a new `version` |
| New message type | Yes, if consumers log and ignore unknown types (our rule) | |
| New enum value | Not for old consumers that switch on it | Treat it as a new version, or make consumers handle unknown values explicitly |

Breaking change procedure (`OrderCreated` v1 to v2):

1. Add the v2 schema. Consumers accept **both** (a discriminated union on `type` + `version`) and
   convert v1 to the internal v2 model.
2. Deploy all consumers.
3. Switch the producer to v2.
4. Remove v1 support after topic retention plus the DLT window (37 days here) has passed.

An unknown `version` of a known type goes to the DLT (it needs a code upgrade, then a replay). An
unknown `type` is logged and ignored. `packages/contracts/fixtures` keeps one JSON example of every
message version ever published, and a test checks that the current schemas still parse all of
them.

## 3.5 Ordering: what is guaranteed and how we cope

Kafka guarantees order **only within one partition of one topic**. There is no order across
partitions, and none across topics.

| Fact | Consequence in EventCart |
|---|---|
| Same key, same topic: same partition, in order | `ReserveInventory` and `ReleaseInventory` for one order are on the same partition, so Inventory normally sees Reserve before Release. The same holds for `RequestPayment` before `CancelPayment`. |
| Different topics: no order | `InventoryReleased` and `PaymentCancelled` can reach the Order Service in any order. The saga tracks inventory and payment **separately** and finishes when both are resolved. |
| Different partitions: no order | Two orders that want the last unit are processed concurrently by different consumers. Only the PostgreSQL conditional update prevents overselling (Phase 5 exercise). |
| The producer can reorder on retries | Prevented by `enable.idempotence=true` (librdkafka keeps order with up to 5 in-flight requests when it is on). |
| The outbox relay could reorder | Exactly one active relay per service (advisory lock), reading rows by sequence number. |
| Retry topics and DLT replay reorder | Handled by tombstones, cancel-before-request, state checks and version checks. |
| Partitioner differences | librdkafka's default partitioner (`consistent_random`, CRC32) is different from the Java client's (murmur2). We set `partitioner: murmur2_random` so that messages produced from Kafka UI or the CLI land on the same partition as ours. **Verified in Phase 3** (`pnpm lab partitioner` and an integration test against the Java console producer). |

## 3.6 Why we do not use Kafka transactions

Kafka transactions give exactly-once **from Kafka to Kafka** (read, process, write, and commit
offsets atomically). Our side effects live in PostgreSQL (and in a payment provider). A Kafka
transaction cannot include a PostgreSQL commit, so it would not remove the dual-write problem. The
outbox and inbox solve that problem instead. We still enable the **idempotent producer**, which
removes duplicates caused by producer retries on one partition. That is useful, but it is not
end-to-end exactly-once, and we never claim that it is.
