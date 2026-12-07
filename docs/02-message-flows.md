# 2. Message flows

Notation: `OS` Order Service, `IS` Inventory Service, `PS` Payment Service, `PRV` simulated payment
provider, `NS` Notification Service. Each arrow from a service to Kafka goes through that service's
outbox. Deadlines are durable (`orders.deadline_at`). The default values (configurable, and much
shorter in tests) are: PENDING 30 s, PAYMENT_PENDING 60 s, and compensation retries with backoff
of 5 s, 10 s, 20 s, 40 s, 80 s (5 attempts).

`OrderCreated`, `OrderConfirmed`, `OrderCancelled` and `OrderFailed` go to `orders.events`, which the
Notification Service consumes. To keep the diagrams readable, the arrow to NS is shown only in the
first diagram.

## 2.1 Success

```mermaid
sequenceDiagram
    autonumber
    actor C as Customer
    participant OS
    participant K as Kafka
    participant IS
    participant PS
    participant PRV
    participant NS

    C->>OS: POST /orders (Idempotency-Key)
    OS->>OS: tx: order PENDING + outbox[OrderCreated, ReserveInventory]
    OS-->>C: 202 {orderId, status: PENDING}
    OS->>K: orders.events OrderCreated
    OS->>K: inventory.commands ReserveInventory
    K->>NS: OrderCreated -> "order received" email
    K->>IS: ReserveInventory
    IS->>IS: tx: inbox + conditional stock update + reservation + outbox
    IS->>K: inventory.events InventoryReserved
    K->>OS: InventoryReserved
    OS->>OS: tx: PAYMENT_PENDING + outbox[RequestPayment]
    OS->>K: payments.commands RequestPayment
    K->>PS: RequestPayment
    PS->>PS: tx: inbox + payment NEW
    PS->>PS: worker: NEW -> PROCESSING (commit)
    PS->>PRV: charge(key = "charge:<paymentId>")
    PRV-->>PS: charged
    PS->>PS: tx: COMPLETED + outbox[PaymentCompleted]
    PS->>K: payments.events PaymentCompleted
    K->>OS: PaymentCompleted
    OS->>OS: tx: CONFIRMED + outbox[OrderConfirmed]
    OS->>K: orders.events OrderConfirmed
    K->>NS: OrderConfirmed -> "order confirmed" email
```

## 2.2 Insufficient stock

The reservation is all-or-nothing, so nothing is held after a rejection, and nothing needs to be
compensated.

```mermaid
sequenceDiagram
    participant OS
    participant K as Kafka
    participant IS
    OS->>K: ReserveInventory (2 x product A)
    K->>IS: ReserveInventory
    IS->>IS: tx: UPDATE ... WHERE available >= 2 -> 0 rows -> rollback the line updates,<br/>insert reservation REJECTED + outbox
    IS->>K: InventoryRejected {reason: INSUFFICIENT_STOCK}
    K->>OS: InventoryRejected
    OS->>OS: PENDING -> CANCELLED (reason OUT_OF_STOCK)
    OS->>K: OrderCancelled
```

## 2.3 Payment declined

```mermaid
sequenceDiagram
    participant OS
    participant K as Kafka
    participant IS
    participant PS
    Note over OS: PAYMENT_PENDING (inventory RESERVED)
    K->>PS: RequestPayment
    PS->>PS: provider declines -> FAILED
    PS->>K: PaymentFailed {reason: DECLINED}
    K->>OS: PaymentFailed
    OS->>OS: -> CANCELLING (payment FAILED = resolved,<br/>inventory RELEASE_REQUESTED)
    OS->>K: ReleaseInventory
    K->>IS: ReleaseInventory
    IS->>IS: reservation RELEASED, stock returned
    IS->>K: InventoryReleased
    K->>OS: InventoryReleased
    OS->>OS: both resolved -> CANCELLED (reason PAYMENT_DECLINED)
    OS->>K: OrderCancelled
```

## 2.4 Timeout while PENDING (Inventory Service slow or down)

```mermaid
sequenceDiagram
    participant DW as OS deadline worker
    participant OS
    participant K as Kafka
    participant IS
    Note over OS: PENDING, deadline passed, no inventory reply
    DW->>OS: claim order (FOR UPDATE SKIP LOCKED)
    OS->>OS: -> CANCELLING (reason TIMEOUT), payment NOT_REQUESTED (resolved),<br/>inventory RELEASE_REQUESTED, outbox[ReleaseInventory]
    OS->>K: ReleaseInventory
    Note over IS: IS comes back. ReserveInventory and ReleaseInventory<br/>have the same key, so the same partition: Reserve is handled first.
    K->>IS: ReserveInventory
    IS->>K: InventoryReserved
    K->>IS: ReleaseInventory
    IS->>K: InventoryReleased
    K->>OS: InventoryReserved (late)
    OS->>OS: ignored + logged: release already requested
    K->>OS: InventoryReleased
    OS->>OS: -> CANCELLED
```

If a retry topic reorders the two commands (Phase 8), `ReleaseInventory` can arrive **first**. Then
Inventory records a reservation in state `RELEASED` with no lines (a "tombstone") and replies
`InventoryReleased`. When `ReserveInventory` arrives later, it finds that row and replies
`InventoryRejected {reason: ORDER_CANCELLED}` without touching stock.

## 2.5 Timeout while PAYMENT_PENDING, cancelled before the charge

```mermaid
sequenceDiagram
    participant OS
    participant K as Kafka
    participant IS
    participant PS
    Note over OS: PAYMENT_PENDING, deadline passed
    OS->>OS: -> CANCELLING: payment CANCEL_REQUESTED, inventory RELEASE_REQUESTED
    OS->>K: CancelPayment
    OS->>K: ReleaseInventory
    K->>PS: CancelPayment
    PS->>PS: payment NEW (or no record yet) -> CANCELLED (durable)
    PS->>K: PaymentCancelled
    K->>IS: ReleaseInventory
    IS->>K: InventoryReleased
    K->>OS: InventoryReleased / PaymentCancelled (any order)
    OS->>OS: both resolved -> CANCELLED (reason TIMEOUT)
    Note over PS: A RequestPayment arriving later finds CANCELLED:<br/>no charge, reply PaymentCancelled again
```

## 2.6 Timeout during processing, the payment succeeds late, refund

`PaymentCompleted` and `PaymentCancellationRejected` can both arrive, in either order. The first one
to arrive triggers **one** `RefundPayment`, and the Order Service records that in
`payment_state = REFUND_REQUESTED`. The second one is ignored and logged. The Payment Service also
allows only one refund per payment.

```mermaid
sequenceDiagram
    participant OS
    participant K as Kafka
    participant PS
    participant PRV
    Note over PS: payment PROCESSING (provider is slow)
    Note over OS: deadline passed -> CANCELLING, CancelPayment + ReleaseInventory
    K->>PS: CancelPayment
    PS->>PS: PROCESSING: set cancellationRequested = true, no reply yet
    PRV-->>PS: charged
    PS->>PS: tx: COMPLETED + outbox[PaymentCompleted, PaymentCancellationRejected(ALREADY_COMPLETED)]
    PS->>K: PaymentCompleted
    PS->>K: PaymentCancellationRejected
    K->>OS: PaymentCompleted (while CANCELLING)
    OS->>OS: payment REFUND_REQUESTED, outbox[RefundPayment]
    K->>OS: PaymentCancellationRejected
    OS->>OS: ignored + logged: refund already requested
    OS->>K: RefundPayment
    K->>PS: RefundPayment
    PS->>PS: COMPLETED -> REFUNDING
    PS->>PRV: refund(key = "refund:<paymentId>")
    PS->>PS: -> REFUNDED
    PS->>K: PaymentRefunded
    K->>OS: PaymentRefunded
    OS->>OS: payment resolved; once inventory RELEASED -> CANCELLED
```

## 2.7 Compensation keeps failing, FAILED

```mermaid
sequenceDiagram
    participant DW as OS deadline worker
    participant OS
    participant K as Kafka
    participant PS
    Note over OS: CANCELLING, payment REFUND_REQUESTED
    K->>OS: PaymentRefundFailed {reason: PROVIDER_ERROR}
    OS->>OS: compensation_attempts = 1, next deadline = now + 5 s (with jitter)
    DW->>OS: deadline passed
    OS->>K: RefundPayment (new messageId, same paymentId)
    Note over OS,PS: ... repeats with backoff 10 s, 20 s, 40 s, 80 s ...
    OS->>OS: attempts exhausted -> FAILED (reason REFUND_FAILED)
    OS->>K: OrderFailed {needsAction: "refund payment <paymentId> manually"}
    Note over OS: Visible in GET /orders/:id/status, in logs (ERROR),<br/>and on the dashboard counter of FAILED orders.<br/>A runbook explains how to re-drive the order.
```

The same retry-then-FAILED rule applies to a `ReleaseInventory` or `CancelPayment` that never gets
an answer.

## 2.8 Duplicate delivery after an offset commit failure (Phase 5 demo)

```mermaid
sequenceDiagram
    participant K as Kafka
    participant IS
    participant DB as inventory_db
    K->>IS: ReserveInventory (offset 41, messageId m1)
    IS->>DB: tx: inbox(m1) + reserve + outbox -> COMMIT ok
    IS--xK: commit offset 42 -> process crashes (demo crash point)
    Note over IS: restart, rejoin group, resume from last committed offset 41
    K->>IS: ReserveInventory (offset 41, messageId m1) again
    IS->>DB: tx: INSERT inbox(m1) ON CONFLICT DO NOTHING -> 0 rows
    IS->>IS: log "duplicate, skipped", no stock change
    IS->>K: commit offset 42
```

## 2.9 Cancel before request (Payment Service)

```mermaid
sequenceDiagram
    participant K as Kafka
    participant PS
    K->>PS: CancelPayment (order o1, no payment record)
    PS->>PS: insert payment(order o1) in state CANCELLED
    PS->>K: PaymentCancelled
    K->>PS: RequestPayment (order o1), delayed by a retry topic
    PS->>PS: UNIQUE(order_id) row exists, CANCELLED: no charge
    PS->>K: PaymentCancelled (same outcome again)
```
