# 4. Order saga

The Order Service orchestrates the saga. It sends commands and reacts to the reply events. All
saga state is stored in the `orders` row. No saga state is kept in memory.

## 4.1 State

| Column | Values | Meaning |
|---|---|---|
| `status` | PENDING, PAYMENT_PENDING, CANCELLING, CONFIRMED, CANCELLED, FAILED | What the customer sees |
| `inventory_state` | REQUESTED, RESERVED, REJECTED, RELEASE_REQUESTED, RELEASED | What we know about the reservation |
| `payment_state` | NOT_REQUESTED, REQUESTED, COMPLETED, FAILED, CANCEL_REQUESTED, CANCELLED, REFUND_REQUESTED, REFUNDED | What we know about the money |
| `deadline_at` | timestamp or null | When the deadline worker should act |
| `compensation_attempts` | integer | Re-send rounds while CANCELLING |
| `cancel_reason` | OUT_OF_STOCK, PRODUCT_UNAVAILABLE, PAYMENT_DECLINED, PAYMENT_UNAVAILABLE, TIMEOUT | Business outcome |
| `failure_reason` | e.g. REFUND_FAILED, RELEASE_UNCONFIRMED, CANCEL_UNCONFIRMED, LATE_CHARGE_AFTER_CANCEL | Why a person must look |
| `version` | integer | Incremented on every change, so you can see how often a row changed |

**Resolved** means that nothing more will happen to it without a new command:

- Inventory is resolved when it is REJECTED or RELEASED.
- Payment is resolved when it is NOT_REQUESTED, FAILED, CANCELLED or REFUNDED (no money is held).

### Status meanings and invariants

| Status | Terminal? | Invariant |
|---|---|---|
| PENDING | no | inventory REQUESTED, payment NOT_REQUESTED |
| PAYMENT_PENDING | no | inventory RESERVED, payment REQUESTED |
| CANCELLING | no | at least one side not resolved yet, compensation in progress |
| CONFIRMED | yes | inventory RESERVED, payment COMPLETED |
| CANCELLED | yes | inventory resolved **and** payment resolved. A business outcome, with compensation complete. |
| FAILED | yes for automation | Automation gave up. A person must act, using the runbook and `pnpm order:redrive <orderId>`. Sub-states still update when replies arrive, so the person sees the latest facts. |

Leaving CANCELLING: after **every** message handled in CANCELLING, the handler checks "inventory
resolved and payment resolved". If both are, it sets CANCELLED, clears the deadline and publishes
`OrderCancelled`.

### Deadlines

| Status | Deadline | On expiry |
|---|---|---|
| PENDING | created + 30 s | Start compensation (TIMEOUT) |
| PAYMENT_PENDING | entered + 60 s | Start compensation (TIMEOUT) |
| CANCELLING | backoff 5, 10, 20, 40, 80 s (± jitter) | Re-send the outstanding compensation commands. After 5 rounds: FAILED |
| CONFIRMED, CANCELLED, FAILED | none | none |

Deadline worker, every second, safe with several instances:

```sql
SELECT id FROM orders
WHERE deadline_at <= now() AND status IN ('PENDING','PAYMENT_PENDING','CANCELLING')
ORDER BY deadline_at
LIMIT 50
FOR UPDATE SKIP LOCKED;
```

For each order, in the same transaction: re-check the status (it may have changed), apply the
timeout transition, write the outbox messages, set the next `deadline_at`, commit. The database's
`now()` is used everywhere, so differences between machine clocks do not matter. If an instance
dies mid-transaction, the transaction rolls back and the lock is released. Another instance then
picks the row up. Timeout handling is idempotent because the transition checks the current state
and the deadline under the row lock.

## 4.2 Complete transition table

Legend: **inv** = `inventory_state`, **pay** = `payment_state`. "Ignore" always means: write the
inbox row, log at the given level with `reason`, increment the `messages_ignored_total` metric, and
commit the offset. Messages are never dropped silently.

"Refund" means: set pay = REFUND_REQUESTED and add `RefundPayment` to the outbox. A refund is
started **at most once** per order. If pay is already REFUND_REQUESTED or REFUNDED, a second
trigger is ignored. The Payment Service also refuses a second refund for the same payment.

### PENDING (inv REQUESTED, pay NOT_REQUESTED)

| Input | Action | Next status |
|---|---|---|
| InventoryReserved | inv = RESERVED, pay = REQUESTED, outbox `RequestPayment`, deadline = now + 60 s | PAYMENT_PENDING |
| InventoryRejected | inv = REJECTED, cancel_reason from the reason (INSUFFICIENT_STOCK → OUT_OF_STOCK, UNKNOWN_PRODUCT → PRODUCT_UNAVAILABLE, ORDER_CANCELLED → TIMEOUT), outbox `OrderCancelled`, clear deadline | CANCELLED |
| InventoryReleased | Ignore, WARN `NOT_REQUESTED` (we never asked for a release) | PENDING |
| PaymentCompleted | Ignore, ERROR `NO_PAYMENT_REQUESTED`. The Payment Service cannot charge without a `RequestPayment`, which is sent only on leaving PENDING, so this indicates a bug. It is counted on the dashboard. | PENDING |
| PaymentFailed, PaymentCancelled, PaymentCancellationRejected, PaymentRefunded, PaymentRefundFailed | Ignore, WARN `NO_PAYMENT_REQUESTED` | PENDING |
| Deadline | inv = RELEASE_REQUESTED, cancel_reason = TIMEOUT, outbox `ReleaseInventory`, attempts = 0, deadline = now + backoff(0) | CANCELLING |

### PAYMENT_PENDING (inv RESERVED, pay REQUESTED)

| Input | Action | Next status |
|---|---|---|
| InventoryReserved | Ignore, INFO `DUPLICATE_REPLY` | PAYMENT_PENDING |
| InventoryRejected | Ignore, ERROR `CONTRADICTS_RESERVATION` (Inventory allows only one reservation per order, so this indicates a bug) | PAYMENT_PENDING |
| InventoryReleased | Ignore, ERROR `NOT_REQUESTED` | PAYMENT_PENDING |
| PaymentCompleted | pay = COMPLETED, outbox `OrderConfirmed`, clear deadline | **CONFIRMED** |
| PaymentFailed | pay = FAILED, inv = RELEASE_REQUESTED, cancel_reason = PAYMENT_DECLINED (or PAYMENT_UNAVAILABLE for reason `PROVIDER_UNAVAILABLE`), outbox `ReleaseInventory`, attempts = 0, deadline = now + backoff(0) | CANCELLING |
| PaymentCancelled, PaymentCancellationRejected | Ignore, WARN `CANCEL_NOT_REQUESTED`. If the payment really was cancelled, the deadline still fires and resolves the order. | PAYMENT_PENDING |
| PaymentRefunded, PaymentRefundFailed | Ignore, WARN `REFUND_NOT_REQUESTED` | PAYMENT_PENDING |
| Deadline | pay = CANCEL_REQUESTED, inv = RELEASE_REQUESTED, cancel_reason = TIMEOUT, outbox `CancelPayment` + `ReleaseInventory`, attempts = 0, deadline = now + backoff(0) | CANCELLING |

### CANCELLING

Inventory replies:

| Input | Condition | Action |
|---|---|---|
| InventoryReserved | inv = RELEASE_REQUESTED | Ignore, INFO `RELEASE_PENDING` (a late reply. Our `ReleaseInventory` is behind it on the same partition, or Inventory already holds a tombstone.) |
| InventoryReserved | inv resolved | Ignore, INFO `ALREADY_RESOLVED` |
| InventoryRejected | inv = RELEASE_REQUESTED | inv = REJECTED (nothing is held), then the completion check |
| InventoryRejected | inv resolved | Ignore, INFO `ALREADY_RESOLVED` |
| InventoryReleased | inv = RELEASE_REQUESTED | inv = RELEASED, then the completion check |
| InventoryReleased | inv resolved | Ignore, INFO `DUPLICATE_REPLY` |

Payment replies:

| Input | Condition | Action |
|---|---|---|
| PaymentCompleted | pay = CANCEL_REQUESTED | **Late success.** Refund |
| PaymentCompleted | pay = REFUND_REQUESTED or REFUNDED | Ignore, INFO `REFUND_ALREADY_STARTED` |
| PaymentCompleted | pay = NOT_REQUESTED, FAILED or CANCELLED | **Defensive**: ERROR `UNEXPECTED_CHARGE`, Refund (harmless if nothing was charged: the reply is `PaymentRefundFailed{NOTHING_CHARGED}`) |
| PaymentFailed | pay = CANCEL_REQUESTED | pay = FAILED, then the completion check |
| PaymentFailed | otherwise | Ignore, INFO `ALREADY_RESOLVED` or WARN `UNEXPECTED` |
| PaymentCancelled | pay = CANCEL_REQUESTED | pay = CANCELLED, then the completion check |
| PaymentCancelled | otherwise | Ignore, INFO `DUPLICATE_REPLY` |
| PaymentCancellationRejected `ALREADY_COMPLETED` | pay = CANCEL_REQUESTED | Refund |
| PaymentCancellationRejected `ALREADY_COMPLETED` | pay = REFUND_REQUESTED or REFUNDED | Ignore, INFO `REFUND_ALREADY_STARTED` |
| PaymentCancellationRejected `REFUND_IN_PROGRESS` | any unresolved pay | pay = REFUND_REQUESTED (no new command: a refund is already running) |
| PaymentCancellationRejected `ALREADY_REFUNDED` | any | pay = REFUNDED, then the completion check |
| PaymentRefunded | pay = REFUND_REQUESTED | pay = REFUNDED, then the completion check |
| PaymentRefunded | otherwise | Ignore, INFO `DUPLICATE_REPLY` |
| PaymentRefundFailed `NOTHING_CHARGED` | pay = REFUND_REQUESTED | pay = CANCELLED (no money held), then the completion check |
| PaymentRefundFailed other reason | pay = REFUND_REQUESTED | Stay REFUND_REQUESTED, deadline = now + backoff(attempts) (the deadline re-sends the refund) |
| PaymentRefundFailed | otherwise | Ignore, WARN `REFUND_NOT_REQUESTED` |

Deadline in CANCELLING:

| Condition | Action | Next status |
|---|---|---|
| attempts < 5 | attempts + 1. Re-send what is outstanding, each with a new messageId and the same business IDs: inv = RELEASE_REQUESTED → `ReleaseInventory`; pay = CANCEL_REQUESTED → `CancelPayment`; pay = REFUND_REQUESTED → `RefundPayment`. deadline = now + backoff(attempts) | CANCELLING |
| attempts = 5 | failure_reason from what is still outstanding, outbox `OrderFailed {needsAction}`, clear deadline | **FAILED** |

### CONFIRMED (terminal)

| Input | Action |
|---|---|
| Any inventory reply | Ignore, INFO `DUPLICATE_REPLY` / WARN `UNEXPECTED` |
| PaymentCompleted | Ignore, INFO `DUPLICATE_REPLY` |
| Any other payment reply | Ignore, WARN `UNEXPECTED` |
| Deadline | None is set. If the worker meets the row in a race, it re-checks the status and does nothing |

Customer cancellation after confirmation (with a refund) is out of scope. It would be a new
command and a new status.

### CANCELLED (terminal)

| Input | Action |
|---|---|
| Any inventory reply | Ignore, INFO `ALREADY_RESOLVED` |
| PaymentCompleted | **Must be impossible** (the Payment Service never charges after recording CANCELLED or FAILED). If it happens anyway: pay = REFUND_REQUESTED, outbox `RefundPayment` + `OrderFailed`, failure_reason = LATE_CHARGE_AFTER_CANCEL, status **FAILED**. Money is never kept silently, and a person investigates the bug. |
| Any other payment reply | Ignore, INFO `ALREADY_RESOLVED` |
| Deadline | None |

### FAILED (terminal for automation)

| Input | Action |
|---|---|
| Any reply | Update the sub-state if the reply carries a newer fact (for example, a late `PaymentRefunded` sets pay = REFUNDED). The status stays FAILED. Log WARN `RECORDED_WHILE_FAILED` |
| PaymentCompleted with pay not REFUND_REQUESTED or REFUNDED | Refund (late success must always be compensated) |
| Deadline | None |
| `order:redrive` (admin script) | attempts = 0, status = CANCELLING, deadline = now. The worker re-sends the outstanding commands |

## 4.3 Why this is safe

| Concern | Mechanism |
|---|---|
| Duplicate reply (same messageId) | Inbox |
| Same fact re-sent with a new messageId | State checks above (DUPLICATE_REPLY / ALREADY_RESOLVED) |
| Two replies for one order at the same moment, or a reply racing the deadline worker | `SELECT ... FOR UPDATE` on the order row; the second handler sees the new state |
| Replies on two topics in any order | Inventory and payment are tracked separately; CANCELLED only when both are resolved |
| Late success after a timeout | Refund from CANCELLING, CANCELLED (made FAILED) and FAILED |
| Double refund | Order: refund started once (REFUND_REQUESTED). Payment: one refund per payment. Provider: unique idempotency key `refund:<paymentId>` |
| Compensation never answered | Re-send rounds with backoff, then FAILED + `OrderFailed`, ERROR log, dashboard panel |
