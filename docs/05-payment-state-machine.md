# 5. Payment state machine

## 5.1 Pieces

- **`payments` table** (`payment_db`): `id`, `order_id UNIQUE`, `amount_minor`, `currency`, `status`,
  `cancellation_requested BOOLEAN`, `lease_until`, `lease_token`, `attempts`, `last_error`,
  timestamps. **One payment per order** is a database constraint.
- **Command handler**: consumes `payments.commands` (inbox, then state change, then outbox, in one
  transaction). It **never calls the provider**, so a slow provider never blocks a Kafka partition.
- **Payment worker**: claims payments that need provider work (NEW, or PROCESSING whose lease
  expired, or REFUNDING) with `FOR UPDATE SKIP LOCKED` and a lease. It calls the provider
  **outside** any transaction and then records the outcome and the reply (outbox) in one
  transaction.
- **Simulated provider** (`provider_db`, its own database): `provider_operations(idempotency_key PK,
  kind, amount_minor, currency, result, created_at)`. Operations:
  - `charge(key, amount)`: if the key exists, return the stored result; otherwise decide according to
    the simulation rules and store it.
  - `void(key)`: if no row exists, store `VOIDED` (any later `charge` with this key is refused);
    otherwise return the stored result (`SUCCEEDED` = already charged).
  - `refund(key, amount)`: the same idempotent behaviour.
  - Definitive results (`SUCCEEDED`, `DECLINED`, `VOIDED`) are stored. A transient `PROVIDER_ERROR`
    stores nothing and means "not executed", so it can be retried.
- Idempotency keys: `charge:<paymentId>` and `refund:<paymentId>`. They stay the same across
  retries, crashes and re-sent commands.

Why `void` exists: when a cancellation arrives for a payment in PROCESSING, the worker cannot know
whether a charge happened before a crash. Asking the provider to void the key settles that
atomically in the provider's own database. Either we learn that it was already charged, or no
charge with that key can ever succeed.

### Simulation controls

`PUT /api/v1/admin/payment-simulation` (admin) stores rules in `payment_db`. Because they are
stored, a "crash once" rule survives the crash it causes.

| Rule | Effect |
|---|---|
| `outcome: SUCCEED \| DECLINE` | Provider result for a charge |
| `delayMs` | The provider takes this long (to make timeouts happen) |
| `transientErrors: n` | The first *n* provider calls fail with `PROVIDER_ERROR` |
| `refundOutcome: SUCCEED \| DECLINE` | Provider result for a refund |
| `crashAt: AFTER_PROVIDER_CHARGE_BEFORE_SAVE \| AFTER_PROVIDER_REFUND_BEFORE_SAVE \| AFTER_DB_COMMIT_BEFORE_OFFSET_COMMIT` | `process.exit(1)` at that point, once |
| `orderId` (optional) | Applies the rule to one order only; otherwise it is the default |

## 5.2 States

| State | Meaning | Terminal? |
|---|---|---|
| NEW | Recorded, provider not called yet | no |
| PROCESSING | Worker has claimed it; provider call in progress, or outcome unknown after a crash | no |
| COMPLETED | Charged | no (can be refunded) |
| FAILED | Definitively not charged (declined, or provider unavailable after bounded retries) | yes |
| CANCELLED | Will never be charged (voided, or cancelled before processing) | yes |
| REFUNDING | Refund requested, provider refund in progress | no |
| REFUNDED | Money returned | yes |
| REFUND_FAILED | Provider definitively declined the refund; a later `RefundPayment` may try again | no |

`cancellation_requested` is a flag on PROCESSING. It is not a separate state, because the payment
is still being processed.

## 5.3 Command transition table

"Reply X" means: put X in the outbox in the same transaction.

| State \ Command | RequestPayment | CancelPayment | RefundPayment |
|---|---|---|---|
| **(no record)** | Insert NEW | Insert record in **CANCELLED** (cancel-before-request), reply PaymentCancelled | Reply PaymentRefundFailed `NOTHING_CHARGED` |
| **NEW** | Ignore, INFO `DUPLICATE_COMMAND` | → CANCELLED, reply PaymentCancelled (the provider was never called; the row lock guarantees the worker has not claimed it) | Reply PaymentRefundFailed `NOT_REFUNDABLE_YET` (retryable) |
| **PROCESSING** | Ignore, INFO `DUPLICATE_COMMAND` | Set `cancellation_requested = true`, **no reply yet** (the worker replies once the outcome is known) | Reply PaymentRefundFailed `NOT_REFUNDABLE_YET` (retryable) |
| **COMPLETED** | Reply PaymentCompleted again (harmless; the orchestrator de-duplicates by state) | Reply PaymentCancellationRejected `ALREADY_COMPLETED` | → REFUNDING (the worker refunds) |
| **FAILED** | Reply PaymentFailed again | Reply PaymentCancelled (nothing charged; the cancellation goal is met) | Reply PaymentRefundFailed `NOTHING_CHARGED` |
| **CANCELLED** | Reply PaymentCancelled. **Never charges** | Reply PaymentCancelled again | Reply PaymentRefundFailed `NOTHING_CHARGED` |
| **REFUNDING** | Ignore, WARN `ALREADY_REFUNDING` | Reply PaymentCancellationRejected `REFUND_IN_PROGRESS` | Ignore, INFO `DUPLICATE_COMMAND` (only one refund) |
| **REFUNDED** | Ignore, WARN `ALREADY_REFUNDED` | Reply PaymentCancellationRejected `ALREADY_REFUNDED` | Reply PaymentRefunded again |
| **REFUND_FAILED** | Ignore, WARN | Reply PaymentCancellationRejected `ALREADY_COMPLETED` (money is still held) | → REFUNDING (retry with the **same** key `refund:<paymentId>`) |

Every row is idempotent. Repeating a command either repeats the same reply or does nothing, and
no row can create a second financial effect:

- A second charge is impossible: `order_id UNIQUE`, a charge happens only from NEW or PROCESSING,
  and the provider key is `charge:<paymentId>`.
- A second refund is impossible: a refund happens only from COMPLETED or REFUND_FAILED, and the
  provider key is `refund:<paymentId>`.

## 5.4 Worker transition table

| From | Provider call | Provider result | To | Replies |
|---|---|---|---|---|
| NEW | none (claim) | | PROCESSING (committed **before** calling the provider) | |
| PROCESSING, no cancel flag | `charge` | SUCCEEDED | COMPLETED | PaymentCompleted |
| PROCESSING, no cancel flag | `charge` | DECLINED | FAILED | PaymentFailed `DECLINED` |
| PROCESSING, no cancel flag | `charge` | PROVIDER_ERROR | PROCESSING (attempts + 1, retry after backoff); after 5 attempts: FAILED | after 5: PaymentFailed `PROVIDER_UNAVAILABLE` |
| PROCESSING, cancel flag set | `void` | VOIDED (nothing was charged) | CANCELLED | PaymentCancelled |
| PROCESSING, cancel flag set | `void` | already SUCCEEDED | COMPLETED | PaymentCompleted **and** PaymentCancellationRejected `ALREADY_COMPLETED` |
| PROCESSING, cancel flag set | `void` | already DECLINED | CANCELLED | PaymentCancelled |
| PROCESSING, cancel flag set during the charge call | (the charge returns) | SUCCEEDED | COMPLETED | PaymentCompleted + PaymentCancellationRejected `ALREADY_COMPLETED` |
| PROCESSING, cancel flag set during the charge call | (the charge returns) | DECLINED or after PROVIDER_ERROR | CANCELLED | PaymentCancelled |
| REFUNDING | `refund` | SUCCEEDED | REFUNDED | PaymentRefunded |
| REFUNDING | `refund` | DECLINED | REFUND_FAILED | PaymentRefundFailed `DECLINED` |
| REFUNDING | `refund` | PROVIDER_ERROR | REFUNDING, retry after backoff; after 5: REFUND_FAILED | after 5: PaymentRefundFailed `PROVIDER_UNAVAILABLE` |

The worker saves an outcome with `WHERE id = $id AND lease_token = $token`. If another worker took
over after an expired lease, the save updates 0 rows and is discarded. That is safe, because the
provider key made both workers' calls the same operation.

## 5.5 The crash demos (Phase 6)

**Charge**: rule `crashAt: AFTER_PROVIDER_CHARGE_BEFORE_SAVE`.

1. The worker claims the payment (PROCESSING, committed) and calls `charge("charge:p1")`. The
   provider stores SUCCEEDED.
2. The process exits before saving COMPLETED.
3. After the restart, the lease expires and the worker claims p1 again and calls
   `charge("charge:p1")`.
4. The provider finds the key and returns the stored SUCCEEDED. **No second row in
   `provider_operations`.**
5. The worker saves COMPLETED and replies PaymentCompleted.

The test counts the rows in `provider_operations` for the order: exactly 1 charge.

We also show the **broken version first**: a provider call without an idempotency key charges twice
in the same scenario.

**Refund**: the same with `AFTER_PROVIDER_REFUND_BEFORE_SAVE` and `refund:p1`.

**Redelivered command**: rule `AFTER_DB_COMMIT_BEFORE_OFFSET_COMMIT` on RequestPayment. Kafka
redelivers the command, the inbox recognises it and `order_id UNIQUE` backs it up, so no second
payment is created.

## 5.6 Answers to the specific questions

| Situation | Outcome |
|---|---|
| CancelPayment before RequestPayment | Durable CANCELLED record; the later RequestPayment replies PaymentCancelled and charges nothing |
| CancelPayment while NEW | CANCELLED, PaymentCancelled |
| CancelPayment while PROCESSING | Flag set, nothing reported until the provider outcome is known; then PaymentCancelled or PaymentCancellationRejected `ALREADY_COMPLETED` |
| CancelPayment after COMPLETED | PaymentCancellationRejected `ALREADY_COMPLETED`; the orchestrator sends RefundPayment |
| Both PaymentCompleted and PaymentCancellationRejected arrive | The orchestrator starts one refund on whichever arrives first and ignores the other; the Payment Service allows only COMPLETED → REFUNDING once; the provider key `refund:<paymentId>` allows one refund |
| Duplicate RequestPayment or RefundPayment with a new messageId | Not caught by the inbox, but caught by `order_id UNIQUE` and the state table: no second effect |
