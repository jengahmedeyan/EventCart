# 8. Architectural risks and how we handle them

| # | Risk | What goes wrong | How we handle it | Phase |
|---|---|---|---|---|
| 1 | **Dual write** (DB + Kafka) | The DB commits and the produce fails, so a message is lost. Or the produce succeeds and the DB rolls back, so we publish a lie. | Transactional outbox | 4 |
| 2 | **At-least-once delivery** | Crash after the DB commit but before the offset commit, a rebalance, or an outbox relay re-send: the same message arrives twice | Inbox per consumer group; business uniqueness constraints for commands re-sent with a new ID | 4–7 |
| 3 | **Overselling** | Two orders for the last unit are on different partitions and are reserved concurrently | Atomic conditional `UPDATE ... WHERE available >= q`, `CHECK (available >= 0)`, and a concurrency test | 5 |
| 4 | **Double charge / double refund** | Crash between the provider call and saving the result; duplicate commands | Provider idempotency keys, `void`, one payment per order, refund only from COMPLETED/REFUND_FAILED | 6 |
| 5 | **No ordering across topics** | Inventory and payment replies arrive in any order | Separate sub-states; CANCELLED only when both are resolved | 7 |
| 6 | **Retry topics and replay reorder messages** | Release before Reserve, Cancel before Request | Tombstone reservation; durable CANCELLED payment record; state checks | 7–8 |
| 7 | **Lost timers** | An in-memory `setTimeout` disappears on a crash or deploy, and the order stays PENDING forever | Durable `deadline_at` + `SKIP LOCKED` worker, using DB time | 7 |
| 8 | **Compensation that never completes** | A refund keeps failing; the order is stuck | Bounded re-send rounds, then FAILED + `OrderFailed` with the action needed, an ERROR log, a dashboard panel, a runbook, and the redrive script | 7, 12 |
| 9 | **Poison message** | One bad message blocks a partition forever | Schema validation at the edge; permanent errors go straight to the DLT; bounded retries; DLT replay | 8 |
| 10 | **Rebalance storms** | Long blocking retries exceed `max.poll.interval.ms`; the consumer is kicked out, its messages are redelivered and it rejoins, over and over | Short blocking retries; `pause()` for long waits; a lag dashboard | 3, 8 |
| 11 | **Outage floods the DLT** | The DB is down, every message fails and all of them end up in the DLT | Classify "dependency down" separately: pause the consumer, mark not ready, resume later | 8 |
| 12 | **Stale or missing product data** | An order is priced from an old projection; a product is not known yet | Documented policy: reject unknown products, optional `expectedUnitPriceMinor`, prices frozen on the order, version check on updates | 4, 9 |
| 13 | **Compaction removes ProductCreated** | A new consumer never sees "created" | Every product event is a full-snapshot upsert | 9 |
| 14 | **Changing the partition count** | Keys move to other partitions; per-order ordering breaks while orders are in flight | Fixed partition count chosen up front; Phase 3 experiment shows the effect | 3 |
| 15 | **Breaking schema change** | Old messages in the topic (or the DLT) can no longer be parsed after a deploy | Evolution rules, version field, dual-read period, historical fixtures in tests | 2+ |
| 16 | **Lockstep deploy illusion** | The shared contracts package makes it seem that everything deploys at once | Same as 15; services are always deployed and tested individually | all |
| 17 | **Outbox and inbox tables grow forever** | Slow queries, disk use | Cleanup jobs: delete published outbox rows after 7 days, inbox rows after 45 days (longer than topic retention + DLT retention) | 5 |
| 18 | **Outbox relay ordering with several instances** | Two relays publish rows for the same order out of order | One active relay per service (advisory lock), others on standby | 4 |
| 19 | **Native Kafka client install** | pnpm (and newer npm) block install scripts by default. **Confirmed in Phase 2:** with scripts blocked, the package keeps a binary built for another Node version and fails with `NODE_MODULE_VERSION 137 ... requires 147`. Alpine (musl) images may lack prebuilt binaries | Allow-list `@confluentinc/kafka-javascript` for builds in `pnpm-workspace.yaml`; use Debian-slim images. Allowed install verified on Node 26 / Windows; Linux containers in Phase 4 | 3, 4 |
| 19b | **Vulnerable install-time dependency** | The Kafka client's installer uses `tar` 7.5.x, which has published advisories (path traversal through symlinks, denial of service). The fix is in `tar` 8.x, outside the declared `^7` range | It only unpacks the client's own prebuilt binary, downloaded over HTTPS from GitHub releases, at install time. Phase 3 tries a pnpm override to `tar` 8 and keeps it only if the install still works; the outcome is recorded here | 3 |
| 19c | **Git Bash path rewriting on Windows** | `docker compose exec kafka /opt/kafka/bin/...` from Git Bash fails, because Git Bash turns `/opt/...` into `C:/Program Files/Git/opt/...` | `pnpm kafka <tool>` wrapper (`scripts/kafka-cli.mjs`) | 2 |
| 20 | **Partitioner mismatch** | librdkafka and the Java client (Kafka UI, CLI) hash keys differently | Set `partitioner: murmur2_random`; verify in Phase 3 | 3 |
| 21 | **Prisma `latest` is an RC** | An unpinned install pulls Prisma 8 RC | Exact pins; lockfile committed | 2 |
| 22 | **Laptop resources (Windows + Docker Desktop)** | Kafka (3 brokers) + Postgres + observability + 6 services is heavy | Compose profiles: core by default, `brokers3` and `observability` optional; memory limits | 2, 12, 13 |
| 23 | **Windows line endings** | Shell scripts mounted into Linux containers fail with `\r` errors | `.gitattributes` with `*.sh text eol=lf` | 2 |
| 24 | **Trusting forwarded identity** | A service reached directly (bypassing the gateway) trusts a forged `X-Customer-Id` | Services verify the JWT themselves (public key) | 4, 11 |
| 25 | **Rate limit per instance** | Several gateways each allow the full limit | Documented; Redis only if we run several gateways | 11 |
| 26 | **Claiming exactly-once** | False confidence after enabling idempotent producers | We state: at-least-once delivery + idempotent effects. Tests prove each duplicate scenario | all |
| 27 | **Single PostgreSQL server** | A single point of failure for all services locally | Accepted for local learning; noted as different from production | — |
| 28 | **PII in events** | Event logs are kept for days and are hard to erase | Events carry `customerId` only, no email or address. Notification "sends" to the customer ID | 10 |
