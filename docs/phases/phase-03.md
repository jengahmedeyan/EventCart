# Phase 3: Kafka fundamentals

**What you can run at the end:** `pnpm lab <command>` (a hands-on lab against the compose broker),
`pnpm test:unit` (65 tests), `pnpm test:integration` (9 tests against a Kafka broker in
Testcontainers, about 30 s).

Tested on 2026-12-07 with Node 26.14.0, pnpm 12.26.0 and Docker Desktop 29.6.2 on Windows 11.

## 1. Concepts and trade-offs

Every concept below can be seen in the lab (section 4) and is checked by an integration test.

### Keys, partitions and the partitioner

- **Problem it solves:** a topic has several partitions so that several consumers can share the
  work. The producer must decide which partition each message goes to, and messages that must stay
  in order (everything about one order) must always go to the same one.
- **Producer:** `partition = toPositive(murmur2(key)) % partitionCount`. Same key, same partition,
  as long as the partition count does not change.
- **The trap:** that formula is the *Java* client's. librdkafka's default partitioner is
  `consistent_random` (CRC32), which puts many keys elsewhere. In the lab it disagreed with Java
  for 5 of 10 keys. A message for `order-A` produced from Kafka UI or the CLI would land on a
  different partition than one produced by our services, and per-order ordering would be gone.
  We set `partitioner: 'murmur2_random'` in `PRODUCER_DEFAULTS`, and `partitionForKey` (a
  TypeScript port of Java's murmur2) lets us predict and check.
- **Ordering:** only within one partition. Different keys on the same partition are ordered
  relative to each other too, but nothing may depend on that.
- **Inspect:** `pnpm lab partitioner`, `pnpm lab produce`.

### Consumer groups and rebalancing

- **Problem it solves:** several instances of one service share a topic's partitions, and when an
  instance appears or disappears, its share moves to the others without anyone configuring it.
- **Broker:** one broker is the *group coordinator* for each group. It tracks the members and
  their heartbeats, and runs a **rebalance** when membership changes: it decides which member
  owns which partitions. Each partition belongs to exactly one member of a group at a time.
- **Consumer:** the partition count is the maximum useful number of instances. With 3 partitions,
  a 4th instance gets nothing and sits idle (a hot standby, at best).
- **Eager vs cooperative:** with the *eager* assignors (`range`, `roundrobin`) every member gives
  up **all** partitions at each rebalance and then gets a new set, so the whole group stops for a
  moment. With **`cooperative-sticky`** (our choice) members keep what they have, and only the
  partitions that actually move are revoked. In the lab, when w2 joins, w1 loses only `p0` and
  keeps processing `p1` and `p2`.
- **Leaving cleanly vs crashing:** a member that disconnects properly sends "LeaveGroup", and the
  rebalance happens at once. A member that crashes just stops heartbeating, and the coordinator
  waits **`session.timeout.ms`** (45 s by default, 10 s in the lab) before it gives the partitions
  away. During that time nobody reads those partitions, and their lag grows.
- **Stuck members:** if a handler does not return within **`max.poll.interval.ms`** (5 min), the
  member is considered stuck and removed, and its messages are delivered to someone else (while it
  may still be working on them). That is why long blocking retries are dangerous (Phase 8).
- **Inspect:** `pnpm lab status` (members, partitions, lag), Kafka UI → Consumers.

### Offsets and commits

- **Problem it solves:** after a restart or a rebalance, a consumer must know where to continue.
- **Broker:** stores one **committed offset** per group and partition (in the internal topic
  `__consumer_offsets`). It means "**the next message to read**", not "the last one processed".
  After processing offset 41 you commit 42 (`nextOffset`). Committing 41 would deliver message 41
  again after every restart.
- **Consumer:** auto-commit commits on a timer, whether processing finished or not, so we turned
  it off (`enable.auto.commit: false`) and commit explicitly. **Where** you commit decides what a
  crash does:

| Order in the handler | Crash between the two steps | Delivery guarantee |
|---|---|---|
| process, then commit (**ours**) | the message is processed **again** by the next owner | at-least-once: duplicates possible |
| commit, then process | the message is **never** processed | at-most-once: loss possible |
| never commit | everything is processed again from the start | replay |

  Kafka itself cannot make "process" and "commit" one atomic step when processing writes to a
  database. We choose at-least-once, because a duplicate can be detected and a lost message
  cannot. Phase 5 makes duplicates harmless with an inbox table (the lab's `processed.jsonl`
  ledger is a primitive version of it). **This is not exactly-once**, and nothing in this project
  will be.
- **Inspect:** `pnpm lab status` (committed offset, end offset, lag per partition), or
  `pnpm kafka consumer-groups --describe --group lab.workers`.

### Producer guarantees

| Setting | What it gives | What it does **not** give |
|---|---|---|
| `acks: -1` (all) | the broker confirms only once every in-sync replica has the message | durability with 1 broker (that is Phase 13's 3-broker setup) |
| `enable.idempotence: true` | no duplicates from the producer's **own** retries; order kept within a partition across retries | protection against your code sending twice, or a crash before the send was confirmed (Phase 4's outbox) |
| `linger.ms: 5` | batching: much better throughput for 5 ms of latency | |

### Growing a topic

Partitions can be added, never removed. Adding one changes `% partitionCount`, so most keys map to
a different partition from then on (in the lab, all 6 keys moved from 3 to 4 partitions; on
average about 3 in 4 do). Messages already written stay where they are. An order with messages in
flight then has history in two partitions, which two consumers may process in either order.
Producers and consumers notice the new partition at their next metadata refresh (5 minutes by
default, 5 seconds in the lab). Our topics have a fixed count chosen up front, and
`create-topics.sh` never changes it.

### Decisions made in this phase

- **Client configuration.** We use the client's KafkaJS-style API (`producer.send`,
  `consumer.run`) with **librdkafka property names** (`'enable.idempotence'`, not `idempotent`),
  so every setting can be looked up in librdkafka's
  [CONFIGURATION.md](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md).
  The connection settings sit in the client's `kafkaJS` block, because that is the only place that
  accepts a custom logger (ours sends the client's log lines to Pino). That block also switches
  some defaults, so `PRODUCER_DEFAULTS` and `CONSUMER_DEFAULTS` set every value we rely on.
- **A handler that throws.** The client then seeks back and delivers the **same message to the
  same consumer again**, immediately, forever. Our handlers must not throw for a message that
  will never succeed: Phase 5 classifies errors, Phase 8 adds bounded retries and dead letters.
- **Testcontainers without `@testcontainers/kafka`.** That module only starts Confluent's
  `cp-kafka` image. `@eventcart/testing` starts the same `apache/kafka:4.3.2` image as compose, so
  tests and development use the same broker.
- **`tar` advisories accepted.** A pnpm override to `tar` 8 breaks the client's install
  (`node-pre-gyp` uses an API that `tar` 8 removed). Reasoning in
  [08-risks.md](../08-risks.md) #19b. `pnpm audit` keeps reporting it, on purpose: hiding it
  would hide the next advisory too.

## 2. Files

```text
packages/kafka/        src/{client,producer,consumer,admin,partitioner,headers,index}.ts
                       test/unit/{partitioner,helpers}.test.ts
                       test/integration/{producer,consumer}.test.ts, test/integration/support.ts
packages/testing/      src/{kafka-container,wait,index}.ts
apps/kafka-lab/        src/cli.ts, src/lab.ts,
                       src/commands/{setup,produce,consume,status,grow,partitioner,reset}.ts
pnpm-workspace.yaml    catalog entries, allowBuilds, the tar decision
package.json           "lab" script
```

Changed: `README.md`, `.gitignore` (`.lab-state/`), `docs/03-kafka-topics.md` (partitioner
verified), `docs/06-technology.md` (versions verified), `docs/08-risks.md` (#14, #19b, #19d, #20).

## 3. The important parts

- **`producer.ts` → `PRODUCER_DEFAULTS`** and **`consumer.ts` → `CONSUMER_DEFAULTS`**: every line
  has its reason next to it. Services in later phases create clients only through these.
- **`consumer.ts` → `commitMessage` / `nextOffset`**: the "+1" lives in exactly one place. Offsets
  are 64-bit, so the arithmetic uses `BigInt`.
- **`consumer.ts` → `onRebalance`**: the client calls `rebalance_cb` with librdkafka codes (-175
  assign, -174 revoke); we turn them into `{ type, partitions, lost }`. The client still applies
  the assignment itself; we only observe it.
- **`partitioner.ts`**: a direct port of Java's `Utils.murmur2`. `Math.imul` is what makes 32-bit
  multiplication wrap around like Java's `int`. The unit test uses the expected values from
  Apache Kafka's own test, and the integration test compares with the real Java console producer.
- **`kafka-container.ts`**: the advertised listener must contain the host port Docker picks, which
  is only known after the container starts. So the container first runs a loop that waits for a
  start script, and we copy the script in once the port is known.
- **`consume.ts`**: `crash()` calls `process.exit(1)`: no commit, no LeaveGroup, exactly like a
  killed process. The ledger is written with `appendFileSync`, so the line is on disk before the
  crash.
- **`consumer.test.ts`**: the three crash tests are the core of this phase. They "crash" by
  disconnecting without committing, which looks the same to the broker as far as offsets go.

## 4. Commands

Setup and tests:

```bash
pnpm install          # downloads the native Kafka client for your Node version
pnpm build
pnpm test:unit        # 65 tests
pnpm test:integration # 9 tests, starts 2 brokers in Docker, about 30 s
pnpm --filter @eventcart/kafka test:integration   # just the Kafka package
```

### The lab

Needs the compose stack (`pnpm infra:up`) and built packages. Use **several terminals**: the point
is to watch consumers react to each other. Timestamps and partition numbers will differ.

**Step 1: keys and partitions.**

```bash
pnpm lab setup
pnpm lab partitioner
pnpm lab produce --count 2
```

```text
key          murmur2 formula  our producer  Java CLI         librdkafka default
order-A      p2               p2            p2        agree  p1  <- would differ
order-B      p0               p0            p0        agree  p0
...
sent order-A#1    key=order-A  -> p2 offset 0
sent order-B#1    key=order-B  -> p0 offset 0
sent order-C#1    key=order-C  -> p0 offset 1
```

`order-B` and `order-C` share partition 0 (only 3 partitions), and each partition counts its own
offsets.

**Step 2: a consumer group with 1, 2, 3, 4 instances.** Start `pnpm lab consume --name w1` in
terminal 1, then `w2`, `w3`, `w4` in terminals 2–4, one at a time. Run `pnpm lab status` between
them.

```text
[w1] rebalance: assigned p0 p1 p2      now owns p0 p1 p2
[w1] p2 offset 0    order-A#1    processed
...
[w1] rebalance: revoked p0             now owns p1 p2      <- w2 joined; w1 keeps p1 and p2
[w2] rebalance: assigned p0            now owns p0
...
[w4] rebalance: no change              now owns (none)     <- 3 partitions, 4 members
```

Then run `pnpm lab produce --count 3 --delay-ms 300` in a 5th terminal and watch each member
process only its own partitions.

**Step 3: crash vs clean leave.** Press **Ctrl+C** in w2's terminal: its partition moves at once.
Now **close w3's terminal window** (or end its `node` process in Task Manager): nothing happens for
about 10 s (the lab's `session.timeout.ms`), then the partition moves. Produce during those 10 s
and `pnpm lab status` shows the lag growing.

**Step 4: commit after processing, crash in between: a duplicate.** Stop all consumers, then:

```bash
pnpm lab reset && pnpm lab setup && pnpm lab produce --count 2
pnpm lab consume --name c1 --crash-after 3     # crashes on its 3rd message
pnpm lab consume --name c2                     # waits ~10 s for c1's session to expire
```

```text
[c1] p1 offset 0    order-D#1    processed
[c1] CRASH: processed order-D#1 but never committed it
[c2] rebalance: assigned p0 p1 p2      now owns p0 p1 p2
[c2] p1 offset 0    order-D#1    processed   <-- DUPLICATE (already processed by c1)
```

`pnpm lab status` → `Processed more than once: order-D#1 (by c1, c2)`.

**Step 5: commit before processing, crash in between: a lost message.** Stop c2 (Ctrl+C), then use
a new group so it starts from the beginning:

```bash
pnpm lab consume --name d1 --group lab.at-most-once --commit before --crash-after 3
pnpm lab consume --name d2 --group lab.at-most-once --commit before
pnpm lab status --group lab.at-most-once
```

```text
[d1] CRASH: committed order-D#1 but never processed it
Never processed although the group has NO lag: order-D#1. These messages are LOST for this group.
```

**Step 6: growing the topic.** Keep one consumer running and run `pnpm lab grow --to 4`, then
`pnpm lab produce --count 1`. The table shows which keys move; within 5 s the consumer logs
`assigned p3`, and new messages for moved keys arrive on their new partition. Try
`pnpm lab grow --to 2`: Kafka refuses.

Clean up with `pnpm lab reset` (stop the consumers first).

## 5. Likely errors

| Symptom | Cause | Fix |
|---|---|---|
| `Could not locate the bindings file` or `NODE_MODULE_VERSION 137 ... requires 147` | The client's native binary is missing or was built for another Node version (install script blocked, or Node switched after install) | `pnpm rebuild @confluentinc/kafka-javascript`; if that says "up to date" but still fails, `pnpm install --force` |
| `Cannot find module '.../packages/kafka/dist/index.js'` | Packages not built | `pnpm build` |
| `error: Topic lab.orders does not exist` | Lab not set up | `pnpm lab setup` |
| A new consumer joins but gets no partitions for ~10 s | A crashed member is still in the group until its session times out | Wait; this is step 3's lesson. A clean Ctrl+C avoids it |
| `Could not delete groups ... Stop all "pnpm lab consume" processes first` | A group with live members cannot be deleted | Stop the consumers, wait 10 s if one crashed, then `pnpm lab reset` |
| Warning `Failed to acquire idempotence PID ... Coordinator load in progress: retrying` | A brand-new broker (tests) is still loading its transaction coordinator | Nothing: the producer retries and succeeds |
| Warning `partition count changed from 3 to 4` | You ran `pnpm lab grow` | Expected |
| `Could not find a working container runtime strategy` in integration tests | Docker Desktop is not running | Start Docker Desktop |
| `recursive_turbo_invocations` on `pnpm build` | `pnpm-workspace.yaml` was saved with a UTF-8 BOM (Windows PowerShell 5.1 `Set-Content -Encoding utf8` does that) | Save it as UTF-8 without BOM ([08-risks.md](../08-risks.md) #19d) |
| `pnpm audit` reports high `tar` advisories | Known and accepted | See [08-risks.md](../08-risks.md) #19b |
| `ERR_PNPM_IGNORED_BUILDS` naming a new package | A new dependency wants to run an install script | Decide explicitly in `allowBuilds` (`true` or `false`) in `pnpm-workspace.yaml` |

## 6. Exercises

**1. Break the partitioner on purpose.** In `packages/kafka/src/producer.ts`, change
`partitioner: 'murmur2_random'` to `'consistent_random'` and run
`pnpm --filter @eventcart/kafka test:integration`. Four producer tests fail. One is the comparison
with the Java CLI. Why does the `publish` test fail too, although it never mentions the
partitioner? Which EventCart consumer would be affected in production if the order service and
an admin tool (using the Java client) both produced to `inventory.commands`? Restore the line.

**2. Off by one.** In `packages/kafka/src/consumer.ts`, make `commitMessage` commit `offset`
instead of `nextOffset(offset)`. Run the integration tests: both crash tests fail, with a committed
offset one lower than expected. Then `pnpm build`, start `pnpm lab consume --name w1`, let it
process everything, stop it with Ctrl+C and start it again. Which messages are processed again,
and why exactly one per partition? Restore the line.

**3. How long does a crash cost?** Run w1 and w2, and `pnpm lab produce --count 20 --delay-ms 500`
in a third terminal. Close w2's window mid-way. Using the timestamps, how long were w2's
partitions unprocessed? Which setting decides that, and what would happen with
`session.timeout.ms` at 2 s on a busy machine with long garbage-collection pauses?

**4. Growing breaks ordering.** Suppose `orders.events` grew from 3 to 4 partitions while
`OrderCreated` for an order was in partition 1 and its `OrderConfirmed` (sent after the change)
landed in partition 3. Use `partitionForKey` to find an order id where this happens. The
notification service has two instances, one per partition. What can a customer receive first?
Which of our existing rules prevents this in EventCart?
