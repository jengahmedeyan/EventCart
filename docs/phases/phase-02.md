# Phase 2: monorepo, infrastructure, contracts, logging

**What you can run at the end:** `pnpm build`, `pnpm test:unit` (51 tests), `pnpm infra:up` (Kafka,
PostgreSQL, Kafka UI), `pnpm infra:verify` (18 checks) and `pnpm demo:phase2`.

Tested on 2026-12-07 with Node 26.14.0, pnpm 12.26.0 and Docker Desktop 29.6.2 on Windows 11.

## 1. Concepts and trade-offs

**Monorepo with a version catalog.** `pnpm-workspace.yaml` lists every external version once, in
the `catalog:` section, and packages refer to it with `"catalog:"`. That gives one place to pin
exact versions and no drift between services. Workspace packages depend on each other with
`"workspace:*"`.

**Packages are compiled to `dist/`.** Services import compiled JavaScript, not TypeScript source.
That is one more build step (Turborepo runs it and caches it: `dependsOn: ["^build"]`), but it
works the same in Node, Vitest and Docker, with no special loaders.

**Contracts as code.** Every message type and version is a Zod schema in `@eventcart/contracts`.
Producers validate when they *create* a message (`createMessage`). Consumers validate when they
*receive* one (`parseMessage`). `parseMessage` never throws. It returns a value that forces the
consumer to decide:

| Outcome | Disposition | Why |
|---|---|---|
| valid | process it | |
| `UNKNOWN_TYPE` | IGNORE (log the reason) | A newer producer added a type this consumer does not need |
| `UNKNOWN_VERSION`, `INVALID_DATA`, `INVALID_ENVELOPE`, `INVALID_JSON` | DEAD_LETTER | Retrying cannot fix it, so it needs a person or a code upgrade |

Unknown *fields* are stripped, not rejected (the "tolerant reader"). This is what makes adding an
optional field backward compatible.

**Correlation IDs without passing them around.** `runWithCorrelation(ctx, fn)` stores the context in
Node's `AsyncLocalStorage`. The logger's `mixin` adds it to every line written inside `fn`, even
after `await`. In Phase 4 the HTTP layer and the Kafka consumer will start each request or message
inside `runWithCorrelation`.

**Fail fast on configuration.** `loadConfig` validates `process.env` at startup and lists *all*
problems at once, without printing values.

**Database ownership enforced by PostgreSQL.** Each service gets its own role and its own database,
and `CONNECT` is revoked from `PUBLIC`. `order_service` cannot even *connect* to `inventory_db`.
`pnpm infra:verify` proves it.

### Kafka concepts introduced in this phase

#### Topics, partitions and replication settings

- **Problem it solves:** a topic is a named, append-only log. Partitions split it so that several
  consumers can share the work, and replication copies each partition to several brokers so that
  a broker failure loses nothing.
- **Producer:** picks the partition from the message key (`hash(key) % partitions`). We always use
  the `aggregateId` (the orderId or productId) as the key, so every message about one order lands
  in the same partition, in order.
- **Broker:** stores each partition as log segments and applies the topic's settings
  (`cleanup.policy`, `retention.ms`, `min.insync.replicas`).
- **Consumer:** reads partitions in offset order. *(Consumers, offsets, crashes and duplicates are
  the subject of Phase 3.)*
- **Ordering:** guaranteed only inside one partition. 3 partitions means 3 independent orderings.
- **Inspect:** Kafka UI → Topics → `orders.events` → Settings, or
  `pnpm kafka topics --describe --topic orders.events`

We create topics with a script (`infra/kafka/create-topics.sh`) and turned
`auto.create.topics.enable` off. A mistyped topic name now fails loudly instead of silently
creating a topic with default settings.

#### Compaction (`products.events`)

With `cleanup.policy=compact`, the broker eventually keeps only the **latest** message per key
(older segments are cleaned; the active segment is never compacted, and `min.compaction.lag.ms`
keeps the last hour untouched). It suits product snapshots and nothing else in this system; see
[03-kafka-topics.md §3.1](../03-kafka-topics.md#when-compaction-is-appropriate).
*Inspect:* `pnpm kafka configs --describe --entity-type topics --entity-name products.events`.

#### Listeners: why there are two addresses

A client first contacts any broker (the *bootstrap* address). The broker then answers with the
address the client must use from then on: the **advertised listener**. A container can reach the
broker at `kafka:19092` but your laptop cannot, and the reverse is true for `localhost:9092`. So the
broker has two listeners, and each one advertises an address its clients can reach:

| Listener | Advertised as | Used by |
|---|---|---|
| `INTERNAL` | `kafka:19092` | other containers (Kafka UI, kafka-init, later the services) |
| `EXTERNAL` | `localhost:9092` | programs on your machine (Phase 3 lab, tests) |
| `CONTROLLER` | not advertised | KRaft controller traffic |

Without this, you get the classic error: the client connects to `localhost:9092`, is told to use
`kafka:19092`, and then fails with "Name or service not known".

## 2. Files

```text
package.json, pnpm-workspace.yaml, turbo.json, tsconfig.base.json, .nvmrc,
.gitignore, .gitattributes, .editorconfig, README.md
packages/contracts/   src/{envelope,primitives,topics,registry,index}.ts, src/messages/*.ts,
                      fixtures/*.v1.json (20), test/unit/*.test.ts (4), turbo.json, README.md
packages/logger/      src/index.ts, test/unit/logger.test.ts, README.md
packages/config/      src/index.ts, test/unit/config.test.ts, README.md
infra/compose.yaml, infra/.env.example
infra/kafka/create-topics.sh
infra/postgres/init/01-create-service-databases.sh
scripts/init-env.mjs, scripts/verify-infra.mjs, scripts/kafka-cli.mjs, scripts/phase2-demo.ts
.markdownlint.json
```

Deferred, as planned: `packages/kafka` and `packages/testing` (Phase 3), `packages/observability`
(Phase 12), the 3-broker Compose profile (Phase 13).

## 3. The important parts

- **`registry.ts` → `MESSAGE_DEFINITIONS`**: the list of every message version that has ever existed.
  `AnyMessage` is the union of all of them. After `if (message.type === 'PaymentCompleted')`,
  TypeScript knows the exact shape of `message.data`.
- **`defineVersionedMessage`** is used only for product events: their envelope *requires*
  `aggregateVersion`. For all other messages the field does not exist, exactly as designed.
- **`fixtures.test.ts`**: every fixture must still parse. Change a schema incompatibly and this test
  fails. Exercise 1 shows it.
- **`topics.test.ts`** reads `create-topics.sh` and checks that every topic name from the contracts
  is created there, so the script and the code cannot drift apart.
- **`create-topics.sh`** creates topics with `--if-not-exists`, then *always* applies the settings
  with `kafka-configs.sh --alter`, because `--if-not-exists` silently ignores `--config` for a
  topic that already exists. It never changes partition counts.
- **Postgres init** runs only when the data volume is empty. `REVOKE CONNECT ... FROM PUBLIC` is
  the line that enforces database ownership.

## 4. Commands

Setup (once):

```bash
pnpm install
pnpm infra:env          # writes infra/.env with random passwords (git-ignored)
```

Build and test:

```bash
pnpm build
pnpm typecheck
pnpm test:unit                                   # all packages
pnpm --filter @eventcart/contracts test:unit     # one package
```

Infrastructure:

```bash
pnpm infra:up           # about 50 s on a warm machine; kafka-init creates 24 topics
pnpm infra:verify       # expect "18/18 checks passed"
pnpm demo:phase2
```

Look around:

- Kafka UI: <http://localhost:8080> → Topics. You should see 24 topics.
- Kafka CLI tools through a wrapper that adds `--bootstrap-server` and prints the real command:
  `pnpm kafka topics --list`, `pnpm kafka topics --describe --topic orders.events`,
  `pnpm kafka configs --describe --entity-type topics --entity-name products.events`.
  (Calling `docker compose exec kafka /opt/kafka/bin/...` directly from Git Bash fails, because
  Git Bash rewrites `/opt/...` into a Windows path. The wrapper avoids that in every shell.)
- Connect to a service database:
  `docker compose --env-file infra/.env -f infra/compose.yaml exec postgres psql -U postgres -c '\l'`

Stop: `pnpm infra:down` (keeps data) or `pnpm infra:reset` (deletes data).

## 5. Likely errors

| Symptom | Cause | Fix |
|---|---|---|
| `required variable POSTGRES_SUPERUSER_PASSWORD is missing a value: run "pnpm infra:env"` | No `infra/.env` | `pnpm infra:env` |
| `password authentication failed for user "order_service"` after changing `infra/.env` | The init script runs only on an empty volume; the old passwords are still in the database | `pnpm infra:reset` then `pnpm infra:up` (deletes data) |
| `Bind for 0.0.0.0:5432 failed: port is already allocated` | Something else uses the port | Change `POSTGRES_HOST_PORT` (or the Kafka/UI port) in `infra/.env` |
| `/bin/bash^M: bad interpreter` or `$'\r': command not found` in kafka-init or postgres logs | The script was saved with Windows line endings | `.gitattributes` prevents it for files from git. If you edited a script, convert it to LF in your editor |
| `kafka-init` exits with code 1 | Usually Kafka not ready or a typo in a setting | `docker compose ... logs kafka-init` |
| `Cannot find module '@eventcart/contracts'` or `dist/index.js` missing | Packages not built | `pnpm build` |
| `pnpm demo:phase2` fails on Node < 23.6 | Older Node cannot run `.ts` files directly | Use Node 26 (`.nvmrc`) |
| Kafka container restarts with `OutOfMemoryError` | Docker Desktop memory too small | Give Docker at least 6 GB (Settings → Resources) |
| `ERR_PNPM_BAD_PM_VERSION` or pnpm downloads another version | `packageManager` pins pnpm 12.26.0 | `npm install -g pnpm@12.26.0` |
| `Cannot find module 'C:\Program Files\nodejs\node_modules\corepack\dist\pnpm.js'` after upgrading to Node 26 | `corepack enable` on an older Node left `pnpm`/`pnpx` launchers in the Node folder. Node 25+ no longer ships Corepack, but the launchers stay, and that folder comes first in PATH | As Administrator, delete `pnpm`, `pnpm.cmd`, `pnpm.ps1`, `pnpx`, `pnpx.cmd`, `pnpx.ps1` from `C:\Program Files\nodejs`, then `npm install -g pnpm@12.26.0`. Check with `(Get-Command pnpm).Source` in a new terminal |
| `...\AppData\Local\pnpm\bin\..\global\...\pnpm" is not recognized` | A pnpm launcher in `PNPM_HOME\bin` points to a pnpm version that was removed | Delete the `pn`, `pnpm`, `pnpx` and `pnx` launchers (and their `.cmd` files) in `%LOCALAPPDATA%\pnpm\bin`, or repair them with `pnpm self-update 12.26.0` |

## 6. Exercises

**1. Break backward compatibility on purpose.** In
`packages/contracts/src/messages/orders.ts`, add a *required* field to `OrderCreatedV1`'s data:
`giftMessage: z.string()`. Run `pnpm --filter @eventcart/contracts test:unit`. The historical
fixture `OrderCreated.v1.json` no longer parses: a consumer with this schema would dead-letter
every OrderCreated already in the topic. Change it to `giftMessage: z.string().optional()` and run
the tests again. Which consumers would *not* notice the new field at all, and why?

**2. Break database isolation, then let the check catch it.**

```bash
docker compose --env-file infra/.env -f infra/compose.yaml exec postgres \
  psql -U postgres -c 'GRANT CONNECT ON DATABASE inventory_db TO order_service;'
pnpm infra:verify      # one check fails: order_service can now reach inventory_db
docker compose --env-file infra/.env -f infra/compose.yaml exec postgres \
  psql -U postgres -c 'REVOKE CONNECT ON DATABASE inventory_db FROM order_service;'
pnpm infra:verify      # all green again
```

**3. Keys decide partitions.** Use a scratch topic, so the real topics stay clean. Produce three
messages with one key and two with another, then read them back with their partition numbers:

```bash
pnpm kafka topics --create --topic lab.keys --partitions 3 --replication-factor 1
# Type these lines (key:value), then Ctrl+D (Git Bash) or Ctrl+Z Enter (PowerShell):
#   order-A:first  order-A:second  order-B:hello  order-A:third  order-B:again
pnpm kafka console-producer --topic lab.keys --reader-property parse.key=true --reader-property key.separator=:
pnpm kafka console-consumer --topic lab.keys --from-beginning --timeout-ms 5000 \
  --formatter-property print.key=true --formatter-property print.partition=true --formatter-property print.offset=true
```

Expected (partition numbers may differ):

```text
Partition:2  Offset:0  order-A  first
Partition:2  Offset:1  order-A  second
Partition:2  Offset:2  order-A  third
Partition:0  Offset:0  order-B  hello
Partition:0  Offset:1  order-B  again
```

The consumer ends with a `TimeoutException` stack trace: that is just `--timeout-ms` stopping it.

Every `order-A` message is in the same partition, in the order sent, with its own offsets. Each
partition counts offsets from 0. The output is grouped by partition, not in sending order: why? Is
`order-B` ever in the same partition as `order-A`? (It can be: there are only 3 partitions.) These
values are not valid envelopes: what would `parseMessage` say about them, and what should a
consumer do?

**4. Partitions only grow.** Try to reduce `lab.keys` to 2 partitions:
`pnpm kafka topics --alter --topic lab.keys --partitions 2`. Read the error ("2 would not be an
increase"). Then think about what *increasing* to 4 would do to the `order-A` messages (Phase 3
shows it). Clean up: `pnpm kafka topics --delete --topic lab.keys`.
