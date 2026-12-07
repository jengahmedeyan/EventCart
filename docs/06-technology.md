# 6. Technology choices and trade-offs

## 6.1 Versions

Checked against the npm registry, Docker Hub and nodejs.org on **2026-12-07**. "Published" means
the version exists and is the current stable release. "**Verified**" means we installed it and ran
it together with the rest of the stack (Phases 2 and 3: Node 26.14.0, pnpm 12.26.0, Docker Desktop
29.6.2 on Windows 11). The status column is updated as each phase adds components.

| Component | Version to pin | Status | Notes |
|---|---|---|---|
| Node.js | **26.14.0** (Active LTS "Lithium") | **Verified** | Your machine has 24.22.1, which is now *Maintenance* LTS. Install 26 (e.g. with `fnm` or `nvm-windows`). Docker images will use `node:26.14.0-bookworm-slim`. Runs `.ts` scripts directly (type stripping), used by `pnpm demo:phase2`. |
| pnpm | 12.26.0 | **Verified** | Pinned in `package.json` (`packageManager`). External versions live in the `catalog:` of `pnpm-workspace.yaml`. Your machine has 12.15.0. Node 25+ no longer ships Corepack, so install pnpm with `npm install -g pnpm@12.26.0`. |
| Turborepo (`turbo`) | 2.11.14 | **Verified** | |
| TypeScript | 7.0.2 | **Verified** (build + typecheck, `nodenext`, `erasableSyntaxOnly`) | The fallback to 6.0.3 was not needed. |
| Fastify | 5.12.8 | Published | |
| @fastify/swagger / @fastify/swagger-ui | 9.9.5 / 6.1.5 | Published | |
| @fastify/rate-limit | 11.3.0 | Published | Gateway |
| @fastify/http-proxy | 11.7.2 | Published | Gateway |
| jose | 6.3.0 | Published | Signs dev JWTs (script) and verifies them (gateway + services). EdDSA. |
| Zod | 4.6.7 | **Verified** | |
| Pino | 10.4.0 | **Verified** | |
| @confluentinc/kafka-javascript | 1.11.1 (librdkafka 2.16.0) | **Verified** (Phase 3: producer, consumer groups, manual commits, admin, Node 26 / Windows) | ⚠ Its install script **must be allowed** (`allowBuilds` in `pnpm-workspace.yaml`): it downloads the native binary for the running Node version. Blocked, you get a binary for the wrong Node version (`NODE_MODULE_VERSION 137 ... requires 147`). ⚠ Its installer uses `tar` 7.5.x (high advisories, fixed only in 8.x). An override to `tar` 8 **breaks the install**, so we accept it: see [08-risks.md](08-risks.md) #19b. We use the KafkaJS-style API with librdkafka property names. Not yet tested in Linux containers (Phase 4). |
| Prisma (`prisma`, `@prisma/client`, `@prisma/adapter-pg`) | **7.10.1** | Published | ⚠ npm's `latest` tag currently points to **8.0.0-rc.40**, a release candidate. `pnpm add prisma` would install it. We pin 7.10.1. |
| Vitest | 5.1.2 | **Verified** | Requires Node `^22.12 \|\| ^24 \|\| >=26` (fine) |
| Testcontainers (`testcontainers`, `@testcontainers/postgresql`) | 12.2.2 | `testcontainers` **Verified** (Phase 3) | We do **not** use `@testcontainers/kafka`: it only starts Confluent's `cp-kafka` image. `@eventcart/testing` starts the same `apache/kafka:4.3.2` image as compose with `GenericContainer`. The build scripts of its optional native dependencies (`ssh2`, `cpu-features`, `protobufjs`) are denied; the JavaScript fallbacks work. `@testcontainers/postgresql` arrives in Phase 4. |
| OpenTelemetry (`@opentelemetry/api`, `sdk-node`, `exporter-prometheus`, …) | 1.10.0 / 0.302.0 | Published | Exact set chosen in Phase 12 |
| Apache Kafka (image `apache/kafka`) | 4.3.2 | **Verified** (single KRaft node) | KRaft only (ZooKeeper was removed in 4.0). 4.4.0 appeared in the last few days; we take the mature patch release and revisit in Phase 13. Alpine-based image with bash; CLI tools in `/opt/kafka/bin`. |
| PostgreSQL (image `postgres`) | `18.7-bookworm` | **Verified** | 19.0 is brand new; 18.x is mature and what Prisma 7 targets. Postgres 18 images store data under `/var/lib/postgresql/18/docker`; the volume is mounted on `/var/lib/postgresql`. |
| Kafka UI | `kafbat/kafka-ui:v1.5.1` | **Verified** | ⚠ The original `provectuslabs/kafka-ui` is **no longer maintained**. Kafbat is the maintained fork by the same authors. |
| Consumer lag exporter | `redpandadata/kminion:v2.6.1` | Published, choice to confirm in Phase 12 | ⚠ Lightbend's `kafka-lag-exporter` is archived. KMinion works with any Kafka (not only Redpanda). Alternative: `danielqsj/kafka-exporter`. |
| Jaeger | `jaegertracing/jaeger:2.23.0` | Published | Jaeger v2 accepts OTLP directly |
| Prometheus, Grafana | `prom/prometheus` v3.x, `grafana/grafana` 13.x | Exact tags chosen in Phase 12 | |

How we check during the project: `pnpm outdated`, `npm view <pkg> time engines peerDependencies`,
and a CI-like `pnpm turbo run build test` after every upgrade.

## 6.2 Main choices

| Decision | Chosen | Alternatives | Why / trade-off |
|---|---|---|---|
| Saga style | **Orchestration** (Order Service) | Choreography | The whole order flow is in one state machine you can read and test. Costs: the Order Service knows about every step, and it is a central point that must be highly available. Choreography spreads the logic across services and makes timeouts and compensation harder to see. |
| Kafka client | **@confluentinc/kafka-javascript** | KafkaJS | KafkaJS has had no maintainer since 2023. The Confluent client wraps librdkafka (the C client behind most non-Java clients), is supported, and offers a KafkaJS-style API (`Kafka`, `producer.send`, `consumer.run`). Costs: it is a native addon (prebuilt binaries; pnpm must be allowed to run its install script); some KafkaJS features are not supported; librdkafka config names differ from Java's. |
| Contract format | **JSON + Zod** in `packages/contracts` | Avro/Protobuf + Schema Registry | Readable in Kafka UI, no extra infrastructure, and the same types for producer and consumer. Costs: the broker does not enforce compatibility; we enforce it with fixture tests and the evolution rules. A registry is the better choice when many teams and languages share topics. |
| Outbox publishing | **Polling relay** | CDC (Debezium on the PostgreSQL WAL) | You can see every step in TypeScript. Costs: polling latency (about 100 ms to 1 s) and database load. Debezium has lower latency but is a lot of infrastructure to learn at the same time. |
| Data access | **Prisma 7** + raw SQL where locking matters | Raw `pg`, Kysely, Drizzle | Prisma provides migrations, typed models and interactive transactions. `FOR UPDATE SKIP LOCKED`, the conditional stock update and advisory locks are written as visible `$queryRaw` / `$executeRaw` SQL. That makes the concurrency lessons explicit, rather than hidden in an ORM. |
| Isolation level | READ COMMITTED (the PostgreSQL default) + explicit row locks | SERIALIZABLE | The locks say exactly what is protected. SERIALIZABLE would also be correct, but it fails transactions at commit time, which hides the lesson. |
| Durable deadlines | `deadline_at` column + polling worker | Delayed messages via Kafka retry topics, a scheduler service | Simple, survives restarts, and is safe with several instances (`SKIP LOCKED`). Kafka has no native delayed delivery. |
| HTTP framework | Fastify | Express, NestJS | Fast, built-in schema validation, a good Pino integration, and less magic than NestJS. |
| Rate limiting | In-memory per gateway instance | Redis-backed | With 2 gateway instances, each enforces the limit separately, so the effective limit doubles. Acceptable locally. **Redis is the documented fix** if we ever run several gateways. Not added now. |
| Databases | One PostgreSQL server, one database + one user per service | One server per service | Much lighter on a laptop. The isolation is still enforced by permissions. In production, separate servers would also separate load and failures. |
| Monorepo | pnpm workspaces + Turborepo | Nx, separate repos | Simple and fast, with cached builds. Risk: shared contracts tempt us to deploy everything in lockstep; see the schema-evolution rules. |
| Running TypeScript | **Packages and services are compiled with `tsc` to `dist/`**, and imports resolve to `dist`. Small scripts (`scripts/*.ts`) run directly with Node 26 type stripping. `erasableSyntaxOnly` is on, so all code stays strippable. | Source-level imports with a loader (`tsx`), ts-node | Decided in Phase 2: one build path that works the same in Node, Vitest and Docker. Costs a build step, which Turborepo caches. Whether services use `node --watch` on `dist/` or type stripping in development is decided in Phase 4, together with Prisma's generated client. |
| Tracing | OpenTelemetry SDK; trace context in Kafka headers, captured into the outbox row | Vendor agents | A standard. Kafka spans for the Confluent client probably need manual instrumentation; we check in Phase 12. |

## 6.3 Deliberately not used (until a concrete problem needs it)

Redis, a schema registry, Kafka Streams/ksqlDB, Debezium, Kubernetes, a service mesh, Kafka
transactions (see [03-kafka-topics.md §3.6](03-kafka-topics.md#36-why-we-do-not-use-kafka-transactions)).
