# EventCart

A small event-driven e-commerce system for learning Apache Kafka, sagas, the transactional outbox
and inbox, and reliable event processing. The design is in [docs/](docs/README.md). Each phase has
a guide in [docs/phases/](docs/phases/).

**Status:** Phase 3 (Kafka fundamentals: the lab, `@eventcart/kafka`, `@eventcart/testing`) is done and waiting for approval.

## Requirements

- Node.js **26.14.0** (see `.nvmrc`)
- pnpm **12.26.0** (`npm install -g pnpm@12.26.0`; the version is also pinned in `package.json`)
- Docker Desktop with at least 6 GB of memory for Docker

## Quick start

```bash
pnpm install
pnpm build
pnpm test:unit

pnpm infra:env       # creates infra/.env with random passwords (once)
pnpm infra:up        # Kafka, PostgreSQL, Kafka UI; waits until healthy (about 1 minute)
pnpm infra:verify    # checks topics and database isolation

pnpm demo:phase2     # builds and parses messages, with correlated JSON logs

pnpm test:integration  # Kafka in Testcontainers (Docker required, about 30 s)
pnpm lab setup         # the Phase 3 Kafka lab: see docs/phases/phase-03.md
```

Kafka UI: <http://localhost:8080>. Kafka from your machine: `localhost:9092`. From containers: `kafka:19092`.
PostgreSQL: `localhost:5432`, with one database and one user per service (passwords in `infra/.env`).

## Layout

```text
apps/       kafka-lab (Phase 3); one folder per service from Phase 4
packages/   contracts, config, logger, kafka, testing (observability comes in Phase 12)
infra/      Docker Compose, Postgres init, Kafka topic script
scripts/    helper scripts
docs/       design, phase guides
```

## Local packages

**Services stay decoupled but consistent** through shared workspace packages:

- **`@eventcart/contracts`** — Single source of truth for all message types, versions and schemas.
  Fixture tests prove backward compatibility; producers and consumers can't drift apart.
- **`@eventcart/logger`** — Correlation ID injection and logging setup. Same behavior everywhere:
  services, scripts, tests. Changes to logging propagate without reimplementation.
- **`@eventcart/config`** — Configuration validation. Fail-fast startup with all problems listed at once,
  no printed values.
- **`@eventcart/kafka`** — The Kafka client with our producer and consumer defaults (idempotent producer,
  `acks=all`, the Java-compatible murmur2 partitioner, manual commits, cooperative rebalancing), `publish`,
  `commitMessage` and consumer lag. Retry and dead-letter handling are added in Phase 8.
- **`@eventcart/testing`** — A real Kafka broker in Testcontainers (the same image as compose), `waitFor`
  and `uniqueName` for integration tests.

## Commands

| Command | What it does |
|---|---|
| `pnpm build` | Compile every package (Turborepo, cached) |
| `pnpm typecheck` | Type-check sources and tests |
| `pnpm test:unit` | Unit tests |
| `pnpm test:integration` | Integration tests (Testcontainers; Docker required) |
| `pnpm test:e2e` | End-to-end tests (from Phase 7) |
| `pnpm infra:up` / `infra:down` | Start / stop the infrastructure (data is kept) |
| `pnpm infra:reset` | Stop and **delete all data** |
| `pnpm infra:logs` | Follow container logs |
| `pnpm infra:verify` | Check topics and database permissions |
| `pnpm kafka <tool> [args]` | Run a Kafka CLI tool in the broker container, e.g. `pnpm kafka topics --list` |
| `pnpm lab <command>` | The Phase 3 Kafka lab (`setup`, `produce`, `consume`, `status`, `grow`, `partitioner`, `reset`) |
