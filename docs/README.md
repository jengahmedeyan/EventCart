# EventCart documentation

EventCart is a small event-driven e-commerce system that we are building to learn Apache Kafka,
asynchronous communication, eventual consistency and reliable event processing.

| Document | Contents |
|---|---|
| [01-architecture.md](01-architecture.md) | High-level architecture, services, database ownership, transaction boundaries, API, product-price policy, directory structure |
| [02-message-flows.md](02-message-flows.md) | Sequence diagrams for the success path and every failure path |
| [03-kafka-topics.md](03-kafka-topics.md) | Topics, keys, partitions, retention, compaction, consumer groups, retry and dead-letter topics, envelope, schema evolution, ordering |
| [04-order-saga.md](04-order-saga.md) | Order saga states, sub-states, deadlines and the full transition table |
| [05-payment-state-machine.md](05-payment-state-machine.md) | Payment states, the simulated provider ledger and the full transition table |
| [06-technology.md](06-technology.md) | Technology choices, pinned versions, verification status and trade-offs |
| [07-roadmap.md](07-roadmap.md) | The 13 phases and what you can run at the end of each |
| [08-risks.md](08-risks.md) | Architectural risks and how we handle them |
| [phases/](phases/) | One guide per phase: concepts, commands, likely errors, exercises |

Status: **Phase 3 (Kafka fundamentals) done, waiting for approval.** Phase 2 was approved.
Guides: [phases/phase-02.md](phases/phase-02.md), [phases/phase-03.md](phases/phase-03.md).

Rules we keep throughout:

- Clear beats clever.
- Each service owns its data. No service reads another service's database.
- We never claim exactly-once end-to-end processing. Kafka delivers **at least once**. We get
  **one business effect per message** from idempotent consumers (inbox), the transactional outbox and
  business-level uniqueness constraints.
- No message is silently discarded. A message we ignore on purpose is logged with the reason.
