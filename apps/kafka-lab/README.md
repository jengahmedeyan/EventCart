# kafka-lab

Hands-on Kafka experiments for Phase 3. The steps, what to look for and the exercises are in
[docs/phases/phase-03.md](../../docs/phases/phase-03.md).

```bash
pnpm infra:up && pnpm build      # once
pnpm lab setup                   # topic lab.orders, 3 partitions
pnpm lab produce                 # 3 numbered messages for each of 6 keys
pnpm lab consume --name w1       # one consumer group member (start more in other terminals)
pnpm lab status                  # members, partitions, lag, duplicates, lost messages
pnpm lab grow --to 4             # add a partition and see keys move
pnpm lab partitioner             # our partitioner vs the Java client's vs librdkafka's default
pnpm lab reset                   # delete lab topics, lab groups and ledgers
```

The lab uses its own topics (`lab.*`) and groups (`lab.*`), so it never touches the EventCart
topics. Node 26 runs the TypeScript files directly, so there is no build step for the lab itself;
`pnpm --filter @eventcart/kafka-lab typecheck` checks the types.

`.lab-state/` holds two ledgers (JSON lines): what was produced and what each group processed.
`pnpm lab status` compares them to find duplicates and lost messages.
