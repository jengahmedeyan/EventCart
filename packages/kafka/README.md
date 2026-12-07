# @eventcart/kafka

A thin layer over [`@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript)
(librdkafka): EventCart's producer and consumer settings, written down once with a reason for each.
The client's KafkaJS-style API stays visible, with nothing hidden behind a framework.

```ts
import { commitMessage, createConsumer, createKafka, createProducer, publish } from '@eventcart/kafka';

const kafka = createKafka({ brokers: ['localhost:9092'], clientId: 'order-service', logger });

const producer = createProducer(kafka);           // idempotent, acks=all, murmur2 partitioner
await producer.connect();
await publish(producer, message);                 // contract message: topic, key = aggregateId, headers

const consumer = createConsumer(kafka, { groupId: 'order-service.saga' }); // manual commits
await consumer.connect();
await consumer.subscribe({ topics: ['inventory.events'] });
await consumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    await handle(message);                                        // first process...
    await commitMessage(consumer, topic, partition, message.offset); // ...then commit (offset + 1)
  },
});
```

| Export | What it is |
|---|---|
| `PRODUCER_DEFAULTS`, `createProducer` | `acks=-1` (all), `enable.idempotence`, `partitioner=murmur2_random`, `linger.ms=5`, no topic auto-creation |
| `CONSUMER_DEFAULTS`, `createConsumer` | manual commits, `earliest` for new groups, `cooperative-sticky`, 45 s session timeout, an `onRebalance` hook |
| `publish` | sends a contract message (`toKafkaRecord` from `@eventcart/contracts`) and returns partition and offset |
| `commitMessage`, `nextOffset` | commit "up to and including this message" (the committed offset is the *next* one to read) |
| `partitionForKey`, `murmur2` | the Java client's partitioner in TypeScript, to predict where a key goes |
| `readHeaders` | Kafka header Buffers to a `Record<string, string>` |
| `groupLag`, `increasePartitions` | admin helpers for the lab and tests |

What is **not** here yet: the message handler with parsing, inbox and dispositions (Phases 4–5),
retries and dead letters (Phase 8), tracing (Phase 12).

Tests: `pnpm --filter @eventcart/kafka test:unit` and `test:integration` (Docker required).
