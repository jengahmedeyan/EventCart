# @eventcart/contracts

What services agree on, and nothing else: the message envelope, a Zod schema for every message type
and version, topic and consumer-group names, and Kafka header names. **No business logic.**

```ts
import { OrderCreatedV1, createMessage, parseMessage, toKafkaRecord } from '@eventcart/contracts';

const message = createMessage(OrderCreatedV1, { correlationId, causationId, aggregateId: orderId, producer: 'order-service', data });
const { topic, key, value, headers } = toKafkaRecord(message); // key = aggregateId

const result = parseMessage(value);
if (!result.ok) {
  // result.disposition is 'IGNORE' (unknown type) or 'DEAD_LETTER' (bad JSON, bad schema, unknown version)
}
```

- `fixtures/` holds one example of every message version ever published. **Never edit or delete
  one** while that version can still exist in a topic. A test parses all of them with the current
  schemas, so an incompatible change fails the build.
- Adding a message type: add its definition in `src/messages/`, add it to `MESSAGE_DEFINITIONS`,
  and add a fixture.
- Rules for changing a schema: [docs/03-kafka-topics.md §3.4](../../docs/03-kafka-topics.md#34-schema-evolution).

Tests: `pnpm --filter @eventcart/contracts test:unit`
