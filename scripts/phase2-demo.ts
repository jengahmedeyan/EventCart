// Phase 2 demo: build a message the way a producer will, then parse it the way a consumer will,
// including the four kinds of message a consumer cannot use. No Kafka yet: that is Phase 3.
//
//   pnpm build && pnpm demo:phase2
//
// Node 26 runs this TypeScript file directly (it strips the types; nothing is type-checked).
import { randomUUID } from 'node:crypto';
import { OrderCreatedV1, createMessage, parseMessage, toKafkaRecord } from '@eventcart/contracts';
import { createLogger, runWithCorrelation } from '@eventcart/logger';

const logger = createLogger({ service: 'phase2-demo' });

// In a service, the correlation ID comes from the HTTP request (or from the consumed message).
const correlationId = randomUUID();

runWithCorrelation({ correlationId, causationId: 'demo-request' }, () => {
  const orderId = randomUUID();
  const productId = randomUUID();

  // Producer side: createMessage validates against the schema before anything is published.
  const message = createMessage(OrderCreatedV1, {
    correlationId,
    causationId: 'demo-request',
    aggregateId: orderId,
    producer: 'kafka-lab',
    data: {
      orderId,
      customerId: 'customer-42',
      lines: [{ productId, quantity: 2, unitPrice: { amountMinor: 1250, currency: 'EUR' } }],
      total: { amountMinor: 2500, currency: 'EUR' },
    },
  });
  const record = toKafkaRecord(message);
  logger.info({ topic: record.topic, key: record.key, headers: record.headers }, 'built a Kafka record');

  // Consumer side: one valid value and four that a consumer must handle without crashing.
  const valid = JSON.parse(record.value) as Record<string, unknown>;
  const cases: [string, unknown][] = [
    ['valid message', record.value],
    ['new type from a newer producer', { ...valid, type: 'OrderGiftWrapped' }],
    ['unknown version of a known type', { ...valid, version: 2 }],
    ['data does not match the schema', { ...valid, data: { orderId } }],
    ['not JSON at all', '{oops'],
  ];

  for (const [label, value] of cases) {
    const result = parseMessage(value);
    if (result.ok) {
      logger.info({ case: label, type: result.message.type, messageId: result.message.messageId }, 'parsed');
    } else {
      logger.warn(
        // Zod puts the field path on its own line ("→ at data.customerId"); keep it on one log line.
        { case: label, reason: result.reason, disposition: result.disposition, detail: result.detail.replaceAll('\n', ' ') },
        'cannot use this message',
      );
    }
  }
});
