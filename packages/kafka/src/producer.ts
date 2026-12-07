import type { KafkaJS } from '@confluentinc/kafka-javascript';
import { type AnyMessage, toKafkaRecord } from '@eventcart/contracts';
import type { Kafka, Producer } from './client.js';

/**
 * Producer settings for every EventCart producer. Each line is a decision; see
 * docs/03-kafka-topics.md section 3.5 and docs/phases/phase-03.md.
 */
export const PRODUCER_DEFAULTS = {
  // Wait until every in-sync replica has the message (-1 means "all"). With 1 broker this is the
  // same as 1; with 3 brokers and min.insync.replicas=2 it is what makes an ack durable.
  acks: -1,
  // The broker drops duplicates caused by the producer's own retries, and order within a
  // partition survives retries (up to 5 requests in flight). NOT end-to-end exactly-once.
  'enable.idempotence': true,
  // The Java client's partitioner, so a key lands on the same partition whoever produces it.
  // librdkafka's default (consistent_random) would disagree with Kafka UI and the CLI tools.
  partitioner: 'murmur2_random',
  // Wait up to 5 ms to batch messages together: a little latency for much better throughput.
  'linger.ms': 5,
  // A mistyped topic name must fail, not create a topic with default settings.
  'allow.auto.create.topics': false,
} satisfies KafkaJS.ProducerConstructorConfig;

export function createProducer(kafka: Kafka, overrides: KafkaJS.ProducerConstructorConfig = {}): Producer {
  return kafka.producer({ ...PRODUCER_DEFAULTS, ...overrides });
}

export interface PublishResult {
  topic: string;
  partition: number;
  offset: string;
}

/**
 * Publishes one contract message: topic from its definition, key = aggregateId, the envelope as
 * JSON, and the type/version/correlation headers. Resolves once the broker has acknowledged it.
 */
export async function publish(producer: Producer, message: AnyMessage): Promise<PublishResult> {
  const record = toKafkaRecord(message);
  const [metadata] = await producer.send({
    topic: record.topic,
    messages: [{ key: record.key, value: record.value, headers: record.headers }],
  });
  if (!metadata) throw new Error(`no delivery report for ${message.type} ${message.messageId}`);
  return { topic: record.topic, partition: metadata.partition, offset: metadata.baseOffset ?? metadata.offset ?? '-1' };
}
