import { createLogger } from '@eventcart/logger';
import { type StartedKafka, startKafka, uniqueName, waitFor } from '@eventcart/testing';
import { afterAll, beforeAll } from 'vitest';
import { type Admin, type Consumer, type Kafka, type RebalanceEvent, createConsumer, createKafka } from '../../src/index.js';

export interface ReceivedMessage {
  key: string;
  value: string;
  partition: number;
  offset: string;
}

/** One broker per test file, started once. Every test uses its own topics and groups. */
export function useKafka() {
  const context = {} as { broker: StartedKafka; kafka: Kafka; admin: Admin };
  const cleanup: (() => Promise<void>)[] = [];

  beforeAll(async () => {
    context.broker = await startKafka();
    context.kafka = createKafka({
      brokers: context.broker.brokers,
      clientId: 'integration-test',
      logger: createLogger({ service: 'kafka-integration-test', level: 'warn' }),
    });
    context.admin = context.kafka.admin();
    await context.admin.connect();
  });

  afterAll(async () => {
    for (const close of cleanup.reverse()) await close().catch(() => {});
    await context.admin?.disconnect();
    await context.broker?.stop();
  });

  return {
    get broker() {
      return context.broker;
    },
    get kafka() {
      return context.kafka;
    },
    get admin() {
      return context.admin;
    },
    /** Registers something to close at the end of the file, even if a test fails half-way. */
    closeLater(close: () => Promise<void>) {
      cleanup.push(close);
    },
    async createTopic(prefix: string, partitions: number): Promise<string> {
      const topic = uniqueName(prefix);
      await context.admin.createTopics({ topics: [{ topic, numPartitions: partitions, replicationFactor: 1 }] });
      return topic;
    },
  };
}

export interface TrackedConsumer {
  consumer: Consumer;
  /** Partitions currently assigned to this instance, kept up to date from rebalance events. */
  assigned: Set<number>;
  events: RebalanceEvent[];
}

/** A consumer that remembers its current assignment, so tests can wait for a rebalance to finish. */
export function trackedConsumer(kafka: Kafka, groupId: string): TrackedConsumer {
  const assigned = new Set<number>();
  const events: RebalanceEvent[] = [];
  const consumer = createConsumer(kafka, {
    groupId,
    // The broker's minimum; a crashed instance is detected after 6 s instead of 45 s.
    overrides: { 'session.timeout.ms': 6_000, 'heartbeat.interval.ms': 1_000 },
    onRebalance: (event) => {
      events.push(event);
      for (const { partition } of event.partitions) {
        if (event.type === 'assigned') assigned.add(partition);
        else assigned.delete(partition);
      }
    },
  });
  return { consumer, assigned, events };
}

export function toReceived(partition: number, message: { key: Buffer | null; value: Buffer | null; offset: string }): ReceivedMessage {
  return {
    key: message.key?.toString() ?? '',
    value: message.value?.toString() ?? '',
    partition,
    offset: message.offset,
  };
}

/** Reads a whole topic from the beginning with a throw-away group and returns what it found. */
export async function readAll(kafka: Kafka, topic: string, expectedCount: number): Promise<ReceivedMessage[]> {
  const received: ReceivedMessage[] = [];
  const consumer = createConsumer(kafka, { groupId: uniqueName('read-all') });
  await consumer.connect();
  try {
    await consumer.subscribe({ topics: [topic] });
    await consumer.run({
      eachMessage: async ({ partition, message }) => {
        received.push(toReceived(partition, message));
      },
    });
    await waitFor(() => received.length >= expectedCount, { description: `${expectedCount} messages on ${topic}` });
    return received;
  } finally {
    await consumer.disconnect();
  }
}
