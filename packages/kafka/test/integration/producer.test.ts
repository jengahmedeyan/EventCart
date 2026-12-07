import { randomUUID } from 'node:crypto';
import { OrderConfirmedV1, TOPICS, createMessage, parseMessage } from '@eventcart/contracts';
import { describe, expect, it } from 'vitest';
import { createProducer, increasePartitions, partitionForKey, publish, readHeaders } from '../../src/index.js';
import { readAll, useKafka } from './support.js';

const kafka = useKafka();

async function connectedProducer(overrides = {}) {
  const producer = createProducer(kafka.kafka, overrides);
  await producer.connect();
  kafka.closeLater(() => producer.disconnect());
  return producer;
}

/** Sends one message per key, one at a time, and returns the partition each one landed on. */
async function sendKeys(producer: Awaited<ReturnType<typeof connectedProducer>>, topic: string, keys: string[], value = 'v') {
  const partitions = new Map<string, number>();
  for (const key of keys) {
    const [metadata] = await producer.send({ topic, messages: [{ key, value: `${value}:${key}` }] });
    partitions.set(key, metadata!.partition);
  }
  return partitions;
}

const KEYS = Array.from({ length: 20 }, (_, i) => `order-${i}`);

describe('keys and partitions', () => {
  it('sends every message with the same key to the same partition, in order', async () => {
    const topic = await kafka.createTopic('keys', 3);
    const producer = await connectedProducer();

    for (let i = 0; i < 5; i++) {
      await producer.send({ topic, messages: [{ key: 'order-A', value: `A-${i}` }, { key: 'order-B', value: `B-${i}` }] });
    }

    const received = await readAll(kafka.kafka, topic, 10);
    for (const key of ['order-A', 'order-B']) {
      const forKey = received.filter((message) => message.key === key);
      expect(new Set(forKey.map((message) => message.partition))).toEqual(new Set([partitionForKey(key, 3)]));
      // Within the partition, offsets and values are in sending order.
      expect(forKey.map((message) => message.value)).toEqual([0, 1, 2, 3, 4].map((i) => `${key.at(-1)}-${i}`));
    }
  });

  it('puts each key where the Java client does (our producer, the Java CLI and our prediction agree)', async () => {
    const ours = await kafka.createTopic('partitioner.ours', 3);
    const java = await kafka.createTopic('partitioner.java', 3);

    const producer = await connectedProducer();
    const oursByKey = await sendKeys(producer, ours, KEYS);

    // The Java console producer, inside the broker container, uses the Java default partitioner.
    await kafka.broker.runKafkaTool(
      'console-producer',
      ['--topic', java, '--reader-property', 'parse.key=true', '--reader-property', 'key.separator=:'],
      KEYS.map((key) => `${key}:from-java`).join('\n') + '\n',
    );
    const javaByKey = new Map((await readAll(kafka.kafka, java, KEYS.length)).map((message) => [message.key, message.partition]));

    for (const key of KEYS) {
      expect({ key, partition: oursByKey.get(key) }).toEqual({ key, partition: partitionForKey(key, 3) });
      expect({ key, partition: javaByKey.get(key) }).toEqual({ key, partition: partitionForKey(key, 3) });
    }
  });

  it("would disagree with Java for some keys with librdkafka's default partitioner", async () => {
    const topic = await kafka.createTopic('partitioner.default', 3);
    const producer = await connectedProducer({ partitioner: 'consistent_random' });
    const byKey = await sendKeys(producer, topic, KEYS);

    const disagreeing = KEYS.filter((key) => byKey.get(key) !== partitionForKey(key, 3));
    expect(disagreeing.length).toBeGreaterThan(0);
  });

  it('moves keys to other partitions when partitions are added, splitting their history', async () => {
    const topic = await kafka.createTopic('grow', 3);
    const before = await sendKeys(await connectedProducer(), topic, KEYS, 'before');

    await increasePartitions(kafka.broker.brokers, topic, 4);
    // A new producer, so it sees 4 partitions immediately. (An existing one would notice at its
    // next metadata refresh, 5 minutes by default: in between it keeps using 3.)
    const after = await sendKeys(await connectedProducer(), topic, KEYS, 'after');

    const moved = KEYS.filter((key) => before.get(key) !== after.get(key));
    for (const key of KEYS) {
      expect(before.get(key)).toBe(partitionForKey(key, 3));
      expect(after.get(key)).toBe(partitionForKey(key, 4));
    }
    // For a moved key, "before" and "after" now sit in different partitions, so two consumers can
    // process them in parallel, in either order. Per-key ordering is gone for those keys.
    expect(moved.length).toBeGreaterThan(0);
  });
});

describe('publish', () => {
  it('publishes a contract message with key = aggregateId and the type headers', async () => {
    await kafka.admin.createTopics({ topics: [{ topic: TOPICS.ordersEvents, numPartitions: 3, replicationFactor: 1 }] });
    const producer = await connectedProducer();
    const orderId = randomUUID();
    const message = createMessage(OrderConfirmedV1, {
      correlationId: randomUUID(),
      causationId: 'test',
      aggregateId: orderId,
      producer: 'order-service',
      data: { orderId, customerId: 'customer-42', total: { amountMinor: 2500, currency: 'EUR' } },
    });

    const result = await publish(producer, message);
    expect(result).toMatchObject({ topic: TOPICS.ordersEvents, partition: partitionForKey(orderId, 3) });

    // Read it back with the raw consumer API to see what is really on the topic.
    const consumer = kafka.kafka.consumer({ 'group.id': `read-${orderId}`, 'auto.offset.reset': 'earliest' });
    await consumer.connect();
    kafka.closeLater(() => consumer.disconnect());
    await consumer.subscribe({ topics: [TOPICS.ordersEvents] });
    const received = await new Promise<{ key: string; headers: Record<string, string>; value: string }>((resolve) => {
      void consumer.run({
        eachMessage: async ({ message: raw }) => {
          resolve({ key: raw.key!.toString(), headers: readHeaders(raw.headers), value: raw.value!.toString() });
        },
      });
    });

    expect(received.key).toBe(orderId);
    expect(received.headers).toMatchObject({
      'x-message-type': 'OrderConfirmed',
      'x-message-version': '1',
      'x-correlation-id': message.correlationId,
    });
    expect(parseMessage(received.value)).toEqual({ ok: true, message });
  });
});
