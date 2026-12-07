import confluent from '@confluentinc/kafka-javascript';
import type { Admin } from './client.js';

/**
 * Raises a topic's partition count. Partitions can never be removed, and keys move: most keys hash
 * to a different partition afterwards (see partitionForKey). The production topics never change
 * their count (create-topics.sh refuses to); this exists for the lab and the tests.
 *
 * The KafkaJS-style Admin has no createPartitions, so this uses the callback-style AdminClient
 * that the package also provides.
 */
export async function increasePartitions(brokers: readonly string[], topic: string, totalPartitions: number): Promise<void> {
  const client = confluent.AdminClient.create({ 'bootstrap.servers': brokers.join(','), 'client.id': 'eventcart-admin' });
  try {
    await new Promise<void>((resolve, reject) => {
      client.createPartitions(topic, totalPartitions, 10_000, (error) => (error ? reject(error) : resolve()));
    });
  } finally {
    client.disconnect();
  }
}

export interface PartitionLag {
  partition: number;
  /** Next offset the group will read, or null if the group never committed on this partition. */
  committed: string | null;
  /** Offset the next produced message will get (the "high watermark"). */
  end: string;
  /** Messages the group has not processed yet. */
  lag: number;
}

/**
 * Consumer lag per partition: how far a group is behind the end of a topic.
 * The same numbers as `kafka-consumer-groups.sh --describe` and Kafka UI show.
 */
export async function groupLag(admin: Admin, groupId: string, topic: string): Promise<PartitionLag[]> {
  const [committedByTopic, ends] = await Promise.all([
    admin.fetchOffsets({ groupId, topics: [topic] }),
    admin.fetchTopicOffsets(topic),
  ]);
  const committed = new Map<number, string>();
  for (const { partition, offset } of committedByTopic.find((entry) => entry.topic === topic)?.partitions ?? []) {
    // The admin API reports "no committed offset" as -1.
    if (offset !== '-1') committed.set(partition, offset);
  }

  return ends
    .map(({ partition, high, low }) => {
      const position = committed.get(partition) ?? null;
      // Without a commit, a new consumer would start at the oldest message still stored ("low").
      const from = BigInt(position ?? low);
      return { partition, committed: position, end: high, lag: Number(BigInt(high) - from) };
    })
    .sort((a, b) => a.partition - b.partition);
}
