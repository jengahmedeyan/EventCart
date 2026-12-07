import type { KafkaJS } from '@confluentinc/kafka-javascript';
import type { Consumer, Kafka } from './client.js';

/**
 * Consumer settings for every EventCart consumer. See docs/phases/phase-03.md for the experiments
 * behind each line.
 */
export const CONSUMER_DEFAULTS = {
  // We commit offsets ourselves, and only AFTER a message has been fully processed. Auto-commit
  // commits on a timer, whether processing finished or not, so a crash could skip a message.
  'enable.auto.commit': false,
  // A brand-new group (no committed offsets yet) starts at the oldest message, not the newest.
  'auto.offset.reset': 'earliest',
  // Cooperative rebalancing: when an instance joins or leaves, only the partitions that move are
  // revoked. The others keep being consumed. (The "eager" strategies stop everyone first.)
  'partition.assignment.strategy': 'cooperative-sticky',
  // If no heartbeat arrives for this long, the broker removes the instance from the group and
  // gives its partitions to the others. A clean shutdown leaves immediately; a crash waits this long.
  'session.timeout.ms': 45_000,
  // If the handler does not return within this time, the instance is considered stuck and removed.
  'max.poll.interval.ms': 300_000,
  'allow.auto.create.topics': false,
} satisfies KafkaJS.ConsumerConstructorConfig;

export interface TopicPartition {
  topic: string;
  partition: number;
}

export interface RebalanceEvent {
  type: 'assigned' | 'revoked';
  partitions: TopicPartition[];
  /** True when the partitions were taken away without this instance being asked (e.g. it was too slow). */
  lost: boolean;
}

export interface CreateConsumerOptions {
  groupId: string;
  /** Called on every rebalance, before the client applies it. For logging and lab output. */
  onRebalance?: (event: RebalanceEvent) => void;
  overrides?: KafkaJS.ConsumerConstructorConfig;
}

// librdkafka error codes passed to the rebalance callback.
const ERR_ASSIGN_PARTITIONS = -175;
const ERR_REVOKE_PARTITIONS = -174;

type RebalanceCallback = (
  error: { code: number },
  assignment: TopicPartition[],
  functions: { assignmentLost: () => boolean },
) => void;

export function createConsumer(kafka: Kafka, options: CreateConsumerOptions): Consumer {
  const { onRebalance } = options;
  const rebalanceCallback: RebalanceCallback = (error, assignment, functions) => {
    if (!onRebalance) return;
    const type = error.code === ERR_ASSIGN_PARTITIONS ? 'assigned' : error.code === ERR_REVOKE_PARTITIONS ? 'revoked' : undefined;
    if (!type) return;
    onRebalance({
      type,
      partitions: assignment.map(({ topic, partition }) => ({ topic, partition })),
      lost: functions.assignmentLost(),
    });
  };

  return kafka.consumer({
    ...CONSUMER_DEFAULTS,
    ...options.overrides,
    'group.id': options.groupId,
    // The client applies the assignment itself after this callback returns; we only observe it.
    rebalance_cb: rebalanceCallback,
  });
}

/**
 * The offset to commit after processing the message at `offset`.
 * A committed offset means "the next message to read", not "the last one processed": committing
 * the message's own offset would deliver it again after a restart. Offsets are 64-bit, hence BigInt.
 */
export function nextOffset(offset: string): string {
  return (BigInt(offset) + 1n).toString();
}

/** Commits "everything up to and including this message" for one partition. */
export async function commitMessage(consumer: Consumer, topic: string, partition: number, offset: string): Promise<void> {
  await consumer.commitOffsets([{ topic, partition, offset: nextOffset(offset) }]);
}
