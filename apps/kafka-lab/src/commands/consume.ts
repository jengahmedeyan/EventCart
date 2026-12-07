// pnpm lab consume --name w1: one member of a consumer group. Start several in separate terminals.
import { setTimeout as sleep } from 'node:timers/promises';
import { commitMessage, createConsumer } from '@eventcart/kafka';
import {
  LAB_CONSUMER_OVERRIDES,
  LAB_TOPIC,
  formatPartitions,
  labKafka,
  ledger,
  partitionCount,
  timestamp,
  withAdmin,
} from '../lab.ts';

export interface ConsumeOptions {
  name: string;
  group: string;
  /**
   * after  = process, then commit (at-least-once: a crash in between means a duplicate)
   * before = commit, then process (at-most-once: a crash in between means a lost message)
   */
  commit: 'after' | 'before';
  /** Crash (process.exit, no cleanup) in the middle of handling the N-th message. */
  crashAfter: number | undefined;
  /** Simulated work per message. */
  workMs: number;
}

export async function consume(options: ConsumeOptions): Promise<void> {
  const { name } = options;
  const say = (text: string) => console.log(`${timestamp()} [${name}] ${text}`);
  const owned = new Set<number>();

  const kafka = labKafka(`lab-${name}`);
  await withAdmin(kafka, (admin) => partitionCount(admin, LAB_TOPIC)); // a clear error if the topic is missing

  const consumer = createConsumer(kafka, {
    groupId: options.group,
    overrides: LAB_CONSUMER_OVERRIDES,
    onRebalance: ({ type, partitions, lost }) => {
      for (const { partition } of partitions) {
        if (type === 'assigned') owned.add(partition);
        else owned.delete(partition);
      }
      // With cooperative rebalancing, every rebalance round calls back on every member, often with
      // nothing to change for this one.
      const change =
        partitions.length === 0
          ? 'no change'
          : `${type} ${formatPartitions(partitions.map((p) => p.partition))}${lost ? ' (LOST: removed from the group)' : ''}`;
      say(`rebalance: ${change.padEnd(22)} now owns ${formatPartitions(owned)}`);
    },
  });

  let handled = 0;

  /** The "business logic": record the message as processed and flag it if it was processed before. */
  const processMessage = async (id: string, partition: number, offset: string) => {
    if (options.workMs > 0) await sleep(options.workMs);
    const before = ledger.processedBy(options.group).filter((entry) => entry.id === id);
    ledger.recordProcessed({ id, group: options.group, by: name, partition, offset });
    const duplicate = before.length > 0 ? `   <-- DUPLICATE (already processed by ${before.map((entry) => entry.by).join(', ')})` : '';
    say(`p${partition} offset ${offset.padEnd(4)} ${id.padEnd(12)} processed${duplicate}`);
  };

  /** A real crash: no disconnect, no commit, no "leave group". The broker notices only after session.timeout.ms. */
  const crash = (reason: string): never => {
    say(`CRASH: ${reason}`);
    process.exit(1);
  };

  await consumer.connect();
  await consumer.subscribe({ topics: [LAB_TOPIC] });

  const plan = options.crashAfter === undefined ? '' : `, crashes while handling message ${options.crashAfter}`;
  say(`joining group "${options.group}" on ${LAB_TOPIC} (commit ${options.commit} processing${plan}). Ctrl+C leaves cleanly.`);

  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      const { id } = JSON.parse(message.value?.toString() ?? '{}') as { id?: string };
      const messageId = id ?? `(no id) p${partition}@${message.offset}`;
      handled += 1;
      const crashHere = handled === options.crashAfter;

      if (options.commit === 'before') {
        await commitMessage(consumer, LAB_TOPIC, partition, message.offset);
        if (crashHere) crash(`committed ${messageId} but never processed it`);
        await processMessage(messageId, partition, message.offset);
      } else {
        await processMessage(messageId, partition, message.offset);
        if (crashHere) crash(`processed ${messageId} but never committed it`);
        await commitMessage(consumer, LAB_TOPIC, partition, message.offset);
      }
    },
  });

  // Ctrl+C: leave the group properly. Its partitions move to the other members right away.
  const leave = async () => {
    say('leaving the group...');
    await consumer.disconnect();
    say('left.');
    process.exit(0);
  };
  process.once('SIGINT', () => void leave());
  process.once('SIGTERM', () => void leave());
}
