// pnpm lab produce: sends numbered messages for a few keys and shows where each one landed.
import { setTimeout as sleep } from 'node:timers/promises';
import { createProducer, partitionForKey } from '@eventcart/kafka';
import { LAB_PRODUCER_OVERRIDES, LAB_TOPIC, labKafka, ledger, partitionCount, withAdmin } from '../lab.ts';

export interface ProduceOptions {
  keys: string[];
  /** How many messages per key. */
  count: number;
  /** Pause between messages, so you can watch consumers work. */
  delayMs: number;
}

export async function produce(options: ProduceOptions): Promise<void> {
  const kafka = labKafka('lab-producer');
  const partitions = await withAdmin(kafka, (admin) => partitionCount(admin, LAB_TOPIC));

  // Message ids are "<key>#<n>", numbered per key across runs, e.g. order-A#4.
  const next = new Map<string, number>();
  for (const { key } of ledger.produced()) next.set(key, (next.get(key) ?? 0) + 1);

  const producer = createProducer(kafka, LAB_PRODUCER_OVERRIDES);
  await producer.connect();
  try {
    console.log(`Sending ${options.count} message(s) per key to ${LAB_TOPIC} (${partitions} partitions)\n`);
    for (let round = 0; round < options.count; round++) {
      for (const key of options.keys) {
        const n = (next.get(key) ?? 0) + 1;
        next.set(key, n);
        const id = `${key}#${n}`;
        const [metadata] = await producer.send({
          topic: LAB_TOPIC,
          messages: [{ key, value: JSON.stringify({ id, key, n, sentAt: new Date().toISOString() }) }],
        });
        const partition = metadata!.partition;
        const offset = metadata!.baseOffset ?? '?';
        ledger.recordProduced({ id, key, partition, offset });

        // The partition the murmur2 formula predicts for the partition count we read at startup.
        const predicted = partitionForKey(key, partitions);
        const note = predicted === partition ? '' : `   <- murmur2 predicted p${predicted} for ${partitions} partitions`;
        console.log(`sent ${id.padEnd(12)} key=${key.padEnd(8)} -> p${partition} offset ${offset}${note}`);
        if (options.delayMs > 0) await sleep(options.delayMs);
      }
    }
  } finally {
    await producer.disconnect();
  }
}
