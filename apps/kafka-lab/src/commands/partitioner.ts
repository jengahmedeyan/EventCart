// pnpm lab partitioner: do our producer, the Java CLI and the murmur2 formula agree on where a key
// goes? And what would librdkafka's default partitioner have done?
import { spawnSync } from 'node:child_process';
import { createConsumer, createProducer, partitionForKey } from '@eventcart/kafka';
import { DEFAULT_KEYS, PARTITIONER_TOPIC, REPO_ROOT, labKafka, printTable, withAdmin } from '../lab.ts';

const KEYS = [...DEFAULT_KEYS, 'customer-42', 'product-7', 'a', 'zz-top'];
const PARTITIONS = 3;

export async function partitionerCheck(): Promise<void> {
  const kafka = labKafka('lab-partitioner');
  await withAdmin(kafka, async (admin) => {
    if ((await admin.listTopics()).includes(PARTITIONER_TOPIC)) await admin.deleteTopics({ topics: [PARTITIONER_TOPIC] });
    await admin.createTopics({ topics: [{ topic: PARTITIONER_TOPIC, numPartitions: PARTITIONS, replicationFactor: 1 }] });
  });

  try {
    const ours = await sendAll(kafka, 'murmur2_random');
    const librdkafkaDefault = await sendAll(kafka, 'consistent_random');
    const java = await sendWithJavaCli(kafka);

    printTable(
      KEYS.map((key) => {
        const predicted = partitionForKey(key, PARTITIONS);
        const agree = ours.get(key) === predicted && java.get(key) === predicted;
        return {
          key,
          'murmur2 formula': `p${predicted}`,
          'our producer': `p${ours.get(key)}`,
          'Java CLI': `p${java.get(key)}`,
          '': agree ? 'agree' : 'DIFFERENT',
          'librdkafka default': `p${librdkafkaDefault.get(key)}${librdkafkaDefault.get(key) === predicted ? '' : '  <- would differ'}`,
        };
      }),
    );
    console.log("\nOur producer uses partitioner=murmur2_random (PRODUCER_DEFAULTS), the Java client's algorithm.");
    console.log('Without it, librdkafka uses consistent_random (CRC32), and a message produced from Kafka UI or the CLI');
    console.log('could land on a different partition than ours for the same key, breaking per-key ordering.');
  } finally {
    await withAdmin(kafka, (admin) => admin.deleteTopics({ topics: [PARTITIONER_TOPIC] }));
  }
}

async function sendAll(kafka: ReturnType<typeof labKafka>, partitioner: string): Promise<Map<string, number>> {
  const producer = createProducer(kafka, { partitioner });
  await producer.connect();
  try {
    const result = new Map<string, number>();
    for (const key of KEYS) {
      const [metadata] = await producer.send({ topic: PARTITIONER_TOPIC, messages: [{ key, value: partitioner }] });
      result.set(key, metadata!.partition);
    }
    return result;
  } finally {
    await producer.disconnect();
  }
}

/** Produces with the Java console producer inside the kafka container, then reads back where the messages went. */
async function sendWithJavaCli(kafka: ReturnType<typeof labKafka>): Promise<Map<string, number>> {
  const input = KEYS.map((key) => `${key}:java`).join('\n') + '\n';
  const command = [
    '/opt/kafka/bin/kafka-console-producer.sh',
    '--bootstrap-server', 'localhost:19092',
    '--topic', PARTITIONER_TOPIC,
    '--reader-property', 'parse.key=true',
    '--reader-property', 'key.separator=:',
  ];
  const result = spawnSync(
    'docker',
    ['compose', '--env-file', 'infra/.env', '-f', 'infra/compose.yaml', 'exec', '-T', 'kafka', ...command],
    { cwd: REPO_ROOT, input, encoding: 'utf8' },
  );
  if (result.status !== 0) throw new Error(`kafka-console-producer failed: ${result.stderr || result.error}`);

  const found = new Map<string, number>();
  const consumer = createConsumer(kafka, { groupId: `lab.partitioner-check.${Date.now()}` });
  await consumer.connect();
  try {
    await consumer.subscribe({ topics: [PARTITIONER_TOPIC] });
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('did not read back the Java messages within 15 s')), 15_000);
      void consumer.run({
        eachMessage: async ({ partition, message }) => {
          if (message.value?.toString() !== 'java') return;
          found.set(message.key?.toString() ?? '', partition);
          if (found.size === KEYS.length) {
            clearTimeout(timer);
            resolve();
          }
        },
      });
    });
    return found;
  } finally {
    await consumer.disconnect();
  }
}
