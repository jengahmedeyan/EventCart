// pnpm lab setup: creates the lab topic (3 partitions) and empties the ledgers.
import { LAB_TOPIC, labKafka, ledger, partitionCount, withAdmin } from '../lab.ts';

export async function setup(): Promise<void> {
  await withAdmin(labKafka('lab-setup'), async (admin) => {
    const exists = (await admin.listTopics()).includes(LAB_TOPIC);
    if (exists) {
      const partitions = await partitionCount(admin, LAB_TOPIC);
      console.log(`${LAB_TOPIC} already exists with ${partitions} partitions. "pnpm lab reset" deletes it and starts over.`);
      return;
    }
    // Same settings style as the real topics, but separate, so experiments never touch them.
    await admin.createTopics({
      topics: [
        {
          topic: LAB_TOPIC,
          numPartitions: 3,
          replicationFactor: 1,
          configEntries: [{ name: 'retention.ms', value: String(24 * 60 * 60 * 1000) }],
        },
      ],
    });
    ledger.clear();
    console.log(`Created ${LAB_TOPIC} with 3 partitions (retention 1 day).`);
    console.log('Next: "pnpm lab produce", then "pnpm lab consume --name w1" in another terminal.');
  });
}
