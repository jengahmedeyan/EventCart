// pnpm lab reset: deletes the lab topics, the lab consumer groups and the ledgers.
import { LAB_TOPIC, LabError, PARTITIONER_TOPIC, labKafka, ledger, withAdmin } from '../lab.ts';

export async function reset(): Promise<void> {
  await withAdmin(labKafka('lab-reset'), async (admin) => {
    const { groups } = await admin.listGroups();
    const labGroups = groups.map((group) => group.groupId).filter((id) => id.startsWith('lab.'));
    if (labGroups.length > 0) {
      const results = await admin.deleteGroups(labGroups).catch((error: unknown) => {
        throw new LabError(`Could not delete groups ${labGroups.join(', ')}: ${String(error)}. Stop all "pnpm lab consume" processes first.`);
      });
      for (const result of results) console.log(`deleted group ${result.groupId}`);
    }

    const topics = (await admin.listTopics()).filter((topic) => topic === LAB_TOPIC || topic === PARTITIONER_TOPIC);
    if (topics.length > 0) {
      await admin.deleteTopics({ topics });
      console.log(`deleted topic(s) ${topics.join(', ')}`);
    }
  });
  ledger.clear();
  console.log('Lab reset. "pnpm lab setup" creates a fresh topic.');
}
