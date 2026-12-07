// pnpm lab status: who is in the group, who owns which partition, the lag, and what the ledgers
// say about duplicates and lost messages.
import { groupLag } from '@eventcart/kafka';
import { LAB_TOPIC, formatPartitions, labKafka, ledger, partitionCount, printTable, withAdmin } from '../lab.ts';

// Numeric values of the client's ConsumerGroupStates enum.
const GROUP_STATES = ['UNKNOWN', 'PREPARING_REBALANCE', 'COMPLETING_REBALANCE', 'STABLE', 'DEAD', 'EMPTY'];

export async function status(group: string): Promise<void> {
  await withAdmin(labKafka('lab-status'), async (admin) => {
    await partitionCount(admin, LAB_TOPIC); // a clear error if "pnpm lab setup" was not run
    const { groups } = await admin.describeGroups([group]);
    const description = groups[0];
    const state = description ? (GROUP_STATES[description.state] ?? String(description.state)) : 'UNKNOWN';
    console.log(`Group "${group}": ${state}, ${description?.members.length ?? 0} member(s)\n`);
    if (description && description.members.length > 0) {
      printTable(
        description.members.map((member) => ({
          member: member.clientId,
          partitions: formatPartitions(member.assignment.topicPartitions.map((tp) => tp.partition)),
        })),
      );
      console.log('');
    }

    const lag = await groupLag(admin, group, LAB_TOPIC);
    printTable(
      lag.map((row) => ({ partition: `p${row.partition}`, committed: row.committed ?? '(none)', end: row.end, lag: row.lag })),
    );
    const totalLag = lag.reduce((sum, row) => sum + row.lag, 0);

    // What the ledgers say.
    const produced = ledger.produced();
    const processed = ledger.processedBy(group);
    const timesProcessed = new Map<string, string[]>();
    for (const entry of processed) timesProcessed.set(entry.id, [...(timesProcessed.get(entry.id) ?? []), entry.by]);
    const duplicates = [...timesProcessed].filter(([, by]) => by.length > 1);
    const neverProcessed = produced.filter((entry) => !timesProcessed.has(entry.id));

    console.log(
      `\nProduced ${produced.length}. Group "${group}" processed ${processed.length} time(s), ${timesProcessed.size} distinct message(s).`,
    );
    if (duplicates.length > 0) {
      console.log(`Processed more than once: ${duplicates.map(([id, by]) => `${id} (by ${by.join(', ')})`).join('; ')}`);
    }
    if (neverProcessed.length > 0) {
      const ids = neverProcessed.map((entry) => entry.id).join(', ');
      console.log(
        totalLag > 0
          ? `Not processed yet: ${ids}. The group still has lag ${totalLag}: they may simply be waiting.`
          : `Never processed although the group has NO lag: ${ids}. These messages are LOST for this group.`,
      );
    }
  });
}
