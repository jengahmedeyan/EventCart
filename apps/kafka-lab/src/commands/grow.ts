// pnpm lab grow --to 4: adds partitions to the lab topic and shows which keys move.
import { increasePartitions, partitionForKey } from '@eventcart/kafka';
import { BROKERS, DEFAULT_KEYS, LAB_TOPIC, LabError, labKafka, ledger, partitionCount, printTable, withAdmin } from '../lab.ts';

export async function grow(to: number): Promise<void> {
  const current = await withAdmin(labKafka('lab-grow'), (admin) => partitionCount(admin, LAB_TOPIC));
  if (to <= current) {
    throw new LabError(`${LAB_TOPIC} has ${current} partitions. Kafka can only ADD partitions, never remove them.`);
  }

  const keys = [...new Set([...DEFAULT_KEYS, ...ledger.produced().map((entry) => entry.key)])].sort();
  const rows = keys.map((key) => {
    const before = partitionForKey(key, current);
    const after = partitionForKey(key, to);
    return { key, [`with ${current}`]: `p${before}`, [`with ${to}`]: `p${after}`, moves: before === after ? '' : 'MOVES' };
  });
  printTable(rows);

  await increasePartitions(BROKERS, LAB_TOPIC, to);
  const moved = rows.filter((row) => row.moves).length;
  console.log(`\n${LAB_TOPIC} now has ${to} partitions. ${moved} of ${keys.length} keys map to a different partition.`);
  console.log('Messages already written stay where they are. NEW messages for a moved key go to its new partition,');
  console.log("so that key's history is split over two partitions, which different consumers read in parallel.");
  console.log('Running producers and consumers notice the new partition at their next metadata refresh (5 s in the lab).');
}
