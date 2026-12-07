// Phase 3 Kafka lab. Run from the repository root:  pnpm lab <command> [options]
// Requires the compose stack (pnpm infra:up) and built packages (pnpm build).
import { parseArgs } from 'node:util';
import { consume } from './commands/consume.ts';
import { grow } from './commands/grow.ts';
import { partitionerCheck } from './commands/partitioner.ts';
import { produce } from './commands/produce.ts';
import { reset } from './commands/reset.ts';
import { setup } from './commands/setup.ts';
import { status } from './commands/status.ts';
import { DEFAULT_GROUP, DEFAULT_KEYS, LabError } from './lab.ts';

const HELP = `
pnpm lab <command> [options]

  setup                         create the topic lab.orders (3 partitions)
  produce [--keys a,b] [--count 3] [--delay-ms 0]
                                send numbered messages per key, show partition and offset
  consume --name w1 [--group ${DEFAULT_GROUP}] [--commit after|before] [--crash-after N] [--work-ms 0]
                                join a consumer group (start several in separate terminals)
  status [--group ${DEFAULT_GROUP}]   members, assignments, lag, duplicates and lost messages
  grow --to 4                   add partitions to lab.orders and show which keys move
  partitioner                   compare our partitioner with the Java client's and librdkafka's default
  reset                         delete lab topics, lab groups and ledgers

The steps to follow are in docs/phases/phase-03.md.
`;

function positiveInteger(name: string, value: string | undefined, fallback?: number): number {
  if (value === undefined) {
    if (fallback === undefined) throw new LabError(`--${name} is required`);
    return fallback;
  }
  const number = Number(value);
  if (!Number.isInteger(number) || number < 0) throw new LabError(`--${name} must be a whole number, got "${value}"`);
  return number;
}

async function main(argv: string[]): Promise<void> {
  const [command, ...args] = argv;

  switch (command) {
    case 'setup':
      return setup();

    case 'produce': {
      const { values } = parseArgs({
        args,
        options: { keys: { type: 'string' }, count: { type: 'string' }, 'delay-ms': { type: 'string' } },
      });
      return produce({
        keys: values.keys ? values.keys.split(',').map((key) => key.trim()).filter(Boolean) : DEFAULT_KEYS,
        count: positiveInteger('count', values.count, 3),
        delayMs: positiveInteger('delay-ms', values['delay-ms'], 0),
      });
    }

    case 'consume': {
      const { values } = parseArgs({
        args,
        options: {
          name: { type: 'string' },
          group: { type: 'string' },
          commit: { type: 'string' },
          'crash-after': { type: 'string' },
          'work-ms': { type: 'string' },
        },
      });
      if (!values.name) throw new LabError('--name is required, e.g. --name w1');
      const commit = values.commit ?? 'after';
      if (commit !== 'after' && commit !== 'before') throw new LabError('--commit must be "after" or "before"');
      return consume({
        name: values.name,
        group: values.group ?? DEFAULT_GROUP,
        commit,
        crashAfter: values['crash-after'] === undefined ? undefined : positiveInteger('crash-after', values['crash-after']),
        workMs: positiveInteger('work-ms', values['work-ms'], 0),
      });
    }

    case 'status': {
      const { values } = parseArgs({ args, options: { group: { type: 'string' } } });
      return status(values.group ?? DEFAULT_GROUP);
    }

    case 'grow': {
      const { values } = parseArgs({ args, options: { to: { type: 'string' } } });
      return grow(positiveInteger('to', values.to));
    }

    case 'partitioner':
      return partitionerCheck();

    case 'reset':
      return reset();

    default:
      console.log(HELP);
      if (command !== undefined && command !== 'help' && command !== '--help') process.exitCode = 2;
  }
}

try {
  await main(process.argv.slice(2));
} catch (error) {
  // Expected problems (and argument errors) without a stack trace; anything else with one.
  const expected = error instanceof LabError || (error instanceof TypeError && 'code' in error && String(error.code).startsWith('ERR_PARSE_ARGS'));
  console.error(expected ? `error: ${(error as Error).message}` : error);
  process.exit(1);
}
