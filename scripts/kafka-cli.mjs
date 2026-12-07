// Runs a Kafka CLI tool inside the kafka container, with --bootstrap-server already set.
//
//   pnpm kafka topics --list                      -> kafka-topics.sh --bootstrap-server localhost:19092 --list
//   pnpm kafka consumer-groups --describe --all-groups
//   pnpm kafka console-consumer --topic orders.events --from-beginning
//
// Why a wrapper: it works the same in PowerShell, cmd and Git Bash. (Git Bash rewrites arguments
// like /opt/kafka/bin/... into Windows paths before Docker sees them.) It prints the real command
// so you can see exactly what runs.
import { spawn } from 'node:child_process';

const [tool, ...args] = process.argv.slice(2);
if (!tool) {
  console.error('usage: pnpm kafka <tool> [args]   e.g. pnpm kafka topics --list');
  console.error('tools: topics, configs, console-producer, console-consumer, consumer-groups, get-offsets, ...');
  process.exit(2);
}

const script = `/opt/kafka/bin/kafka-${tool.replace(/^kafka-/, '').replace(/\.sh$/, '')}.sh`;
const command = [script, '--bootstrap-server', 'localhost:19092', ...args];
console.error(`$ ${command.join(' ')}`);

const child = spawn(
  'docker',
  ['compose', '--env-file', 'infra/.env', '-f', 'infra/compose.yaml', 'exec', '-T', 'kafka', ...command],
  { stdio: 'inherit' },
);
child.on('exit', (code) => process.exit(code ?? 1));
