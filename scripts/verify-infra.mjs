// Checks that the running infrastructure matches the design:
//   1. every topic exists, with the partition count and cleanup policy we expect
//   2. every service role can connect to its own database, and NOT to any other service's database
// Requires: pnpm build (uses @eventcart/contracts) and pnpm infra:up.
import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { allTopicNames, deadLetterTopic, CONSUMER_GROUPS, TOPICS } from '@eventcart/contracts';

const composeArgs = ['compose', '--env-file', 'infra/.env', '-f', 'infra/compose.yaml'];
const results = [];

function check(name, passed, detail = '') {
  results.push({ name, passed, detail });
  console.log(`${passed ? '  ok  ' : '  FAIL'}  ${name}${detail ? `  (${detail})` : ''}`);
}

function exec(service, command, env = {}) {
  const envArgs = Object.entries(env).flatMap(([key, value]) => ['-e', `${key}=${value}`]);
  const result = spawnSync('docker', [...composeArgs, 'exec', '-T', ...envArgs, service, ...command], {
    encoding: 'utf8',
  });
  return { ok: result.status === 0, stdout: result.stdout ?? '', stderr: result.stderr ?? '' };
}

function readEnvFile() {
  const env = {};
  for (const line of readFileSync(new URL('../infra/.env', import.meta.url), 'utf8').split(/\r?\n/)) {
    const match = /^([A-Z0-9_]+)=(.*)$/.exec(line);
    if (match) env[match[1]] = match[2];
  }
  return env;
}

// ---- 1. Kafka topics ---------------------------------------------------------------------------
console.log('Kafka topics');
const kafkaBin = '/opt/kafka/bin';
const listed = exec('kafka', [`${kafkaBin}/kafka-topics.sh`, '--bootstrap-server', 'localhost:19092', '--list']);
if (!listed.ok) {
  check('list topics', false, listed.stderr.trim() || 'is Kafka running? pnpm infra:up');
} else {
  const existing = new Set(listed.stdout.split(/\r?\n/).filter(Boolean));
  const missing = allTopicNames().filter((topic) => !existing.has(topic));
  check(`all ${allTopicNames().length} topics exist`, missing.length === 0, missing.length ? `missing: ${missing.join(', ')}` : '');

  const describe = (topic) =>
    exec('kafka', [`${kafkaBin}/kafka-topics.sh`, '--bootstrap-server', 'localhost:19092', '--describe', '--topic', topic]).stdout;

  const orders = describe(TOPICS.ordersEvents);
  check('orders.events has 3 partitions', /PartitionCount:\s*3\b/.test(orders));
  check('orders.events uses cleanup.policy=delete', /cleanup\.policy=delete/.test(orders));

  const products = describe(TOPICS.productsEvents);
  check('products.events is compacted', /cleanup\.policy=compact/.test(products));

  const dlt = describe(deadLetterTopic(CONSUMER_GROUPS.inventoryCommands));
  check('dead-letter topics have 1 partition and 30-day retention', /PartitionCount:\s*1\b/.test(dlt) && /retention\.ms=2592000000/.test(dlt));
}

// ---- 2. Database ownership ---------------------------------------------------------------------
console.log('PostgreSQL database ownership');
const env = readEnvFile();
const services = ['order', 'inventory', 'payment', 'provider', 'product', 'notification'];

// -h postgres goes over the network, so the password is really checked. (Connections to
// localhost inside the container are trusted by the official image and would prove nothing.)
const psql = (role, database, password) =>
  exec('postgres', ['psql', '-h', 'postgres', '-U', role, '-d', database, '-tAc', 'select current_user'], {
    PGPASSWORD: password,
  });

for (const service of services) {
  const role = `${service}_service`;
  const password = env[`${service.toUpperCase()}_DB_PASSWORD`];
  const own = psql(role, `${service}_db`, password);
  check(`${role} can use ${service}_db`, own.ok && own.stdout.trim() === role, own.ok ? '' : own.stderr.trim());

  const other = services[(services.indexOf(service) + 1) % services.length];
  const foreign = psql(role, `${other}_db`, password);
  check(
    `${role} is refused by ${other}_db`,
    !foreign.ok && /permission denied for database/.test(foreign.stderr),
    foreign.ok ? 'it could connect!' : '',
  );
}

const wrongPassword = psql('order_service', 'order_db', 'not-the-password');
check('a wrong password is refused', !wrongPassword.ok && /password authentication failed/.test(wrongPassword.stderr));

// ---- Summary -----------------------------------------------------------------------------------
const failed = results.filter((result) => !result.passed);
console.log(`\n${results.length - failed.length}/${results.length} checks passed`);
process.exit(failed.length === 0 ? 0 : 1);
