// Shared pieces of the lab: configuration, client settings, the two ledger files, printing.
import { appendFileSync, existsSync, mkdirSync, readFileSync, rmSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { kafkaEnv, loadConfig } from '@eventcart/config';
import { type Admin, type Kafka, createKafka } from '@eventcart/kafka';
import { createLogger } from '@eventcart/logger';
import { z } from 'zod';

export const REPO_ROOT = fileURLToPath(new URL('../../../', import.meta.url));

const config = loadConfig(
  z.object({
    // The EXTERNAL listener of the compose broker (see docs/phases/phase-02.md, "Listeners").
    KAFKA_BROKERS: kafkaEnv.KAFKA_BROKERS.prefault('localhost:9092'),
    LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent']).default('warn'),
  }),
);

export const BROKERS = config.KAFKA_BROKERS;
export const LAB_TOPIC = 'lab.orders';
export const PARTITIONER_TOPIC = 'lab.partitioner';
export const DEFAULT_GROUP = 'lab.workers';
export const DEFAULT_KEYS = ['order-A', 'order-B', 'order-C', 'order-D', 'order-E', 'order-F'];

/**
 * Lab-only settings, chosen so that things happen while you watch:
 * - metadata refresh every 5 s (default 5 min): clients notice added partitions quickly.
 * - session timeout 10 s (default 45 s): a crashed consumer is removed from the group after 10 s.
 */
export const LAB_PRODUCER_OVERRIDES = { 'topic.metadata.refresh.interval.ms': 5_000 };
export const LAB_CONSUMER_OVERRIDES = {
  'topic.metadata.refresh.interval.ms': 5_000,
  'session.timeout.ms': 10_000,
  'heartbeat.interval.ms': 2_000,
};

/** One Kafka object per lab process. The client id shows up in `pnpm lab status`. */
export function labKafka(clientId: string): Kafka {
  return createKafka({ brokers: BROKERS, clientId, logger: createLogger({ service: 'kafka-lab', level: config.LOG_LEVEL }) });
}

export async function withAdmin<T>(kafka: Kafka, fn: (admin: Admin) => Promise<T>): Promise<T> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    return await fn(admin);
  } finally {
    await admin.disconnect();
  }
}

export async function partitionCount(admin: Admin, topic: string): Promise<number> {
  const topics = await admin.listTopics();
  if (!topics.includes(topic)) {
    throw new LabError(`Topic ${topic} does not exist. Run "pnpm lab setup" first.`);
  }
  const [metadata] = await admin.fetchTopicMetadata({ topics: [topic] });
  return metadata?.partitions.length ?? 0;
}

/** An expected problem: printed without a stack trace. */
export class LabError extends Error {}

// ---------------------------------------------------------------------------------------------
// Ledgers: what was produced and what was processed, one JSON object per line.
// They are how `pnpm lab status` finds duplicates and lost messages. (In Phase 5 the processed
// ledger becomes a real inbox table in PostgreSQL.)
// ---------------------------------------------------------------------------------------------

const STATE_DIR = fileURLToPath(new URL('../.lab-state/', import.meta.url));
const PRODUCED_FILE = `${STATE_DIR}produced.jsonl`;
const PROCESSED_FILE = `${STATE_DIR}processed.jsonl`;

export interface ProducedEntry {
  id: string;
  key: string;
  partition: number;
  offset: string;
}

export interface ProcessedEntry {
  id: string;
  /** Each group processes every message once; a duplicate is the same id twice in ONE group. */
  group: string;
  by: string;
  partition: number;
  offset: string;
}

function readLines<T>(file: string): T[] {
  if (!existsSync(file)) return [];
  return readFileSync(file, 'utf8')
    .split('\n')
    .filter((line) => line.trim() !== '')
    .map((line) => JSON.parse(line) as T);
}

function appendLine(file: string, entry: object): void {
  mkdirSync(STATE_DIR, { recursive: true });
  // Synchronous on purpose: the line is on disk before the next statement, even if that
  // statement is process.exit() (the lab's "crash").
  appendFileSync(file, `${JSON.stringify(entry)}\n`);
}

export const ledger = {
  produced: () => readLines<ProducedEntry>(PRODUCED_FILE),
  processedBy: (group: string) => readLines<ProcessedEntry>(PROCESSED_FILE).filter((entry) => entry.group === group),
  recordProduced: (entry: ProducedEntry) => appendLine(PRODUCED_FILE, entry),
  recordProcessed: (entry: ProcessedEntry) => appendLine(PROCESSED_FILE, entry),
  clear: () => rmSync(STATE_DIR, { recursive: true, force: true }),
};

// ---------------------------------------------------------------------------------------------
// Printing
// ---------------------------------------------------------------------------------------------

/** "15:06:35.5", so you can see how long a rebalance or a crash detection took. */
export function timestamp(): string {
  const now = new Date();
  return `${now.toTimeString().slice(0, 8)}.${Math.floor(now.getMilliseconds() / 100)}`;
}

export function formatPartitions(partitions: Iterable<number>): string {
  const sorted = [...partitions].sort((a, b) => a - b);
  return sorted.length === 0 ? '(none)' : sorted.map((partition) => `p${partition}`).join(' ');
}

export function printTable(rows: Record<string, string | number>[]): void {
  if (rows.length === 0) return;
  const columns = Object.keys(rows[0]!);
  const widths = columns.map((column) => Math.max(column.length, ...rows.map((row) => String(row[column] ?? '').length)));
  const line = (values: string[]) => values.map((value, i) => value.padEnd(widths[i]!)).join('  ');
  console.log(line(columns));
  console.log(line(widths.map((width) => '-'.repeat(width))));
  for (const row of rows) console.log(line(columns.map((column) => String(row[column] ?? ''))));
}
