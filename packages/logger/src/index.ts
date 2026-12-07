import { AsyncLocalStorage } from 'node:async_hooks';
import { pino, type DestinationStream, type Level, type Logger } from 'pino';

export type { Logger } from 'pino';

/**
 * What ties log lines from one request or one message together.
 * - correlationId: the same for everything caused by one customer action, across all services.
 * - causationId: the message or request that directly caused the current work.
 * - messageId: the Kafka message currently being handled, if any.
 */
export interface CorrelationContext {
  correlationId: string;
  causationId?: string;
  messageId?: string;
}

const correlationStorage = new AsyncLocalStorage<CorrelationContext>();

/**
 * Runs `fn` with a correlation context. Every log line written inside `fn` (including inside
 * awaited calls, timers and promise callbacks it starts) automatically includes the context,
 * without passing a logger or an ID through every function.
 */
export function runWithCorrelation<T>(context: CorrelationContext, fn: () => T): T {
  return correlationStorage.run(context, fn);
}

export function currentCorrelation(): CorrelationContext | undefined {
  return correlationStorage.getStore();
}

export const LOG_LEVELS = ['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent'] as const;
export type LogLevel = Level | 'silent';

export interface CreateLoggerOptions {
  /** Added to every line, e.g. "order-service". */
  service: string;
  level?: LogLevel;
  /** Defaults to stdout. Tests pass a stream to capture output. */
  destination?: DestinationStream;
}

/**
 * Paths whose values are replaced by "[redacted]". Secrets must never reach the logs, even at
 * debug level, because logs are copied to many places.
 */
export const REDACTED_PATHS = [
  'password',
  '*.password',
  'authorization',
  '*.authorization',
  'headers.authorization',
  'req.headers.authorization',
  'req.headers.cookie',
  'databaseUrl',
  '*.databaseUrl',
];

/**
 * One JSON object per line on stdout. For human-readable output while developing, pipe it:
 *   pnpm dev | pnpm dlx pino-pretty
 */
export function createLogger(options: CreateLoggerOptions): Logger {
  return pino(
    {
      level: options.level ?? 'info',
      base: { service: options.service },
      timestamp: pino.stdTimeFunctions.isoTime,
      // "level":"info" is easier to read and to query than pino's default "level":30.
      formatters: { level: (label) => ({ level: label }) },
      // Adds the current correlation context (if any) to every line.
      mixin: () => ({ ...correlationStorage.getStore() }),
      redact: { paths: REDACTED_PATHS, censor: '[redacted]' },
    },
    options.destination,
  );
}
