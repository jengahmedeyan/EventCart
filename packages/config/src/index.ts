import { z } from 'zod';

/**
 * Thrown when the environment is invalid. The message lists every problem at once (not just the
 * first) and never includes the values, because values may be secrets.
 */
export class ConfigError extends Error {
  readonly problems: readonly string[];

  constructor(problems: readonly string[]) {
    super(`Invalid configuration:\n${problems.map((problem) => `  - ${problem}`).join('\n')}`);
    this.name = 'ConfigError';
    this.problems = problems;
  }
}

/**
 * Validates `env` against `schema` and returns typed, converted values.
 * Call it once at startup: a service with a broken configuration should refuse to start,
 * not fail on the first request an hour later.
 */
export function loadConfig<S extends z.ZodType>(schema: S, env: NodeJS.ProcessEnv = process.env): z.output<S> {
  const result = schema.safeParse(env);
  if (result.success) return result.data;

  const problems = result.error.issues.map((issue) => {
    const name = issue.path.join('.') || '(root)';
    // `input` would be the value: deliberately left out of the message.
    return issue.code === 'invalid_type' && issue.input === undefined
      ? `${name}: required but not set`
      : `${name}: ${issue.message}`;
  });
  throw new ConfigError(problems);
}

// ---------------------------------------------------------------------------------------------
// Reusable pieces. A service combines them: z.object({ ...commonEnv, ...kafkaEnv, ...httpEnv })
// ---------------------------------------------------------------------------------------------

export const commonEnv = {
  NODE_ENV: z.enum(['development', 'test', 'production']).default('development'),
  LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent']).default('info'),
};

/** "a:9092, b:9092" becomes ["a:9092", "b:9092"]. */
const commaSeparatedList = z
  .string()
  .transform((value) =>
    value
      .split(',')
      .map((part) => part.trim())
      .filter((part) => part.length > 0),
  )
  .pipe(z.array(z.string()).min(1, 'expected at least one entry'));

export const kafkaEnv = {
  KAFKA_BROKERS: commaSeparatedList,
  KAFKA_CLIENT_ID: z.string().min(1),
};

export const databaseEnv = {
  DATABASE_URL: z.url({ protocol: /^postgres(ql)?$/, error: 'expected a postgresql:// URL' }),
};

export const httpEnv = {
  HTTP_HOST: z.string().min(1).default('0.0.0.0'),
  HTTP_PORT: z.coerce.number().int().min(1).max(65_535),
};
