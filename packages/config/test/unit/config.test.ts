import { describe, expect, it } from 'vitest';
import { z } from 'zod';
import { ConfigError, commonEnv, databaseEnv, httpEnv, kafkaEnv, loadConfig } from '../../src/index.js';

const schema = z.object({ ...commonEnv, ...kafkaEnv, ...databaseEnv, ...httpEnv });

const validEnv = {
  KAFKA_BROKERS: 'localhost:9092, localhost:9093',
  KAFKA_CLIENT_ID: 'order-service',
  DATABASE_URL: 'postgresql://order_service:s3cret@localhost:5432/order_db',
  HTTP_PORT: '3001',
};

describe('loadConfig', () => {
  it('converts strings into typed values and applies defaults', () => {
    const config = loadConfig(schema, validEnv);

    expect(config.KAFKA_BROKERS).toEqual(['localhost:9092', 'localhost:9093']);
    expect(config.HTTP_PORT).toBe(3001);
    expect(config.HTTP_HOST).toBe('0.0.0.0');
    expect(config.LOG_LEVEL).toBe('info');
    expect(config.NODE_ENV).toBe('development');
  });

  it('reports every problem at once', () => {
    let error: unknown;
    try {
      loadConfig(schema, { HTTP_PORT: 'eighty', LOG_LEVEL: 'loud' });
    } catch (caught) {
      error = caught;
    }

    expect(error).toBeInstanceOf(ConfigError);
    const problems = (error as ConfigError).problems.join('\n');
    expect(problems).toContain('KAFKA_BROKERS: required but not set');
    expect(problems).toContain('KAFKA_CLIENT_ID: required but not set');
    expect(problems).toContain('DATABASE_URL: required but not set');
    expect(problems).toContain('HTTP_PORT');
    expect(problems).toContain('LOG_LEVEL');
  });

  it('never puts the value of a variable in the error message', () => {
    expect(() =>
      loadConfig(schema, { ...validEnv, DATABASE_URL: 'mysql://root:topsecret@db/x' }),
    ).toThrow(
      expect.objectContaining({ message: expect.not.stringContaining('topsecret') as unknown }) as Error,
    );
  });

  it('rejects an empty broker list', () => {
    expect(() => loadConfig(schema, { ...validEnv, KAFKA_BROKERS: ' , ' })).toThrow(/KAFKA_BROKERS/);
  });
});
