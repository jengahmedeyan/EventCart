import { describe, expect, it } from 'vitest';
import { createLogger, currentCorrelation, runWithCorrelation } from '../../src/index.js';

/** A destination that keeps every line pino writes, parsed as JSON. */
function captureLines() {
  const lines: Record<string, unknown>[] = [];
  return {
    lines,
    destination: {
      write(chunk: string) {
        lines.push(JSON.parse(chunk) as Record<string, unknown>);
      },
    },
  };
}

describe('createLogger', () => {
  it('writes JSON with the service name, a readable level and an ISO timestamp', () => {
    const { lines, destination } = captureLines();
    createLogger({ service: 'order-service', destination }).info({ orderId: 'o-1' }, 'order created');

    expect(lines).toHaveLength(1);
    expect(lines[0]).toMatchObject({ service: 'order-service', level: 'info', msg: 'order created', orderId: 'o-1' });
    expect(String(lines[0]?.['time'])).toMatch(/^\d{4}-\d{2}-\d{2}T/);
  });

  it('adds the correlation context to every line, including after await', async () => {
    const { lines, destination } = captureLines();
    const logger = createLogger({ service: 'inventory-service', destination });

    await runWithCorrelation({ correlationId: 'corr-1', messageId: 'msg-1' }, async () => {
      logger.info('before await');
      await new Promise((resolve) => setTimeout(resolve, 5));
      logger.info('after await');
    });
    logger.info('outside');

    expect(lines[0]).toMatchObject({ correlationId: 'corr-1', messageId: 'msg-1' });
    expect(lines[1]).toMatchObject({ correlationId: 'corr-1', messageId: 'msg-1' });
    expect(lines[2]).not.toHaveProperty('correlationId');
  });

  it('keeps concurrent contexts apart', async () => {
    const seen: (string | undefined)[] = [];
    const work = (id: string, delay: number) =>
      runWithCorrelation({ correlationId: id }, async () => {
        await new Promise((resolve) => setTimeout(resolve, delay));
        seen.push(`${id}:${currentCorrelation()?.correlationId}`);
      });

    await Promise.all([work('a', 15), work('b', 5)]);
    expect(seen.sort()).toEqual(['a:a', 'b:b']);
  });

  it('redacts secrets', () => {
    const { lines, destination } = captureLines();
    createLogger({ service: 'gateway', destination }).info(
      { req: { headers: { authorization: 'Bearer secret-token' } }, password: 'hunter2' },
      'request',
    );

    expect(JSON.stringify(lines[0])).not.toContain('secret-token');
    expect(JSON.stringify(lines[0])).not.toContain('hunter2');
    expect(lines[0]).toMatchObject({ password: '[redacted]' });
  });

  it('respects the level', () => {
    const { lines, destination } = captureLines();
    const logger = createLogger({ service: 'x', level: 'warn', destination });
    logger.info('hidden');
    logger.warn('shown');
    expect(lines.map((line) => line['msg'])).toEqual(['shown']);
  });
});
