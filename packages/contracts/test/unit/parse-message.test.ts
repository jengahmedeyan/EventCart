import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { parseMessage } from '../../src/index.js';

const fixture = (name: string): Record<string, unknown> =>
  JSON.parse(readFileSync(new URL(`../../fixtures/${name}`, import.meta.url), 'utf8')) as Record<string, unknown>;

describe('parseMessage', () => {
  it('parses a JSON string, a byte array and an object the same way', () => {
    const object = fixture('OrderCreated.v1.json');
    const text = JSON.stringify(object);

    for (const input of [text, new TextEncoder().encode(text), object]) {
      const result = parseMessage(input);
      expect(result.ok).toBe(true);
      if (result.ok) expect(result.message.type).toBe('OrderCreated');
    }
  });

  it('narrows the type: data is typed after checking message.type', () => {
    const result = parseMessage(fixture('PaymentCompleted.v1.json'));
    if (!result.ok || result.message.type !== 'PaymentCompleted') throw new Error('expected PaymentCompleted');
    // This line only compiles because the union was narrowed to PaymentCompleted.
    expect(result.message.data.amount.amountMinor).toBe(19498);
  });

  it('INVALID_JSON goes to the dead-letter topic', () => {
    const result = parseMessage('{not json');
    expect(result).toMatchObject({ ok: false, reason: 'INVALID_JSON', disposition: 'DEAD_LETTER' });
  });

  it('INVALID_ENVELOPE when a required envelope field is missing', () => {
    const { messageId: _removed, ...withoutId } = fixture('OrderCreated.v1.json');
    const result = parseMessage(withoutId);
    expect(result).toMatchObject({ ok: false, reason: 'INVALID_ENVELOPE', disposition: 'DEAD_LETTER' });
  });

  it('UNKNOWN_TYPE is ignored, not dead-lettered (a newer producer may add types)', () => {
    const result = parseMessage({ ...fixture('OrderCreated.v1.json'), type: 'OrderGiftWrapped' });
    expect(result).toMatchObject({ ok: false, reason: 'UNKNOWN_TYPE', disposition: 'IGNORE', type: 'OrderGiftWrapped' });
  });

  it('UNKNOWN_VERSION of a known type is dead-lettered (needs a code upgrade, then a replay)', () => {
    const result = parseMessage({ ...fixture('OrderCreated.v1.json'), version: 2 });
    expect(result).toMatchObject({ ok: false, reason: 'UNKNOWN_VERSION', disposition: 'DEAD_LETTER', version: 2 });
  });

  it('INVALID_DATA when the data does not match the schema of its type', () => {
    const message = fixture('PaymentFailed.v1.json');
    const result = parseMessage({ ...message, data: { ...(message['data'] as object), reason: 'BECAUSE' } });
    expect(result).toMatchObject({ ok: false, reason: 'INVALID_DATA', disposition: 'DEAD_LETTER' });
    if (!result.ok) expect(result.detail).toContain('reason');
  });

  it('tolerates unknown extra fields (forward compatibility) and strips them', () => {
    const message = fixture('OrderConfirmed.v1.json');
    const result = parseMessage({
      ...message,
      addedInTheFuture: true,
      data: { ...(message['data'] as object), giftMessage: 'Happy birthday' },
    });
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.message).not.toHaveProperty('addedInTheFuture');
      expect(result.message.data).not.toHaveProperty('giftMessage');
    }
  });

  it('rejects a product event without aggregateVersion', () => {
    const { aggregateVersion: _removed, ...withoutVersion } = fixture('ProductUpdated.v1.json');
    const result = parseMessage(withoutVersion);
    expect(result).toMatchObject({ ok: false, reason: 'INVALID_DATA' });
  });
});
