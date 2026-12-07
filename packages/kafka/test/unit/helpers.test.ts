import { describe, expect, it } from 'vitest';
import { nextOffset } from '../../src/consumer.js';
import { readHeaders } from '../../src/headers.js';

describe('nextOffset', () => {
  it('commits the offset AFTER the processed message', () => {
    expect(nextOffset('0')).toBe('1');
    expect(nextOffset('41')).toBe('42');
  });

  it('does not lose precision beyond Number.MAX_SAFE_INTEGER', () => {
    expect(nextOffset('9007199254740993')).toBe('9007199254740994');
  });
});

describe('readHeaders', () => {
  it('turns Buffers into strings and keeps the first of repeated values', () => {
    expect(
      readHeaders({
        'x-message-type': Buffer.from('OrderCreated'),
        'x-correlation-id': 'already-a-string',
        'x-repeated': [Buffer.from('first'), Buffer.from('second')],
        'x-missing': undefined,
      }),
    ).toEqual({
      'x-message-type': 'OrderCreated',
      'x-correlation-id': 'already-a-string',
      'x-repeated': 'first',
    });
  });

  it('returns an empty object when a message has no headers', () => {
    expect(readHeaders(undefined)).toEqual({});
  });
});
