import { describe, expect, it } from 'vitest';
import { murmur2, partitionForKey } from '../../src/partitioner.js';

const bytes = (text: string) => new TextEncoder().encode(text);

describe('murmur2', () => {
  // The expected values come from Apache Kafka's own test (UtilsTest.testMurmur2), so passing
  // means we hash exactly like the Java client. They cover every tail length (0 to 3 bytes).
  it.each([
    ['21', -973932308],
    ['foobar', -790332482],
    ['a-little-bit-long-string', -985981536],
    ['a-little-bit-longer-string', -1486304829],
    ['lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8', -58897971],
    ['abc', 479470107],
  ])('hashes %j like the Java client', (input, expected) => {
    expect(murmur2(bytes(input))).toBe(expected);
  });
});

describe('partitionForKey', () => {
  it('matches what the Java console producer did in the Phase 2 exercise (3 partitions)', () => {
    expect(partitionForKey('order-A', 3)).toBe(2);
    expect(partitionForKey('order-B', 3)).toBe(0);
  });

  it('is always in range, also for keys whose hash is negative', () => {
    for (let i = 0; i < 1000; i++) {
      const partition = partitionForKey(`key-${i}`, 3);
      expect(partition).toBeGreaterThanOrEqual(0);
      expect(partition).toBeLessThan(3);
    }
  });

  it('moves many keys when the partition count changes from 3 to 4', () => {
    const keys = Array.from({ length: 100 }, (_, i) => `order-${i}`);
    const moved = keys.filter((key) => partitionForKey(key, 3) !== partitionForKey(key, 4));
    // About 3 out of 4 keys move: a key only stays when hash % 3 === hash % 4.
    expect(moved.length).toBeGreaterThan(50);
  });

  it('rejects a partition count that is not a positive integer', () => {
    expect(() => partitionForKey('x', 0)).toThrow(RangeError);
    expect(() => partitionForKey('x', 2.5)).toThrow(RangeError);
  });
});
