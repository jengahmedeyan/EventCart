/**
 * The Java client's default partitioner, in TypeScript: partition = toPositive(murmur2(key)) % n.
 *
 * Why it matters: librdkafka's DEFAULT partitioner is `consistent_random` (CRC32), which puts many
 * keys on a different partition than the Java client, Kafka UI or the CLI tools do. We configure
 * `partitioner: murmur2_random` in PRODUCER_DEFAULTS, so every producer agrees on where a key goes.
 * This function lets the lab and the tests PREDICT the partition and check that they agree.
 *
 * Port of org.apache.kafka.common.utils.Utils.murmur2 (seed 0x9747b28c). Math.imul gives the same
 * 32-bit wrap-around multiplication as Java's int arithmetic.
 */
export function murmur2(data: Uint8Array): number {
  const length = data.length;
  const m = 0x5bd1e995;
  const r = 24;
  let h = 0x9747b28c ^ length;

  const blocks = Math.floor(length / 4);
  for (let i = 0; i < blocks; i++) {
    const offset = i * 4;
    let k =
      (data[offset]! & 0xff) |
      ((data[offset + 1]! & 0xff) << 8) |
      ((data[offset + 2]! & 0xff) << 16) |
      ((data[offset + 3]! & 0xff) << 24);
    k = Math.imul(k, m);
    k ^= k >>> r;
    k = Math.imul(k, m);
    h = Math.imul(h, m);
    h ^= k;
  }

  // The last 1 to 3 bytes (Java uses a switch with fall-through).
  const tail = blocks * 4;
  const remaining = length % 4;
  if (remaining >= 3) h ^= (data[tail + 2]! & 0xff) << 16;
  if (remaining >= 2) h ^= (data[tail + 1]! & 0xff) << 8;
  if (remaining >= 1) {
    h ^= data[tail]! & 0xff;
    h = Math.imul(h, m);
  }

  h ^= h >>> 13;
  h = Math.imul(h, m);
  h ^= h >>> 15;
  return h | 0;
}

/** Same as Java's Utils.toPositive: clears the sign bit (it is NOT Math.abs). */
function toPositive(value: number): number {
  return value & 0x7fffffff;
}

/**
 * The partition a key lands on with the murmur2 partitioner.
 * Change `partitionCount` and the answer changes for most keys: that is why adding partitions to
 * a topic breaks per-key ordering for messages already in flight (see the lab's `partitions` step).
 */
export function partitionForKey(key: string | Uint8Array, partitionCount: number): number {
  if (!Number.isInteger(partitionCount) || partitionCount < 1) {
    throw new RangeError(`partitionCount must be a positive integer, got ${partitionCount}`);
  }
  const bytes = typeof key === 'string' ? new TextEncoder().encode(key) : key;
  return toPositive(murmur2(bytes)) % partitionCount;
}
