import type { KafkaJS } from '@confluentinc/kafka-javascript';

/**
 * Kafka header values are bytes, and the client hands them over as Buffers (or arrays of Buffers
 * when a header name repeats). All EventCart headers are UTF-8 strings, so consumers convert them
 * once, here. For a repeated header the FIRST value wins.
 */
export function readHeaders(headers: KafkaJS.IHeaders | undefined): Record<string, string> {
  const result: Record<string, string> = {};
  if (!headers) return result;

  for (const [name, raw] of Object.entries(headers)) {
    if (raw === undefined) continue;
    const first = Array.isArray(raw) ? raw[0] : raw;
    if (first === undefined) continue;
    result[name] = typeof first === 'string' ? first : first.toString('utf8');
  }
  return result;
}
