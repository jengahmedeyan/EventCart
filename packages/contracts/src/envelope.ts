import { z } from 'zod';
import { Producer, Uuid } from './primitives.js';
import type { TopicName } from './topics.js';

/**
 * The fields every message has, whatever its type.
 * `data` is checked later, by the schema of the specific type and version.
 *
 * Zod objects strip unknown keys instead of failing. That is deliberate: a newer producer may
 * add an optional field, and older consumers must keep working (tolerant reader).
 */
export const EnvelopeBase = z.object({
  messageId: Uuid,
  type: z.string().min(1),
  version: z.number().int().positive(),
  occurredAt: z.iso.datetime({ offset: true }),
  correlationId: Uuid,
  causationId: z.string().min(1),
  aggregateId: z.string().min(1),
  producer: Producer,
  data: z.unknown(),
});
export type EnvelopeBase = z.infer<typeof EnvelopeBase>;

/** Kafka header names. Trace context uses the W3C names. */
export const HEADERS = {
  traceparent: 'traceparent',
  tracestate: 'tracestate',
  correlationId: 'x-correlation-id',
  messageType: 'x-message-type',
  messageVersion: 'x-message-version',
  // Retry and dead-letter headers (Phase 8)
  originalTopic: 'x-original-topic',
  originalPartition: 'x-original-partition',
  originalOffset: 'x-original-offset',
  retryAttempt: 'x-retry-attempt',
  retryNotBefore: 'x-retry-not-before',
  errorClass: 'x-error-class',
  errorMessage: 'x-error-message',
  firstFailedAt: 'x-first-failed-at',
  replayedAt: 'x-replayed-at',
  replayedBy: 'x-replayed-by',
} as const;

interface MessageSpec<TType extends string, TVersion extends number, TData extends z.ZodType> {
  type: TType;
  version: TVersion;
  topic: TopicName;
  data: TData;
}

/**
 * Defines a message type whose envelope has no aggregateVersion.
 * (Order, inventory and payment messages: the receiving state machine decides whether a message
 * is still meaningful, so no version is needed.)
 */
export function defineMessage<const TType extends string, const TVersion extends number, TData extends z.ZodType>(
  spec: MessageSpec<TType, TVersion, TData>,
) {
  return {
    ...spec,
    aggregateVersion: 'omitted' as const,
    schema: EnvelopeBase.extend({
      type: z.literal(spec.type),
      version: z.literal(spec.version),
      data: spec.data,
    }),
  };
}

/**
 * Defines a message type whose envelope REQUIRES a positive aggregateVersion.
 * Used for product events: they are full snapshots, and the version lets a consumer reject an
 * older snapshot that arrives after a newer one.
 */
export function defineVersionedMessage<
  const TType extends string,
  const TVersion extends number,
  TData extends z.ZodType,
>(spec: MessageSpec<TType, TVersion, TData>) {
  return {
    ...spec,
    aggregateVersion: 'required' as const,
    schema: EnvelopeBase.extend({
      type: z.literal(spec.type),
      version: z.literal(spec.version),
      aggregateVersion: z.number().int().positive(),
      data: spec.data,
    }),
  };
}
