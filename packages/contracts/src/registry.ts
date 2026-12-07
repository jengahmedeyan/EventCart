import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { EnvelopeBase, HEADERS } from './envelope.js';
import {
  InventoryRejectedV1,
  InventoryReleasedV1,
  InventoryReservedV1,
  ReleaseInventoryV1,
  ReserveInventoryV1,
} from './messages/inventory.js';
import { OrderCancelledV1, OrderConfirmedV1, OrderCreatedV1, OrderFailedV1 } from './messages/orders.js';
import {
  CancelPaymentV1,
  PaymentCancellationRejectedV1,
  PaymentCancelledV1,
  PaymentCompletedV1,
  PaymentFailedV1,
  PaymentRefundedV1,
  PaymentRefundFailedV1,
  RefundPaymentV1,
  RequestPaymentV1,
} from './messages/payments.js';
import { ProductCreatedV1, ProductUpdatedV1 } from './messages/products.js';
import type { TopicName } from './topics.js';

/**
 * Every message type and version that has ever been published.
 * When a v2 is added, v1 STAYS here until no v1 message can exist anywhere
 * (topic retention + DLT retention). See docs/03-kafka-topics.md section 3.4.
 */
export const MESSAGE_DEFINITIONS = [
  ProductCreatedV1,
  ProductUpdatedV1,
  OrderCreatedV1,
  OrderConfirmedV1,
  OrderCancelledV1,
  OrderFailedV1,
  ReserveInventoryV1,
  ReleaseInventoryV1,
  InventoryReservedV1,
  InventoryRejectedV1,
  InventoryReleasedV1,
  RequestPaymentV1,
  CancelPaymentV1,
  RefundPaymentV1,
  PaymentCompletedV1,
  PaymentFailedV1,
  PaymentCancelledV1,
  PaymentCancellationRejectedV1,
  PaymentRefundedV1,
  PaymentRefundFailedV1,
] as const;

export type MessageDefinition = (typeof MESSAGE_DEFINITIONS)[number];
export type MessageOf<D extends MessageDefinition> = z.output<D['schema']>;
export type AnyMessage = MessageOf<MessageDefinition>;
export type MessageType = MessageDefinition['type'];
export type MessageOfType<T extends MessageType> = Extract<AnyMessage, { type: T }>;

const definitionsByKey = new Map<string, MessageDefinition>(
  MESSAGE_DEFINITIONS.map((definition) => [`${definition.type}@${definition.version}`, definition]),
);
const knownTypes = new Set<string>(MESSAGE_DEFINITIONS.map((definition) => definition.type));

export function findDefinition(type: string, version: number): MessageDefinition | undefined {
  return definitionsByKey.get(`${type}@${version}`);
}

// ---------------------------------------------------------------------------------------------
// Creating messages (producer side)
// ---------------------------------------------------------------------------------------------

export type CreateMessageInput<D extends MessageDefinition> = Omit<
  MessageOf<D>,
  'messageId' | 'type' | 'version' | 'occurredAt'
> & {
  /** Normally generated. Pass one only in tests and fixtures. */
  messageId?: string;
  occurredAt?: string;
};

/**
 * Builds a complete envelope and VALIDATES it. A producer must never publish a message that its
 * own schema rejects; failing here, before the outbox insert, is much cheaper than a dead letter.
 */
export function createMessage<D extends MessageDefinition>(definition: D, input: CreateMessageInput<D>): MessageOf<D> {
  const candidate = {
    ...input,
    messageId: input.messageId ?? randomUUID(),
    occurredAt: input.occurredAt ?? new Date().toISOString(),
    type: definition.type,
    version: definition.version,
  };
  // The cast is needed because TypeScript cannot follow a generic through the union of schemas.
  // The runtime check is the schema of exactly this definition.
  return (definition.schema as z.ZodType).parse(candidate) as MessageOf<D>;
}

// ---------------------------------------------------------------------------------------------
// Parsing messages (consumer side)
// ---------------------------------------------------------------------------------------------

export type ParseFailureReason =
  | 'INVALID_JSON'
  | 'INVALID_ENVELOPE'
  | 'UNKNOWN_TYPE'
  | 'UNKNOWN_VERSION'
  | 'INVALID_DATA';

/**
 * What a consumer must do with a message it cannot use.
 * - IGNORE: log with the reason and move on (a newer producer introduced a type we do not need).
 * - DEAD_LETTER: a permanent error. Retrying cannot help, so it goes to the dead-letter topic.
 */
export type Disposition = 'IGNORE' | 'DEAD_LETTER';

export const DISPOSITION_BY_REASON: Readonly<Record<ParseFailureReason, Disposition>> = {
  INVALID_JSON: 'DEAD_LETTER',
  INVALID_ENVELOPE: 'DEAD_LETTER',
  UNKNOWN_TYPE: 'IGNORE',
  UNKNOWN_VERSION: 'DEAD_LETTER',
  INVALID_DATA: 'DEAD_LETTER',
};

export type ParseResult =
  | { ok: true; message: AnyMessage }
  | {
      ok: false;
      reason: ParseFailureReason;
      disposition: Disposition;
      detail: string;
      messageId?: string;
      type?: string;
      version?: number;
    };

function failure(
  reason: ParseFailureReason,
  detail: string,
  envelope?: { messageId: string; type: string; version: number },
): ParseResult {
  return {
    ok: false,
    reason,
    disposition: DISPOSITION_BY_REASON[reason],
    detail,
    ...(envelope ? { messageId: envelope.messageId, type: envelope.type, version: envelope.version } : {}),
  };
}

/**
 * Turns a Kafka message value (or an already-parsed object) into a typed message.
 * It never throws: every outcome is a value the consumer must handle explicitly.
 */
export function parseMessage(raw: unknown): ParseResult {
  let value: unknown = raw;
  if (typeof raw === 'string' || raw instanceof Uint8Array) {
    const text = typeof raw === 'string' ? raw : new TextDecoder().decode(raw);
    try {
      value = JSON.parse(text);
    } catch (error) {
      return failure('INVALID_JSON', error instanceof Error ? error.message : String(error));
    }
  }

  const envelope = EnvelopeBase.safeParse(value);
  if (!envelope.success) {
    return failure('INVALID_ENVELOPE', z.prettifyError(envelope.error));
  }

  const { type, version } = envelope.data;
  if (!knownTypes.has(type)) {
    return failure('UNKNOWN_TYPE', `no definition for type "${type}"`, envelope.data);
  }

  const definition = findDefinition(type, version);
  if (!definition) {
    return failure('UNKNOWN_VERSION', `type "${type}" has no version ${version}`, envelope.data);
  }

  const message = (definition.schema as z.ZodType).safeParse(value);
  if (!message.success) {
    return failure('INVALID_DATA', z.prettifyError(message.error), envelope.data);
  }
  return { ok: true, message: message.data as AnyMessage };
}

// ---------------------------------------------------------------------------------------------
// Kafka record shape (no Kafka client dependency here; Phase 3 adds the client)
// ---------------------------------------------------------------------------------------------

export interface KafkaRecord {
  topic: TopicName;
  /** Always the aggregateId: productId for product events, orderId for everything else. */
  key: string;
  value: string;
  headers: Record<string, string>;
}

export function topicOf(message: AnyMessage): TopicName {
  const definition = findDefinition(message.type, message.version);
  if (!definition) {
    // Impossible for a value typed AnyMessage, unless someone built it by hand.
    throw new Error(`no definition for ${message.type} v${message.version}`);
  }
  return definition.topic;
}

export function toKafkaRecord(message: AnyMessage): KafkaRecord {
  return {
    topic: topicOf(message),
    key: message.aggregateId,
    value: JSON.stringify(message),
    headers: {
      [HEADERS.correlationId]: message.correlationId,
      [HEADERS.messageType]: message.type,
      [HEADERS.messageVersion]: String(message.version),
    },
  };
}
