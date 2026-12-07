import { describe, expect, it } from 'vitest';
import {
  OrderCreatedV1,
  ProductCreatedV1,
  ReleaseInventoryV1,
  createMessage,
  toKafkaRecord,
} from '../../src/index.js';

const correlationId = '3b2a1908-7f6e-4d5c-ab4a-39281706f5e4';
const orderId = '6f1c2d3e-4a5b-4c6d-8e7f-0a1b2c3d4e5f';
const productId = '0d9e8f7a-6b5c-4d3e-9f1a-2b3c4d5e6f70';

describe('createMessage', () => {
  it('fills messageId, occurredAt, type and version', () => {
    const message = createMessage(ReleaseInventoryV1, {
      correlationId,
      causationId: 'test',
      aggregateId: orderId,
      producer: 'order-service',
      data: { orderId },
    });

    expect(message.type).toBe('ReleaseInventory');
    expect(message.version).toBe(1);
    expect(message.messageId).toMatch(/^[0-9a-f-]{36}$/);
    expect(new Date(message.occurredAt).toString()).not.toBe('Invalid Date');
  });

  it('generates a new messageId every time', () => {
    const input = {
      correlationId,
      causationId: 'test',
      aggregateId: orderId,
      producer: 'order-service' as const,
      data: { orderId },
    };
    expect(createMessage(ReleaseInventoryV1, input).messageId).not.toBe(
      createMessage(ReleaseInventoryV1, input).messageId,
    );
  });

  it('requires aggregateVersion on product events', () => {
    const withoutVersion = {
      correlationId,
      causationId: 'test',
      aggregateId: productId,
      producer: 'product-service',
      data: {
        productId,
        name: 'Keyboard',
        description: '',
        price: { amountMinor: 100, currency: 'EUR' },
        active: true,
      },
    };
    // @ts-expect-error aggregateVersion is required by the type as well
    expect(() => createMessage(ProductCreatedV1, withoutVersion)).toThrow(/aggregateVersion/);
    expect(() => createMessage(ProductCreatedV1, { ...withoutVersion, aggregateVersion: 0 } as never)).toThrow();
  });

  it('rejects money that is not an integer number of minor units', () => {
    expect(() =>
      createMessage(OrderCreatedV1, {
        correlationId,
        causationId: 'test',
        aggregateId: orderId,
        producer: 'order-service',
        data: {
          orderId,
          customerId: 'customer-1',
          lines: [{ productId, quantity: 1, unitPrice: { amountMinor: 9.99, currency: 'EUR' } }],
          total: { amountMinor: 9.99, currency: 'EUR' },
        },
      }),
    ).toThrow(/expected int/i);
  });

  it('rejects an order without lines', () => {
    expect(() =>
      createMessage(OrderCreatedV1, {
        correlationId,
        causationId: 'test',
        aggregateId: orderId,
        producer: 'order-service',
        data: { orderId, customerId: 'customer-1', lines: [], total: { amountMinor: 0, currency: 'EUR' } },
      }),
    ).toThrow();
  });
});

describe('toKafkaRecord', () => {
  it('uses the aggregateId as key and the definition topic', () => {
    const message = createMessage(ReleaseInventoryV1, {
      correlationId,
      causationId: 'test',
      aggregateId: orderId,
      producer: 'order-service',
      data: { orderId },
    });
    const record = toKafkaRecord(message);

    expect(record.topic).toBe('inventory.commands');
    expect(record.key).toBe(orderId);
    expect(JSON.parse(record.value)).toEqual(message);
    expect(record.headers).toEqual({
      'x-correlation-id': correlationId,
      'x-message-type': 'ReleaseInventory',
      'x-message-version': '1',
    });
  });
});
