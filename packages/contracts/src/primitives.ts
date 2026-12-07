import { z } from 'zod';

export const Uuid = z.uuid();

/** ISO 4217 currency code, e.g. "EUR". */
export const CurrencyCode = z.string().regex(/^[A-Z]{3}$/, 'expected an ISO 4217 code such as "EUR"');

/**
 * Money is always an integer number of minor units (cents) plus a currency.
 * Never a float: 0.1 + 0.2 !== 0.3.
 */
export const Money = z.object({
  amountMinor: z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER),
  currency: CurrencyCode,
});
export type Money = z.infer<typeof Money>;

export const Quantity = z.number().int().positive().max(1_000);

export const OrderLine = z.object({
  productId: Uuid,
  quantity: Quantity,
});
export type OrderLine = z.infer<typeof OrderLine>;

export const PricedOrderLine = OrderLine.extend({
  unitPrice: Money,
});
export type PricedOrderLine = z.infer<typeof PricedOrderLine>;

export const PRODUCERS = [
  'order-service',
  'inventory-service',
  'payment-service',
  'product-service',
  'notification-service',
  'seed-script',
  'kafka-lab',
] as const;
export const Producer = z.enum(PRODUCERS);
export type Producer = z.infer<typeof Producer>;
