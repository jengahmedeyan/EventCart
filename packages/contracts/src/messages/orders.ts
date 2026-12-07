import { z } from 'zod';
import { defineMessage } from '../envelope.js';
import { Money, PricedOrderLine, Uuid } from '../primitives.js';
import { TOPICS } from '../topics.js';

export const CANCEL_REASONS = [
  'OUT_OF_STOCK',
  'PRODUCT_UNAVAILABLE',
  'PAYMENT_DECLINED',
  'PAYMENT_UNAVAILABLE',
  'TIMEOUT',
] as const;
export const CancelReason = z.enum(CANCEL_REASONS);
export type CancelReason = z.infer<typeof CancelReason>;

export const FAILURE_REASONS = [
  'REFUND_FAILED',
  'RELEASE_UNCONFIRMED',
  'CANCEL_UNCONFIRMED',
  'LATE_CHARGE_AFTER_CANCEL',
] as const;
export const FailureReason = z.enum(FAILURE_REASONS);
export type FailureReason = z.infer<typeof FailureReason>;

/** Events carry only the customer ID, no email or address (see risk 28 in docs/08-risks.md). */
export const OrderCreatedV1 = defineMessage({
  type: 'OrderCreated',
  version: 1,
  topic: TOPICS.ordersEvents,
  data: z.object({
    orderId: Uuid,
    customerId: z.string().min(1),
    lines: z.array(PricedOrderLine).min(1),
    total: Money,
  }),
});

export const OrderConfirmedV1 = defineMessage({
  type: 'OrderConfirmed',
  version: 1,
  topic: TOPICS.ordersEvents,
  data: z.object({
    orderId: Uuid,
    customerId: z.string().min(1),
    total: Money,
  }),
});

export const OrderCancelledV1 = defineMessage({
  type: 'OrderCancelled',
  version: 1,
  topic: TOPICS.ordersEvents,
  data: z.object({
    orderId: Uuid,
    customerId: z.string().min(1),
    reason: CancelReason,
  }),
});

export const OrderFailedV1 = defineMessage({
  type: 'OrderFailed',
  version: 1,
  topic: TOPICS.ordersEvents,
  data: z.object({
    orderId: Uuid,
    customerId: z.string().min(1),
    reason: FailureReason,
    /** What a person has to do, in plain words. */
    needsAction: z.string().min(1),
  }),
});
