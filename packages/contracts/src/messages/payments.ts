import { z } from 'zod';
import { defineMessage } from '../envelope.js';
import { Money, Uuid } from '../primitives.js';
import { TOPICS } from '../topics.js';

// ---- Commands (Order Service -> Payment Service), key = orderId ----
// One payment per order, so the orderId identifies the payment for every command.

export const RequestPaymentV1 = defineMessage({
  type: 'RequestPayment',
  version: 1,
  topic: TOPICS.paymentsCommands,
  data: z.object({
    orderId: Uuid,
    customerId: z.string().min(1),
    amount: Money,
  }),
});

export const CancelPaymentV1 = defineMessage({
  type: 'CancelPayment',
  version: 1,
  topic: TOPICS.paymentsCommands,
  data: z.object({
    orderId: Uuid,
  }),
});

export const RefundPaymentV1 = defineMessage({
  type: 'RefundPayment',
  version: 1,
  topic: TOPICS.paymentsCommands,
  data: z.object({
    orderId: Uuid,
  }),
});

// ---- Events (Payment Service -> Order Service), key = orderId ----

export const PAYMENT_FAILURE_REASONS = ['DECLINED', 'PROVIDER_UNAVAILABLE'] as const;
export const PaymentFailureReason = z.enum(PAYMENT_FAILURE_REASONS);

export const CANCELLATION_REJECTION_REASONS = ['ALREADY_COMPLETED', 'REFUND_IN_PROGRESS', 'ALREADY_REFUNDED'] as const;
export const CancellationRejectionReason = z.enum(CANCELLATION_REJECTION_REASONS);

export const REFUND_FAILURE_REASONS = ['NOTHING_CHARGED', 'NOT_REFUNDABLE_YET', 'DECLINED', 'PROVIDER_UNAVAILABLE'] as const;
export const RefundFailureReason = z.enum(REFUND_FAILURE_REASONS);

export const PaymentCompletedV1 = defineMessage({
  type: 'PaymentCompleted',
  version: 1,
  topic: TOPICS.paymentsEvents,
  data: z.object({
    orderId: Uuid,
    paymentId: Uuid,
    amount: Money,
  }),
});

export const PaymentFailedV1 = defineMessage({
  type: 'PaymentFailed',
  version: 1,
  topic: TOPICS.paymentsEvents,
  data: z.object({
    orderId: Uuid,
    paymentId: Uuid,
    reason: PaymentFailureReason,
  }),
});

export const PaymentCancelledV1 = defineMessage({
  type: 'PaymentCancelled',
  version: 1,
  topic: TOPICS.paymentsEvents,
  data: z.object({
    orderId: Uuid,
    paymentId: Uuid,
  }),
});

export const PaymentCancellationRejectedV1 = defineMessage({
  type: 'PaymentCancellationRejected',
  version: 1,
  topic: TOPICS.paymentsEvents,
  data: z.object({
    orderId: Uuid,
    paymentId: Uuid,
    reason: CancellationRejectionReason,
  }),
});

export const PaymentRefundedV1 = defineMessage({
  type: 'PaymentRefunded',
  version: 1,
  topic: TOPICS.paymentsEvents,
  data: z.object({
    orderId: Uuid,
    paymentId: Uuid,
    amount: Money,
  }),
});

export const PaymentRefundFailedV1 = defineMessage({
  type: 'PaymentRefundFailed',
  version: 1,
  topic: TOPICS.paymentsEvents,
  data: z.object({
    orderId: Uuid,
    /** Absent when no payment record exists for the order (reason NOTHING_CHARGED). */
    paymentId: Uuid.optional(),
    reason: RefundFailureReason,
  }),
});
