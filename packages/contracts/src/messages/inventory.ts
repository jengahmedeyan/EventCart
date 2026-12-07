import { z } from 'zod';
import { defineMessage } from '../envelope.js';
import { OrderLine, Uuid } from '../primitives.js';
import { TOPICS } from '../topics.js';

// ---- Commands (Order Service -> Inventory Service), key = orderId ----

export const ReserveInventoryV1 = defineMessage({
  type: 'ReserveInventory',
  version: 1,
  topic: TOPICS.inventoryCommands,
  data: z.object({
    orderId: Uuid,
    lines: z.array(OrderLine).min(1),
  }),
});

export const ReleaseInventoryV1 = defineMessage({
  type: 'ReleaseInventory',
  version: 1,
  topic: TOPICS.inventoryCommands,
  data: z.object({
    orderId: Uuid,
  }),
});

// ---- Events (Inventory Service -> Order Service), key = orderId ----

export const INVENTORY_REJECTION_REASONS = ['INSUFFICIENT_STOCK', 'UNKNOWN_PRODUCT', 'ORDER_CANCELLED'] as const;
export const InventoryRejectionReason = z.enum(INVENTORY_REJECTION_REASONS);
export type InventoryRejectionReason = z.infer<typeof InventoryRejectionReason>;

export const InventoryReservedV1 = defineMessage({
  type: 'InventoryReserved',
  version: 1,
  topic: TOPICS.inventoryEvents,
  data: z.object({
    orderId: Uuid,
    lines: z.array(OrderLine).min(1),
  }),
});

export const InventoryRejectedV1 = defineMessage({
  type: 'InventoryRejected',
  version: 1,
  topic: TOPICS.inventoryEvents,
  data: z.object({
    orderId: Uuid,
    reason: InventoryRejectionReason,
    /** The products that caused the rejection (empty for ORDER_CANCELLED). */
    productIds: z.array(Uuid),
  }),
});

export const InventoryReleasedV1 = defineMessage({
  type: 'InventoryReleased',
  version: 1,
  topic: TOPICS.inventoryEvents,
  data: z.object({
    orderId: Uuid,
    /** false when the release arrived before any reservation (a "tombstone" was recorded). */
    hadReservation: z.boolean(),
  }),
});
