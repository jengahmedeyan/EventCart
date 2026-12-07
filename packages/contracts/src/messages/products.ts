import { z } from 'zod';
import { defineVersionedMessage } from '../envelope.js';
import { Money, Uuid } from '../primitives.js';
import { TOPICS } from '../topics.js';

/**
 * A FULL snapshot of a product. Every product event carries the whole state, so a consumer never
 * needs older events, which is what makes products.events safe to compact.
 */
export const ProductSnapshot = z.object({
  productId: Uuid,
  name: z.string().min(1).max(200),
  description: z.string().max(2_000),
  price: Money,
  active: z.boolean(),
});
export type ProductSnapshot = z.infer<typeof ProductSnapshot>;

export const ProductCreatedV1 = defineVersionedMessage({
  type: 'ProductCreated',
  version: 1,
  topic: TOPICS.productsEvents,
  data: ProductSnapshot,
});

export const ProductUpdatedV1 = defineVersionedMessage({
  type: 'ProductUpdated',
  version: 1,
  topic: TOPICS.productsEvents,
  data: ProductSnapshot,
});
