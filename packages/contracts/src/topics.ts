/**
 * Topic and consumer-group names. These are the single source of truth for names.
 * Topic *settings* (partitions, retention, compaction) live in infra/kafka/create-topics.sh,
 * and a unit test checks that the script creates every name defined here.
 */

export const TOPICS = {
  productsEvents: 'products.events',
  ordersEvents: 'orders.events',
  inventoryCommands: 'inventory.commands',
  inventoryEvents: 'inventory.events',
  paymentsCommands: 'payments.commands',
  paymentsEvents: 'payments.events',
} as const;

export type TopicName = (typeof TOPICS)[keyof typeof TOPICS];

/** Consumer groups are named `<service>.<purpose>`. */
export const CONSUMER_GROUPS = {
  orderSaga: 'order-service.saga',
  orderProductProjection: 'order-service.product-projection',
  inventoryCommands: 'inventory-service.commands',
  inventoryProductCatalog: 'inventory-service.product-catalog',
  paymentCommands: 'payment-service.commands',
  notificationOrderEvents: 'notification-service.order-events',
} as const;

export type ConsumerGroup = (typeof CONSUMER_GROUPS)[keyof typeof CONSUMER_GROUPS];

/** Which topics each consumer group reads. */
export const SUBSCRIPTIONS: Readonly<Record<ConsumerGroup, readonly TopicName[]>> = {
  'order-service.saga': [TOPICS.inventoryEvents, TOPICS.paymentsEvents],
  'order-service.product-projection': [TOPICS.productsEvents],
  'inventory-service.commands': [TOPICS.inventoryCommands],
  'inventory-service.product-catalog': [TOPICS.productsEvents],
  'payment-service.commands': [TOPICS.paymentsCommands],
  'notification-service.order-events': [TOPICS.ordersEvents],
};

/** Retry tiers, used from Phase 8. Tier 1 waits 5 s, tier 2 waits 30 s. */
export const RETRY_TIERS = [
  { tier: 1, delayMs: 5_000 },
  { tier: 2, delayMs: 30_000 },
] as const;

export type RetryTier = (typeof RETRY_TIERS)[number]['tier'];

export function retryTopic(group: ConsumerGroup, tier: RetryTier): string {
  return `${group}.retry.${tier}`;
}

export function deadLetterTopic(group: ConsumerGroup): string {
  return `${group}.dlt`;
}

/** The group that consumes a group's retry topics. */
export function retryConsumerGroup(group: ConsumerGroup): string {
  return `${group}.retry`;
}

/** The group the DLT replay script uses, so nothing is replayed twice. */
export function deadLetterReplayGroup(group: ConsumerGroup): string {
  return `${group}.dlt-replay`;
}

/** Every topic name the system uses: main, retry and dead-letter topics. */
export function allTopicNames(): string[] {
  const groups = Object.values(CONSUMER_GROUPS);
  return [
    ...Object.values(TOPICS),
    ...groups.flatMap((group) => RETRY_TIERS.map(({ tier }) => retryTopic(group, tier))),
    ...groups.map((group) => deadLetterTopic(group)),
  ];
}
