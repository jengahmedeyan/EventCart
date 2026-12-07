import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import {
  CONSUMER_GROUPS,
  MESSAGE_DEFINITIONS,
  SUBSCRIPTIONS,
  TOPICS,
  allTopicNames,
  deadLetterTopic,
  retryTopic,
} from '../../src/index.js';

const createTopicsScript = readFileSync(
  new URL('../../../../infra/kafka/create-topics.sh', import.meta.url),
  'utf8',
);

describe('topic names', () => {
  it('builds retry and dead-letter names from the consumer group', () => {
    expect(retryTopic(CONSUMER_GROUPS.inventoryCommands, 1)).toBe('inventory-service.commands.retry.1');
    expect(deadLetterTopic(CONSUMER_GROUPS.orderSaga)).toBe('order-service.saga.dlt');
  });

  it('lists 6 main topics + 2 retry topics and 1 DLT per consumer group', () => {
    const groups = Object.keys(CONSUMER_GROUPS).length;
    expect(allTopicNames()).toHaveLength(6 + groups * 3);
    expect(new Set(allTopicNames()).size).toBe(allTopicNames().length);
  });

  it('every consumer group subscribes only to topics that carry at least one message type', () => {
    const topicsWithMessages = new Set(MESSAGE_DEFINITIONS.map((definition) => definition.topic));
    for (const topics of Object.values(SUBSCRIPTIONS)) {
      for (const topic of topics) expect(topicsWithMessages).toContain(topic);
    }
  });

  it('every main topic has at least one consumer group', () => {
    const subscribed = new Set(Object.values(SUBSCRIPTIONS).flat());
    for (const topic of Object.values(TOPICS)) expect(subscribed).toContain(topic);
  });
});

describe('infra/kafka/create-topics.sh', () => {
  it('creates every main topic', () => {
    for (const topic of Object.values(TOPICS)) {
      expect(createTopicsScript).toMatch(new RegExp(`^topic\\s+${topic.replaceAll('.', '\\.')}\\s`, 'm'));
    }
  });

  it('creates retry and dead-letter topics for every consumer group', () => {
    for (const group of Object.values(CONSUMER_GROUPS)) {
      expect(createTopicsScript).toContain(group);
    }
  });
});
