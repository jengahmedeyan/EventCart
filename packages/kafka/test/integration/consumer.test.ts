import { uniqueName, waitFor } from '@eventcart/testing';
import { describe, expect, it } from 'vitest';
import { commitMessage, createProducer, groupLag } from '../../src/index.js';
import { type ReceivedMessage, type TrackedConsumer, toReceived, trackedConsumer, useKafka } from './support.js';

const kafka = useKafka();

async function produce(topic: string, messages: { key: string; value: string }[]) {
  const producer = createProducer(kafka.kafka);
  await producer.connect();
  try {
    for (const message of messages) await producer.send({ topic, messages: [message] });
  } finally {
    await producer.disconnect();
  }
}

/** Starts a tracked consumer whose handler ignores messages: for assignment tests. */
async function startIdleMember(topic: string, groupId: string): Promise<TrackedConsumer> {
  const member = trackedConsumer(kafka.kafka, groupId);
  await member.consumer.connect();
  kafka.closeLater(() => member.consumer.disconnect());
  await member.consumer.subscribe({ topics: [topic] });
  await member.consumer.run({ eachMessage: async () => {} });
  return member;
}

/** Waits until the members' assignments add up to `partitions` with the given sizes (in any order). */
async function waitForSizes(members: TrackedConsumer[], expectedSizes: number[], description: string) {
  const sorted = (sizes: number[]) => [...sizes].sort((a, b) => a - b).join(',');
  await waitFor(() => sorted(members.map((member) => member.assigned.size)) === sorted(expectedSizes), {
    timeoutMs: 30_000,
    description: `${description} (now ${members.map((member) => member.assigned.size).join('/')})`,
  });
}

describe('consumer groups', () => {
  it('spreads 3 partitions over 1, 2, 3 and 4 instances; the 4th instance gets nothing', async () => {
    const topic = await kafka.createTopic('group', 3);
    const groupId = uniqueName('group');

    const first = await startIdleMember(topic, groupId);
    await waitForSizes([first], [3], '1 instance owns all 3');

    const second = await startIdleMember(topic, groupId);
    await waitForSizes([first, second], [1, 2], '2 instances split 2 + 1');

    const third = await startIdleMember(topic, groupId);
    await waitForSizes([first, second, third], [1, 1, 1], '3 instances get 1 each');

    const fourth = await startIdleMember(topic, groupId);
    // Wait for the 4th to have joined (it receives an empty assignment), then check nobody moved.
    await waitFor(() => fourth.events.length > 0 || undefined, { timeoutMs: 30_000, description: '4th instance joined' });
    await waitForSizes([first, second, third, fourth], [0, 1, 1, 1], 'the 4th instance is idle');

    // With cooperative-sticky, a joining instance never takes partitions away from everyone:
    // the first instance only ever LOST partitions, it was never emptied and refilled.
    expect(first.events.filter((event) => event.type === 'revoked').flatMap((event) => event.partitions).length).toBe(2);

    // A clean shutdown leaves the group immediately and its partition moves to someone else.
    await first.consumer.disconnect();
    await waitForSizes([second, third, fourth], [1, 1, 1], 'the idle instance takes over');
  });
});

describe('offsets and crashes (1 partition, messages m0, m1, m2)', () => {
  const MESSAGES = ['m0', 'm1', 'm2'].map((value) => ({ key: 'order-A', value }));

  async function setUp(prefix: string) {
    const topic = await kafka.createTopic(prefix, 1);
    await produce(topic, MESSAGES);
    return { topic, groupId: uniqueName(prefix) };
  }

  /**
   * Runs one consumer instance. `handle` decides what happens to each message. Returns the
   * consumer and a promise that resolves when the handler signals it is done ("crashed" or finished).
   */
  async function runInstance(topic: string, groupId: string, handle: (message: ReceivedMessage, commit: () => Promise<void>) => Promise<'continue' | 'stop'>) {
    const { consumer } = trackedConsumer(kafka.kafka, groupId);
    await consumer.connect();
    await consumer.subscribe({ topics: [topic] });
    let stopped = false;
    let signalStopped!: () => void;
    const stoppedPromise = new Promise<void>((resolve) => (signalStopped = resolve));
    await consumer.run({
      eachMessage: async ({ partition, message }) => {
        // After a "crash" the process would be gone: it processes and commits nothing more.
        if (stopped) return;
        const received = toReceived(partition, message);
        const outcome = await handle(received, () => commitMessage(consumer, topic, partition, message.offset));
        if (outcome === 'stop') {
          stopped = true;
          signalStopped();
        }
      },
    });
    return { consumer, stopped: stoppedPromise };
  }

  async function committedOffset(topic: string, groupId: string) {
    const [lag] = await groupLag(kafka.admin, groupId, topic);
    return lag;
  }

  it('process, then commit: a crash between the two delivers the message AGAIN (at-least-once)', async () => {
    const { topic, groupId } = await setUp('crash.after-process');
    const processed: string[] = [];

    // Instance A processes m0 and commits, then processes m1 and "crashes" before committing it.
    const a = await runInstance(topic, groupId, async (message, commit) => {
      processed.push(`A:${message.value}`);
      if (message.value === 'm1') return 'stop';
      await commit();
      return 'continue';
    });
    await a.stopped;
    await a.consumer.disconnect();
    expect(await committedOffset(topic, groupId)).toMatchObject({ committed: '1', end: '3', lag: 2 });

    // Instance B (same group) starts at the committed offset: m1 again, then m2.
    const b = await runInstance(topic, groupId, async (message, commit) => {
      processed.push(`B:${message.value}`);
      await commit();
      return message.value === 'm2' ? 'stop' : 'continue';
    });
    await b.stopped;
    await b.consumer.disconnect();

    expect(processed).toEqual(['A:m0', 'A:m1', 'B:m1', 'B:m2']); // m1 was processed twice
    expect(await committedOffset(topic, groupId)).toMatchObject({ committed: '3', lag: 0 });
  });

  it('commit, then process: a crash between the two LOSES the message (at-most-once)', async () => {
    const { topic, groupId } = await setUp('crash.before-process');
    const processed: string[] = [];

    // Instance A commits each message first. It commits m1, then crashes before processing it.
    const a = await runInstance(topic, groupId, async (message, commit) => {
      await commit();
      if (message.value === 'm1') return 'stop';
      processed.push(`A:${message.value}`);
      return 'continue';
    });
    await a.stopped;
    await a.consumer.disconnect();
    expect(await committedOffset(topic, groupId)).toMatchObject({ committed: '2', lag: 1 });

    const b = await runInstance(topic, groupId, async (message, commit) => {
      await commit();
      processed.push(`B:${message.value}`);
      return message.value === 'm2' ? 'stop' : 'continue';
    });
    await b.stopped;
    await b.consumer.disconnect();

    expect(processed).toEqual(['A:m0', 'B:m2']); // nobody ever processed m1
  });

  it('never committing means a restarted group starts from the beginning again', async () => {
    const { topic, groupId } = await setUp('no-commit');
    const seen: string[] = [];
    for (const instance of ['A', 'B']) {
      const run = await runInstance(topic, groupId, async (message) => {
        seen.push(`${instance}:${message.value}`);
        return message.value === 'm2' ? 'stop' : 'continue';
      });
      await run.stopped;
      await run.consumer.disconnect();
    }
    expect(seen).toEqual(['A:m0', 'A:m1', 'A:m2', 'B:m0', 'B:m1', 'B:m2']);
    expect(await committedOffset(topic, groupId)).toMatchObject({ committed: null, lag: 3 });
  });
});
