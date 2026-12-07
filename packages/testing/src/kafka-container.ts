import { GenericContainer, type StartedTestContainer, Wait } from 'testcontainers';

/** The same image as infra/compose.yaml, so tests run against the broker we develop with. */
export const KAFKA_IMAGE = 'apache/kafka:4.3.2';

const EXTERNAL_PORT = 9092; // for clients on the host (the tests)
const INTERNAL_PORT = 9093; // for tools running inside the container (the Java CLI)
const CONTROLLER_PORT = 9094;
const START_SCRIPT = '/tmp/start-kafka.sh';
const WAITING_MESSAGE = 'waiting for start script';

export interface StartedKafka {
  /** Bootstrap address for clients on this machine, e.g. ["localhost:55012"]. */
  brokers: string[];
  container: StartedTestContainer;
  /** Runs a Kafka CLI tool inside the container, e.g. runKafkaTool('topics', ['--list']). */
  runKafkaTool(tool: string, args: string[], input?: string): Promise<string>;
  stop(): Promise<void>;
}

/**
 * Starts a single-node KRaft broker in Docker.
 *
 * The hard part is the advertised listener (docs/phases/phase-02.md): clients must be told
 * "localhost:<random port Docker picked>", and that port is only known after the container has
 * started. So the container starts with a tiny shell loop that waits for a start script. Once the
 * port is known we copy in a script that sets KAFKA_ADVERTISED_LISTENERS and launches the broker.
 * (The official @testcontainers/kafka module does the same, but only for Confluent's image.)
 */
export async function startKafka(): Promise<StartedKafka> {
  const container = await new GenericContainer(KAFKA_IMAGE)
    .withExposedPorts(EXTERNAL_PORT)
    .withEnvironment({
      CLUSTER_ID: 'TestcontainersKafka01',
      KAFKA_NODE_ID: '1',
      KAFKA_PROCESS_ROLES: 'broker,controller',
      KAFKA_CONTROLLER_QUORUM_VOTERS: `1@localhost:${CONTROLLER_PORT}`,
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER',
      KAFKA_LISTENERS: `EXTERNAL://0.0.0.0:${EXTERNAL_PORT},INTERNAL://0.0.0.0:${INTERNAL_PORT},CONTROLLER://0.0.0.0:${CONTROLLER_PORT}`,
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'EXTERNAL:PLAINTEXT,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT',
      KAFKA_INTER_BROKER_LISTENER_NAME: 'INTERNAL',
      // Same broker rules as compose: no accidental topics, internal topics with RF 1.
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'false',
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: '1',
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: '1',
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: '1',
      KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR: '1',
      KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR: '1',
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: '0',
      KAFKA_HEAP_OPTS: '-Xms256m -Xmx512m',
    })
    .withEntrypoint(['sh'])
    .withCommand(['-c', `echo '${WAITING_MESSAGE}'; while [ ! -f ${START_SCRIPT} ]; do sleep 0.1; done; exec ${START_SCRIPT}`])
    .withWaitStrategy(Wait.forLogMessage(WAITING_MESSAGE))
    .withStartupTimeout(120_000)
    .start();

  const host = container.getHost();
  const port = container.getMappedPort(EXTERNAL_PORT);
  const script = [
    '#!/bin/bash',
    `export KAFKA_ADVERTISED_LISTENERS=EXTERNAL://${host}:${port},INTERNAL://localhost:${INTERNAL_PORT}`,
    // The image's normal entrypoint and command.
    'exec /__cacert_entrypoint.sh /etc/kafka/docker/run',
  ].join('\n');
  await container.copyContentToContainer([{ content: script, target: START_SCRIPT, mode: 0o755 }]);
  await waitForLogLine(container, /Kafka Server started/, 120_000);

  const runKafkaTool = async (tool: string, args: string[], input?: string): Promise<string> => {
    const command = [`/opt/kafka/bin/kafka-${tool}.sh`, '--bootstrap-server', `localhost:${INTERNAL_PORT}`, ...args];
    // exec has no stdin, so input is piped through a shell.
    const shell = input === undefined ? command : ['sh', '-c', `printf '%s' "$INPUT" | ${command.join(' ')}`];
    const result = await container.exec(shell, { env: input === undefined ? {} : { INPUT: input } });
    if (result.exitCode !== 0) throw new Error(`kafka-${tool} failed (${result.exitCode}): ${result.output}`);
    return result.stdout;
  };

  return {
    brokers: [`${host}:${port}`],
    container,
    runKafkaTool,
    stop: async () => {
      await container.stop();
    },
  };
}

async function waitForLogLine(container: StartedTestContainer, pattern: RegExp, timeoutMs: number): Promise<void> {
  const stream = await container.logs();
  await new Promise<void>((resolve, reject) => {
    let seen = '';
    const timer = setTimeout(() => {
      stream.destroy();
      reject(new Error(`Kafka did not log ${pattern} within ${timeoutMs} ms. Last output:\n${seen.slice(-2000)}`));
    }, timeoutMs);
    stream.on('data', (chunk: Buffer | string) => {
      seen += chunk.toString();
      if (pattern.test(seen)) {
        clearTimeout(timer);
        stream.destroy();
        resolve();
      }
    });
    stream.on('error', (error: Error) => {
      clearTimeout(timer);
      reject(error);
    });
  });
}
