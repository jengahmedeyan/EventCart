import confluent, { type KafkaJS } from '@confluentinc/kafka-javascript';
import type { Logger } from '@eventcart/logger';

// The package is CommonJS; its named exports are reached through the default import.
const { Kafka: KafkaClass } = confluent.KafkaJS;

export type Kafka = KafkaJS.Kafka;
export type Producer = KafkaJS.Producer;
export type Consumer = KafkaJS.Consumer;
export type Admin = KafkaJS.Admin;

export interface CreateKafkaOptions {
  brokers: readonly string[];
  /** Shows up in broker logs and in `kafka-consumer-groups --describe`, e.g. "order-service". */
  clientId: string;
  logger: Logger;
}

/**
 * One Kafka object per process. It holds the shared settings; producers, consumers and admin
 * clients are created from it.
 *
 * Producer and consumer settings use librdkafka property names ('enable.idempotence', ...) rather
 * than the KafkaJS-style names, so every setting can be looked up in librdkafka's CONFIGURATION.md.
 * The connection settings below sit in the `kafkaJS` block because that is the only place the
 * client accepts a custom logger (it turns `brokers` into 'bootstrap.servers' and `clientId` into
 * 'client.id'). Side effect: the block switches the client to "KafkaJS compatibility" defaults,
 * which is why PRODUCER_DEFAULTS and CONSUMER_DEFAULTS set every value we rely on explicitly.
 */
export function createKafka(options: CreateKafkaOptions): Kafka {
  return new KafkaClass({
    kafkaJS: {
      brokers: [...options.brokers],
      clientId: options.clientId,
      logger: toClientLogger(options.logger),
    },
  });
}

/**
 * The client logs "Producer connected", "Received rebalance event ..." and similar at info level.
 * Those are useful when debugging and noisy otherwise, so they become debug lines. Warnings and
 * errors keep their level.
 */
function toClientLogger(logger: Logger): KafkaJS.Logger {
  const child = logger.child({ component: 'kafka-client' });
  const adapter: KafkaJS.Logger = {
    debug: (message, extra) => child.debug({ kafka: extra }, message),
    info: (message, extra) => child.debug({ kafka: extra }, message),
    warn: (message, extra) => child.warn({ kafka: extra }, message),
    error: (message, extra) => child.error({ kafka: extra }, message),
    namespace: () => adapter,
    // Pino's level decides what is written; the client's own level setting is ignored.
    setLogLevel: () => {},
  };
  return adapter;
}
