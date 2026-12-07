# @eventcart/testing

Helpers for integration tests. A dev dependency only: never import it from service code.

```ts
import { startKafka, uniqueName, waitFor } from '@eventcart/testing';

const kafka = await startKafka();          // apache/kafka:4.3.2 in Docker, single KRaft node
kafka.brokers;                             // ["localhost:55012"]: give this to createKafka
await kafka.runKafkaTool('topics', ['--list']);   // Java CLI tools inside the container
await kafka.stop();

const topic = uniqueName('orders');        // "orders.3f9c2a1b": tests never share topics
await waitFor(() => received.length === 3, { description: '3 messages' });
```

`startKafka` uses the same image as `infra/compose.yaml` and the same broker rules: no topic
auto-creation, replication factor 1 for internal topics. The official `@testcontainers/kafka`
module only supports Confluent's image, so this package starts the broker itself with the same
trick that module uses: the container waits for a start script, which sets the advertised
listener once Docker has picked the host port.

`waitFor` polls until a condition holds. Use it instead of fixed sleeps: messaging tests that
sleep are slow and still flaky.
