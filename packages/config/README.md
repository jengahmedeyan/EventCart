# @eventcart/config

Reads environment variables through a Zod schema at startup. A service with a missing or invalid
variable **refuses to start** and lists every problem at once, without printing any values (they
may be secrets).

```ts
import { z } from 'zod';
import { commonEnv, databaseEnv, httpEnv, kafkaEnv, loadConfig } from '@eventcart/config';

export const config = loadConfig(z.object({ ...commonEnv, ...kafkaEnv, ...databaseEnv, ...httpEnv }));
config.KAFKA_BROKERS; // string[]
config.HTTP_PORT;     // number
```

Tests: `pnpm --filter @eventcart/config test:unit`
