# @eventcart/logger

Pino, configured once for every service: one JSON object per line, `"level":"info"` instead of
numbers, ISO timestamps, the service name, secrets redacted, and the **correlation context added
automatically**.

```ts
import { createLogger, runWithCorrelation } from '@eventcart/logger';

const logger = createLogger({ service: 'order-service', level: 'info' });

await runWithCorrelation({ correlationId, causationId: message.messageId, messageId: message.messageId }, async () => {
  logger.info({ orderId }, 'reserving stock'); // includes correlationId, causationId, messageId
  await somethingAsync();                      // still included after await
});
```

`runWithCorrelation` uses Node's `AsyncLocalStorage`. The context follows the async work that
started inside the callback, so you never pass IDs through every function.

Human-readable output while developing: `<command> | pnpm dlx pino-pretty`.

Tests: `pnpm --filter @eventcart/logger test:unit`
