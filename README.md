# @partyhub/events

Shared TypeScript RabbitMQ client and typed domain event contracts for **PartyHub** microservices.

## Features

- Typed `EventEnvelope<T>` (`id`, `type`, `occurredAt`, `version`, `data`)
- Persistent publishing (`deliveryMode: 2`) with RabbitMQ publisher confirms (`createConfirmChannel()`) to the `partyhub.events` topic exchange
- Automatic exponential-backoff reconnect on connection/channel drops
- Consumer deduplication via pluggable `IdempotencyStore` (in-memory default; swap for PostgreSQL in production)
- Dead-letter routing (`nack` without requeue to `partyhub.dlx` → `partyhub.dlq`) on handler failure

## Installation

Install directly from GitHub using a release tag:

```bash
npm install "github:M7011E-PartyHub/partyhub-events#v1.0.0"
```

## Quick Start

### Publishing an Event

```ts
import { EventBus, ROUTING_KEYS } from "@partyhub/events";

const bus = new EventBus({ url: process.env.RABBITMQ_URL! });
await bus.connect();

await bus.publish(ROUTING_KEYS.GAME_FINISHED, {
  gameId: "game-123",
  roomCode: "ABCDE",
  gameType: "trivia",
  players: [{ userId: "user-1", score: 1200, rank: 1 }],
  startedAt: new Date().toISOString(),
  finishedAt: new Date().toISOString(),
});
```

### Consuming an Event

```ts
import { EventBus, QUEUES } from "@partyhub/events";

const bus = new EventBus({
  url: process.env.RABBITMQ_URL!,
  idempotencyStore: customPgIdempotencyStore,
});
await bus.connect();

await bus.subscribe(QUEUES.STATS_GAME_FINISHED, async (envelope) => {
  console.log("Received game.finished:", envelope.id, envelope.data);
});
```

## RabbitMQ Topology

`@partyhub/events` asserts the `partyhub.events` topic exchange on connect, and relies on the durable queues, bindings, and dead-letter routing pre-declared by RabbitMQ's `definitions.json` on startup.

The source of truth for the cluster topology lives in [`Infrastructure/manifests/rabbitmq/definitions.example.json`](https://github.com/M7011E-PartyHub/Infrastructure/blob/main/manifests/rabbitmq/definitions.example.json).

### Exchanges

| Exchange | Type | Durable | Purpose |
| :--- | :--- | :--- | :--- |
| `partyhub.events` | `topic` | Yes | Main event bus for all domain events |
| `partyhub.dlx` | `fanout` | Yes | Dead Letter Exchange for rejected/failed messages |

### Queues & Bindings

| Queue | Source Exchange | Routing Key | Dead Letter Exchange | Consumer |
| :--- | :--- | :--- | :--- | :--- |
| `stats.game-finished` | `partyhub.events` | `game.finished` | `partyhub.dlx` | `stats-service` |
| `stats.user-deleted` | `partyhub.events` | `user.deleted` | `partyhub.dlx` | `stats-service` |
| `content.user-deleted` | `partyhub.events` | `user.deleted` | `partyhub.dlx` | `content-service` |
| `partyhub.dlq` | `partyhub.dlx` | *(fanout)* | — | Manual inspection / replay |

> All queue and routing key constants are exported from `src/types.ts` (`EXCHANGE_NAME`, `ROUTING_KEYS`, `QUEUES`) and must stay in sync with `definitions.example.json`.

## Local Development & Verification

```bash
npm install
npm run build

# With RabbitMQ reachable at RABBITMQ_URL (default: amqp://partyhub:password@localhost:5672):
npm run example:consumer   # Terminal 1
npm run example:publisher  # Terminal 2
```
