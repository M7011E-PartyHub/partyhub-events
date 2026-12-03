# partyhub-events

## RabbitMQ Topology

`@partyhub/events` asserts the `partyhub.events` topic exchange on connect, but relies on the durable queues, bindings, and dead-letter routing being pre-declared by RabbitMQ's `definitions.json` on startup.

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