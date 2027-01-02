import amqplib, { ConfirmChannel, ConsumeMessage } from "amqplib";
import { randomUUID } from "crypto";
import {
  EXCHANGE_NAME,
  EventEnvelope,
  EventPayloadMap,
  EventType,
} from "./types";
import { IdempotencyStore, InMemoryIdempotencyStore } from "./idempotency";

// Infer the connection type directly from amqplib.connect() to stay compatible across @types/amqplib versions
type AmqpConnection = Awaited<ReturnType<typeof amqplib.connect>>;

/** Configuration options for creating an EventBus instance. */
export interface EventBusOptions {
  /** AMQP connection URL */
  url: string;
  /** Topic exchange name to publish to. */
  exchange?: string;
  /** Store used to skip duplicate event IDs. */
  idempotencyStore?: IdempotencyStore;
  /** Upper bound (in ms) for exponential-backoff reconnect delays. */
  maxReconnectDelayMs?: number;
}

/** Internal record kept so subscriptions can be automatically re-attached after a reconnect. */
interface SubscriptionRecord {
  queue: string;
  handler: (envelope: EventEnvelope<any>) => Promise<void>;
}

/**
 * RabbitMQ event bus wrapper for PartyHub microservices.
 */
export class EventBus {
  private readonly url: string;
  private readonly exchange: string;
  private readonly idempotency: IdempotencyStore;
  private readonly maxReconnectDelayMs: number;

  private connection: AmqpConnection | null = null;
  private channel: ConfirmChannel | null = null;
  private isClosing = false;
  private reconnectAttempts = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private readonly subscriptions: SubscriptionRecord[] = [];

  constructor(options: EventBusOptions) {
    this.url = options.url;
    this.exchange = options.exchange ?? EXCHANGE_NAME;
    this.idempotency = options.idempotencyStore ?? new InMemoryIdempotencyStore();
    this.maxReconnectDelayMs = options.maxReconnectDelayMs ?? 15_000;
  }

  /**
   * Opens the RabbitMQ connection and channel, verifies the topic exchange,
   * sets fair-dispatch prefetch, and re-attaches any registered subscriptions.
   */
  async connect(): Promise<void> {
    this.isClosing = false;
    const conn = await amqplib.connect(this.url);

    try {
      const ch = await conn.createConfirmChannel();

      // Attach channel listeners immediately; unhandled channel "error" events crash Node
      ch.on("error", (err) => {
        console.error("[EventBus] Channel error:", err.message);
      });

      ch.on("close", () => {
        // Only clear this.channel if it hasn't already been replaced by a newer reconnect
        if (this.channel === ch) {
          this.channel = null;
        }
      });

      // Ensure the durable topic exchange exists (matches RabbitMQ definitions.json)
      await ch.assertExchange(this.exchange, "topic", { durable: true });

      // Limit each consumer to 1 unacknowledged message at a time for fair dispatch across replicas
      await ch.prefetch(1);

      this.connection = conn;
      this.channel = ch;
      this.reconnectAttempts = 0;

      conn.on("error", (err) => {
        console.error("[EventBus] Connection error:", err.message);
      });

      conn.on("close", () => {
        // Only clear references if this closing connection is still the active one
        if (this.connection === conn) {
          this.connection = null;
          this.channel = null;
        }
        // Trigger auto-reconnect unless close() was called intentionally
        if (!this.isClosing) {
          this.scheduleReconnect();
        }
      });

      // Re-register all active consumers after a reconnect
      for (const sub of this.subscriptions) {
        await this.attachConsumer(sub);
      }
    } catch (err) {
      // Prevent leaking an open TCP connection if channel/exchange setup fails mid-connect
      await conn.close().catch(() => {});
      throw err;
    }
  }

  /**
   * Wraps `data` in a typed EventEnvelope and publishes it persistently
   * to the topic exchange using the event `type` as the routing key.
   */
  async publish<T extends EventType>(
    type: T,
    data: EventPayloadMap[T],
    version = 1
  ): Promise<EventEnvelope<EventPayloadMap[T]>> {
    if (!this.channel) {
      throw new Error("EventBus is not connected. Call connect() first.");
    }

    const envelope: EventEnvelope<EventPayloadMap[T]> = {
      id: randomUUID(),
      type,
      occurredAt: new Date().toISOString(),
      version,
      data,
    };

    const ch = this.channel;
    const payload = Buffer.from(JSON.stringify(envelope));

    await new Promise<void>((resolve, reject) => {
      ch.publish(
        this.exchange,
        type,
        payload,
        {
          persistent: true, // Writes message to disk so it survives RabbitMQ restarts
          contentType: "application/json",
          messageId: envelope.id,
        },
        (err) => {
          if (err) {
            reject(err);
          } else {
            resolve();
          }
        }
      );
    });

    return envelope;
  }

  /**
   * Registers a handler for a durable queue.
   * Safe to call before or after connect()—subscriptions are stored and re-attached on reconnect.
   */
  async subscribe<T extends EventType>(
    queue: string,
    handler: (envelope: EventEnvelope<EventPayloadMap[T]>) => Promise<void>
  ): Promise<void> {
    const record: SubscriptionRecord = { queue, handler };
    this.subscriptions.push(record);

    if (this.channel) {
      await this.attachConsumer(record);
    }
  }

  /**
   * Gracefully shuts down the bus, cancelling any pending reconnect timer
   * so the client does not come back to life after closing.
   */
  async close(): Promise<void> {
    this.isClosing = true;

    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    await this.channel?.close().catch(() => {});
    await this.connection?.close().catch(() => {});
    this.channel = null;
    this.connection = null;
  }

  /**
   * Starts consuming messages from a queue on the current channel.
   * Handles JSON parsing, idempotency deduplication, ack on success, and DLQ nack on failure.
   */
  private async attachConsumer(sub: SubscriptionRecord): Promise<void> {
    // Capture the channel reference for this consumer; acking/nacking a delivery tag
    // on a newer channel after a reconnect causes RabbitMQ to close the channel
    const ch = this.channel;
    if (!ch) return;

    await ch.consume(sub.queue, async (msg: ConsumeMessage | null) => {
      // RabbitMQ passes null if the consumer is cancelled by the broker
      if (!msg) return;

      try {
        const envelope = JSON.parse(msg.content.toString()) as EventEnvelope;

        // Idempotency guard: acknowledge and skip events we have already processed
        if (await this.idempotency.has(envelope.id)) {
          ch.ack(msg);
          return;
        }

        await sub.handler(envelope);
        await this.idempotency.add(envelope.id);
        ch.ack(msg);
      } catch (err) {
        console.error(`[EventBus] Failed processing message on ${sub.queue}:`, err);

        // Reject without requeue (requeue = false) so RabbitMQ routes the message
        // to partyhub.dlx -> partyhub.dlq. Guarded so a closed channel never crashes Node.
        try {
          ch.nack(msg, false, false);
        } catch (nackErr) {
          console.error(
            "[EventBus] Failed to nack message (channel may be closed):",
            nackErr
          );
        }
      }
    });
  }

  /**
   * Schedules a single reconnect attempt using exponential backoff (1s, 2s, 4s, ... up to maxReconnectDelayMs).
   */
  private scheduleReconnect(): void {
    // Avoid scheduling overlapping reconnect timers
    if (this.reconnectTimer) return;

    this.reconnectAttempts += 1;
    const delay = Math.min(
      1000 * 2 ** (this.reconnectAttempts - 1),
      this.maxReconnectDelayMs
    );

    console.warn(
      `[EventBus] Reconnecting in ${delay}ms (attempt ${this.reconnectAttempts})...`
    );

    this.reconnectTimer = setTimeout(async () => {
      this.reconnectTimer = null;
      if (this.isClosing) return;

      try {
        await this.connect();
        console.info("[EventBus] Reconnected successfully.");
      } catch (err) {
        console.error("[EventBus] Reconnect failed:", (err as Error).message);
        if (!this.isClosing) {
          this.scheduleReconnect();
        }
      }
    }, delay);
  }
}