import amqplib, { Channel, ConsumeMessage } from "amqplib";
import { randomUUID } from "crypto";
import {
  EXCHANGE_NAME,
  EventEnvelope,
  EventPayloadMap,
  EventType,
} from "./types";
import { IdempotencyStore, InMemoryIdempotencyStore } from "./idempotency";

type AmqpConnection = Awaited<ReturnType<typeof amqplib.connect>>;

export interface EventBusOptions {
  url: string;
  exchange?: string;
  idempotencyStore?: IdempotencyStore;
  maxReconnectDelayMs?: number;
}

interface SubscriptionRecord {
  queue: string;
  handler: (envelope: EventEnvelope<any>) => Promise<void>;
}

export class EventBus {
  private readonly url: string;
  private readonly exchange: string;
  private readonly idempotency: IdempotencyStore;
  private readonly maxReconnectDelayMs: number;

  private connection: AmqpConnection | null = null;
  private channel: Channel | null = null;
  private isClosing = false;
  private reconnectAttempts = 0;
  private readonly subscriptions: SubscriptionRecord[] = [];

  constructor(options: EventBusOptions) {
    this.url = options.url;
    this.exchange = options.exchange ?? EXCHANGE_NAME;
    this.idempotency = options.idempotencyStore ?? new InMemoryIdempotencyStore();
    this.maxReconnectDelayMs = options.maxReconnectDelayMs ?? 15_000;
  }

  async connect(): Promise<void> {
    this.isClosing = false;
    const conn = await amqplib.connect(this.url);
    const ch = await conn.createChannel();

    // Ensure the topic exchange exists (matches RabbitMQ definitions.json)
    await ch.assertExchange(this.exchange, "topic", { durable: true });
    // Process one message at a time per consumer for fair dispatch
    await ch.prefetch(1);

    this.connection = conn;
    this.channel = ch;
    this.reconnectAttempts = 0;

    conn.on("error", (err) => {
      console.error("[EventBus] Connection error:", err.message);
    });

    conn.on("close", () => {
      this.connection = null;
      this.channel = null;
      if (!this.isClosing) {
        this.scheduleReconnect();
      }
    });

    // Re-attach any active subscriptions after a reconnect
    for (const sub of this.subscriptions) {
      await this.attachConsumer(sub);
    }
  }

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

    const payload = Buffer.from(JSON.stringify(envelope));
    this.channel.publish(this.exchange, type, payload, {
      persistent: true,
      contentType: "application/json",
      messageId: envelope.id,
    });

    return envelope;
  }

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

  async close(): Promise<void> {
    this.isClosing = true;
    await this.channel?.close().catch(() => {});
    await this.connection?.close().catch(() => {});
    this.channel = null;
    this.connection = null;
  }

  private async attachConsumer(sub: SubscriptionRecord): Promise<void> {
    if (!this.channel) return;

    await this.channel.consume(sub.queue, async (msg: ConsumeMessage | null) => {
      if (!msg || !this.channel) return;

      try {
        const envelope = JSON.parse(msg.content.toString()) as EventEnvelope;

        // Idempotency check: acknowledge and skip if already processed
        if (await this.idempotency.has(envelope.id)) {
          this.channel.ack(msg);
          return;
        }

        await sub.handler(envelope);
        await this.idempotency.add(envelope.id);
        this.channel.ack(msg);
      } catch (err) {
        console.error(`[EventBus] Failed processing message on ${sub.queue}:`, err);
        // requeue = false routes the failed message to partyhub.dlx -> partyhub.dlq
        this.channel.nack(msg, false, false);
      }
    });
  }

  private scheduleReconnect(): void {
    this.reconnectAttempts += 1;
    const delay = Math.min(
      1000 * 2 ** (this.reconnectAttempts - 1),
      this.maxReconnectDelayMs
    );

    console.warn(`[EventBus] Reconnecting in ${delay}ms (attempt ${this.reconnectAttempts})...`);
    setTimeout(async () => {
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