export interface IdempotencyStore {
  has(eventId: string): Promise<boolean>;
  add(eventId: string): Promise<void>;
}

/**
 * Simple in-memory store with a size cap so it does not grow unbounded.
 * For production durability across pod restarts, pass a PostgreSQL-backed store.
 */
export class InMemoryIdempotencyStore implements IdempotencyStore {
  private readonly seen = new Set<string>();
  private readonly maxEntries: number;

  constructor(maxEntries = 10_000) {
    this.maxEntries = maxEntries;
  }

  async has(eventId: string): Promise<boolean> {
    return this.seen.has(eventId);
  }

  async add(eventId: string): Promise<void> {
    if (this.seen.size >= this.maxEntries) {
      const oldest = this.seen.values().next().value;
      if (oldest) this.seen.delete(oldest);
    }
    this.seen.add(eventId);
  }
}