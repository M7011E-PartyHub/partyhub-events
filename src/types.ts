export const EXCHANGE_NAME = "partyhub.events";

export const ROUTING_KEYS = {
  GAME_FINISHED: "game.finished",
  USER_DELETED: "user.deleted",
} as const;

export const QUEUES = {
  STATS_GAME_FINISHED: "stats.game-finished",
  STATS_USER_DELETED: "stats.user-deleted",
  CONTENT_USER_DELETED: "content.user-deleted",
  DLQ: "partyhub.dlq",
} as const;

export interface EventEnvelope<TData = unknown> {
  id: string;
  type: EventType;
  occurredAt: string;
  version: number;
  data: TData;
}

export interface PlayerResult {
  userId?: string;
  guestId?: string;
  displayName?: string;
  score: number;
  rank: number;
}

export interface GameFinishedData {
  gameId: string;
  roomCode: string;
  gameType: string;
  players: PlayerResult[];
  startedAt: string;
  finishedAt: string;
}

export interface UserDeletedData {
  userId: string;
  deletedAt: string;
}

export interface EventPayloadMap {
  "game.finished": GameFinishedData;
  "user.deleted": UserDeletedData;
}

export type EventType = keyof EventPayloadMap;