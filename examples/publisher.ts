import { EventBus, ROUTING_KEYS } from "../src";

const url = process.env.RABBITMQ_URL ?? "amqp://partyhub:password@localhost:5672";

async function main() {
  const bus = new EventBus({ url });
  await bus.connect();

  const published = await bus.publish(ROUTING_KEYS.GAME_FINISHED, {
    gameId: "game-test-001",
    roomCode: "ABCDE",
    gameType: "trivia",
    players: [
      { userId: "user-1", score: 1200, rank: 1 },
      { guestId: "guest-99", score: 850, rank: 2 },
    ],
    startedAt: new Date(Date.now() - 60_000).toISOString(),
    finishedAt: new Date().toISOString(),
  });

  console.log("Published event:", published.id);
  await bus.close();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});