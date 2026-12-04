import { EventBus, QUEUES } from "../src";

const url = process.env.RABBITMQ_URL ?? "amqp://partyhub:password@localhost:5672";

async function main() {
  const bus = new EventBus({ url });
  await bus.connect();
  console.log("Consumer connected. Waiting for game.finished events...");

  await bus.subscribe<"game.finished">(QUEUES.STATS_GAME_FINISHED, async (event) => {
    console.log("Received event:", JSON.stringify(event, null, 2));
  });
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});