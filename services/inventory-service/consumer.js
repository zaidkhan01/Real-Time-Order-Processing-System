const { createConsumer } = require("../../shared/kafka/client");

async function startConsumer() {
  const consumer = createConsumer("inventory-group");

  await consumer.connect();
  await consumer.subscribe({
    topic: "order.created",
    fromBeginning: true,
  });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const order = JSON.parse(message.value.toString());

      console.log("Inventory received order:", order);
    },
  });
}

startConsumer();
