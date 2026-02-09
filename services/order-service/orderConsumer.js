const { createConsumer } = require("../../shared/kafka/client");
const EVENTS = require("../../shared/types/events");

async function startOrderConsumer() {

  const consumer = createConsumer("order-group");

  await consumer.connect();

  await consumer.subscribe({
    topic: EVENTS.INVENTORY_RESERVED,
    fromBeginning: true,
  });

  await consumer.subscribe({
    topic: EVENTS.PAYMENT_COMPLETED,
    fromBeginning: true,
  });

  await consumer.run({
    eachMessage: async ({ topic, message }) => {

      const event = JSON.parse(message.value.toString());

      if (topic === EVENTS.INVENTORY_RESERVED) {
        console.log("Order updating → inventory reserved");
      }

      if (topic === EVENTS.PAYMENT_COMPLETED) {
        console.log("Order updating → payment completed");
      }
    },
  });
}

startOrderConsumer();
