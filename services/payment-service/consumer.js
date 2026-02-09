const { createConsumer } = require("../../shared/kafka/client");
const EVENTS = require("../../shared/types/events");

async function startPaymentService() {

  const consumer = createConsumer("payment-group");

  await consumer.connect();

  await consumer.subscribe({
    topic: EVENTS.INVENTORY_RESERVED,
    fromBeginning: true,
  });

  await consumer.run({
    eachMessage: async ({ message }) => {

      const event = JSON.parse(message.value.toString());

      console.log("Payment processing for order:", event.payload.orderId);

      // Simulate payment success
      console.log("Payment completed!");
    },
  });
}

startPaymentService();
