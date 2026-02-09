const { createConsumer, createProducer } = require("../../shared/kafka/client");
const buildEvent = require("../../shared/kafka/eventBuilder");
const EVENTS = require("../../shared/types/events");

async function startInventoryService() {

  const consumer = createConsumer("inventory-group");
  const producer = createProducer();

  await consumer.connect();
  await producer.connect();

  await consumer.subscribe({
    topic: EVENTS.ORDER_CREATED,
    fromBeginning: true,
  });

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const parsed = JSON.parse(message.value.toString());
        
        // Handle both old format (plain order) and new format (event with payload)
        const orderData = parsed.payload || parsed;

        console.log("Inventory received:", orderData);

        if (!orderData || !orderData.orderId) {
          console.warn("Invalid event received - missing orderId:", parsed);
          return;
        }

        // Simulate inventory reservation
        const newEvent = buildEvent(
          EVENTS.INVENTORY_RESERVED,
          {
            orderId: orderData.orderId,
            status: "INVENTORY_RESERVED",
          }
        );

        await producer.send({
          topic: EVENTS.INVENTORY_RESERVED,
          messages: [{ value: JSON.stringify(newEvent) }],
        });

        console.log("Inventory reserved → event sent");
      } catch (error) {
        console.error("Error processing message:", error);
        // Don't crash the consumer, just log and continue
      }
    },
  });
}

startInventoryService();