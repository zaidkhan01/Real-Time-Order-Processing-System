const express = require("express");
const { createProducer } = require("../../shared/kafka/client");
const buildEvent = require("../../shared/kafka/eventBuilder");
const EVENTS = require("../../shared/types/events");

const app = express();
app.use(express.json());

const producer = createProducer();

async function startServer() {
  await producer.connect();

  app.post("/orders", async (req, res) => {
    const order = {
      orderId: Date.now(),
      items: req.body.items,
      status: "CREATED",
    };

    // Build proper event structure
    const event = buildEvent(EVENTS.ORDER_CREATED, order);

    // Publish event to Kafka
    await producer.send({
      topic: EVENTS.ORDER_CREATED,
      messages: [{ value: JSON.stringify(event) }],
    });

    console.log("Order event sent:", event);

    res.json({ success: true, order });
  });

  app.listen(3001, () => {
    console.log("Order Service running on port 3001");
  });
}

startServer();