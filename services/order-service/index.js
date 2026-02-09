const express = require("express");
const dotenv = require("dotenv");
const { createProducer } = require("../../shared/kafka/client");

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

    // Publish event to Kafka
    await producer.send({
      topic: "order.created",
      messages: [{ value: JSON.stringify(order) }],
    });

    console.log("Order event sent:", order);

    res.json({ success: true, order });
  });

  app.listen(3001, () => {
    console.log("Order Service running on port 3001");
  });
}

startServer();
