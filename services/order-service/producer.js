const kafka = require("../../shared/kafka/client");
const buildEvent = require("../../shared/kafka/eventBuilder");

const event = buildEvent("order.created", order);


async function testProducer() {
  const producer = kafka.producer();

  await producer.connect();

  await producer.send({
    topic: "order.created",
    messages: [{ value: JSON.stringify(event) }],
  });

  console.log("Message sent!");

  await producer.disconnect();
}

testProducer();
