const { Kafka } = require("kafkajs");

const kafka = new Kafka({
  clientId: "event-cart",
  brokers: ["localhost:9092"],
});

const createProducer = () => kafka.producer();
const createConsumer = (groupId) => kafka.consumer({ groupId });

module.exports = {
  createProducer,
  createConsumer,
};
