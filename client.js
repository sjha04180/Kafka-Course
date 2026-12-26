const { Kafka } = require("kafkajs");

exports.kafka = new Kafka({
  clientId: "my-node-app",
  brokers: ["localhost:9092"],
});
