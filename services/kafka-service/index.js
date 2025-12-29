import { Kafka } from "kafkajs";
import { kafkaConstants } from "../constants/index.js";

const kafka = new Kafka({
  clientId: kafkaConstants.clientIds.KAFKA_SERVICE,
  brokers: kafkaConstants.brokers,
  retry: kafkaConstants.retry,
});

const admin = kafka.admin();

const run = async () => {
  try {
    // Create the admin client
    await admin.connect();
    console.log("Kafka admin connected");

    // Create a topic
    await admin.createTopics({
      topics: [
        { topic: kafkaConstants.topics.PAYMENT_SUCCESSFUL },
        { topic: kafkaConstants.topics.ORDER_SUCCESSFUL },
        { topic: kafkaConstants.topics.EMAIL_SUCCESSFUL },
      ],
    });

    console.log("Topics created successfully");

    // Disconnect the admin client
    await admin.disconnect();
  } catch (error) {
    console.error("Error in Kafka admin:", error);
  }
};

run();
