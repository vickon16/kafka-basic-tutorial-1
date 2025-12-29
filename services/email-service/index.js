import { Kafka, Partitioners } from "kafkajs";
import { kafkaConstants } from "../constants/index.js";

// Kafka setup
const kafka = new Kafka({
  clientId: kafkaConstants.clientIds.EMAIL_SERVICE,
  brokers: kafkaConstants.brokers,
  retry: kafkaConstants.retry,
});

const producer = kafka.producer({
  createPartitioner: Partitioners.LegacyPartitioner,
});
const consumer = kafka.consumer({
  groupId: kafkaConstants.clientIds.EMAIL_SERVICE,
});

const run = async () => {
  try {
    await producer.connect();
    await consumer.connect();
    console.log("Email service connected to Kafka");

    await consumer.subscribe({
      topic: kafkaConstants.topics.ORDER_SUCCESSFUL,
      fromBeginning: true, // If the connection is lost and later comes back online, read messages in kafka from the beginning
    });

    await consumer.run({
      eachMessage: async ({ message }) => {
        const value = message.value.toString();
        const { userId, totalAmount, orderId } = JSON.parse(value);

        // TODO: Send email to user
        const dummyEmailId = "email-xyz-123";
        console.log(
          `Email Consumer: Email sent to user ${userId} for order ${orderId} with amount ${totalAmount}`
        );

        await producer.send({
          topic: kafkaConstants.topics.EMAIL_SUCCESSFUL,
          messages: [
            {
              key: dummyEmailId,
              value: JSON.stringify({
                userId,
                emailId: dummyEmailId,
              }),
            },
          ],
        });
      },
    });
  } catch (error) {
    console.error("Error connecting to Kafka:", error);
  }
};

run();
