import { Kafka } from "kafkajs";
import { kafkaConstants } from "../constants/index.js";

// Kafka setup
const kafka = new Kafka({
  clientId: kafkaConstants.clientIds.ANALYTIC_SERVICE,
  brokers: kafkaConstants.brokers,
  retry: kafkaConstants.retry,
});

const consumer = kafka.consumer({
  groupId: kafkaConstants.clientIds.ANALYTIC_SERVICE,
});

const run = async () => {
  try {
    await consumer.connect();
    console.log("Analytic service connected to Kafka");

    await consumer.subscribe({
      topics: [
        kafkaConstants.topics.PAYMENT_SUCCESSFUL,
        kafkaConstants.topics.ORDER_SUCCESSFUL,
        kafkaConstants.topics.EMAIL_SUCCESSFUL,
      ],
      fromBeginning: true, // If the connection is lost and later comes back online, read messages in kafka from the beginning
    });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const prefix = `${topic}[${partition} | ${message.offset}] / ${message.timestamp}`;
        const value = message.value.toString();

        switch (topic) {
          case kafkaConstants.topics.PAYMENT_SUCCESSFUL: {
            const { userId, cart } = JSON.parse(value);
            const totalAmount = cart.reduce((sum, item) => sum + item.price, 0);
            console.log(
              `Analytic Consumer (${prefix}): User ID: ${userId} made a purchase. Total Amount: $${totalAmount.toFixed(
                2
              )}`
            );
            break;
          }

          case kafkaConstants.topics.ORDER_SUCCESSFUL: {
            const { userId, totalAmount, orderId } = JSON.parse(value);
            console.log(
              `Analytic Consumer (${prefix}): Order ID: ${orderId} for User ID: ${userId} with Amount: $${totalAmount} placed successfully.`
            );

            break;
          }
          case kafkaConstants.topics.EMAIL_SUCCESSFUL: {
            const { userId, emailId } = JSON.parse(value);
            console.log(
              `Analytic Consumer (${prefix}): Email ID: ${emailId} sent to User ID: ${userId} successfully.`
            );
            break;
          }
          default:
            console.warn(`Unknown topic: ${topic}`);
            return;
        }

        // Here, you can add code to process the message, e.g., store it in a database or perform analytics
      },
    });
  } catch (error) {
    console.error("Error connecting to Kafka:", error);
  }
};

run();
