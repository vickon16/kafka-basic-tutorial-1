import { Kafka, Partitioners } from "kafkajs";
import { kafkaConstants } from "../constants/index.js";

// Kafka setup
const kafka = new Kafka({
  clientId: kafkaConstants.clientIds.ORDER_SERVICE,
  brokers: kafkaConstants.brokers,
  retry: kafkaConstants.retry,
});

const producer = kafka.producer({
  createPartitioner: Partitioners.LegacyPartitioner,
});
const consumer = kafka.consumer({
  groupId: kafkaConstants.clientIds.ORDER_SERVICE,
});

const run = async () => {
  try {
    await producer.connect();
    await consumer.connect();
    console.log("Order service connected to Kafka");

    await consumer.subscribe({
      topic: kafkaConstants.topics.PAYMENT_SUCCESSFUL,
      fromBeginning: true, // If the connection is lost and later comes back online, read messages in kafka from the beginning
    });

    await consumer.run({
      eachMessage: async ({ message }) => {
        const value = message.value.toString();
        const { userId, cart } = JSON.parse(value);
        const totalAmount = cart
          .reduce((sum, item) => sum + item.price, 0)
          .toFixed(2);

        // TODO: Create order on DB
        const dummyOrderId = "order-xyz-123";
        console.log(
          `Order Consumer: Order created for user ${userId} with order ID ${dummyOrderId} and amount ${totalAmount}`
        );

        await producer.send({
          topic: kafkaConstants.topics.ORDER_SUCCESSFUL,
          messages: [
            {
              key: dummyOrderId,
              value: JSON.stringify({
                userId,
                totalAmount,
                orderId: dummyOrderId,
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
