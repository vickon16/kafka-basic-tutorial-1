import express from "express";
import cors from "cors";
import { Kafka, Partitioners } from "kafkajs";
import { kafkaConstants } from "../constants/index.js";

const app = express();

app.use(
  cors({
    origin: "http://localhost:3000",
  })
);
app.use(express.json());

// Kafka setup
const kafka = new Kafka({
  clientId: kafkaConstants.clientIds.PAYMENT_SERVICE,
  brokers: kafkaConstants.brokers,
  retry: kafkaConstants.retry,
});

const producer = kafka.producer({
  createPartitioner: Partitioners.LegacyPartitioner,
});

const connectToKafka = async () => {
  try {
    await producer.connect();
    console.log("Payment service connected to Kafka");
  } catch (error) {
    console.error("Error connecting to Kafka:", error);
  }
};

app.post("/payment-service", async (req, res) => {
  const { cart } = req.body;
  console.log("Payment service received cart:", cart);

  // Assume that the have the user Id,
  const userId = "123";

  // Todo: Payment

  // Kafka
  await producer.send({
    topic: kafkaConstants.topics.PAYMENT_SUCCESSFUL,
    messages: [
      {
        key: userId,
        value: JSON.stringify({ userId, cart }),
      },
    ],
  });

  return res.status(200).json({ message: "Payment processed successfully" });
});

app.use((err, req, res, next) => {
  console.error(err.stack);
  res.status(err.status || 500).send(err.message || "Something broke!");
});

app.listen(8000, () => {
  connectToKafka();
  console.log("Payment service is running on port 8000");
});
