const brokers = {
  BROKER_1: process.env.KAFKA_BROKER_1 || "localhost:9094",
  BROKER_2: process.env.KAFKA_BROKER_2 || "localhost:9095",
  BROKER_3: process.env.KAFKA_BROKER_3 || "localhost:9096",
};

export const kafkaConstants = {
  brokers: [brokers.BROKER_1, brokers.BROKER_2, brokers.BROKER_3],
  clientIds: {
    PAYMENT_SERVICE: "payment-service",
    ORDER_SERVICE: "order-service",
    EMAIL_SERVICE: "email-service",
    KAFKA_SERVICE: "kafka-service",
    ANALYTIC_SERVICE: "analytic-service",
  },
  topics: {
    PAYMENT_SUCCESSFUL: "payment-successful",
    ORDER_SUCCESSFUL: "order-successful",
    EMAIL_SUCCESSFUL: "email-successful",
  },
  retry: {
    initialRetryTime: 300,
    retries: 15, // ⬅️ increase this
    maxRetryTime: 30000,
  },
};
