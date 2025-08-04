import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "order-service",
  brokers:  ["localhost:9094", "localhost:9095", "localhost:9096"], // ← 이게 브로커 주소! 총 3개의 브로커
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: "order-service" });

// Log data here
const run = async () => {
  try {
    await producer.connect();
    await consumer.connect();
    // Subscribe to multiple topics
    await consumer.subscribe({
      topics: ["payment-successful"],
      // if connection lost go back to online again still fetch all the messages from kafka
      // read previous messages
      fromBeginning: true,
    });

    // listen to topics and log the data
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
          console.log(">>> message.value", message.value); // <Buffer 7b 22 75 73 65 72...
        try {
        
          const value = message.value.toString();
          console.log(">>>> value", value); // userId, cart[{}, {}, {}]

          const { userId, cart } = JSON.parse(value); // 2. 다시 jsvascript 객체로 변환

          // TODO: create order on DB
          const dummyOrderId = "123456789"
           console.log(`Order consumer: Order created for user id: ${userId}`);

          await producer.send({
            topic: "order-successful",
            messages: [{ value: JSON.stringify({ userId, orderId: dummyOrderId }) }]
          })



        } catch (err) {
          console.log(err);
        }
      },
    });
  } catch (err) {
    console.error("Failed to start consumer:", err.message);
    // process.exit(1);
  }
};

run();


