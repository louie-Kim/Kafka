import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "analytic-service",
  brokers:  ["localhost:9094", "localhost:9095", "localhost:9096"], // ← 이게 브로커 주소! 총 3개의 브로커
});

const consumer = kafka.consumer({ groupId: "analytic-service" });

// Log data here
const run = async () => {
  try {
    await consumer.connect();
    // Subscribe to multiple topics
    await consumer.subscribe({
      topics: ["payment-successful", "order-successful", "email-successful"],
      // if connection lost go back to online again still fetch all the messages from kafka
      fromBeginning: true,
    });

    // listen to topics and log the data
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        switch (topic) {
          case "payment-successful":
            {
              // / message from payment-service
              /**
               * await producer.send({
               *    topic: "payment-successful",
               *    message:[{value:JSON.stringify({ userId, cart })}], // 1. json string으로 변환
               * });
               */
              const value = message.value.toString();
              const { userId, cart } = JSON.parse(value);

              const total = cart
                .reduce((acc, item) => acc + item.price, 0)
                .toFixed(2);

              console.log(`Analytic consumer: User ${userId} paid ${total}`);
            }
            break;
          case "order-successful":
            {
              const value = message.value.toString();
              const { userId, orderId } = JSON.parse(value);

              console.log(
                `Analytic consumer: Order id ${orderId} created for user id ${userId}`
              );
            }
            break;
          case "email-successful":
            {
              const value = message.value.toString();
              const { userId, emailId } = JSON.parse(value);

              console.log(
                `Analytic consumer: Email id ${emailId} sent to user id ${userId}`
              );
            }
            break;
          //어느 case에도 해당하지 않을 때 실행되는 기본 블록
          default:
            break;
        }
      },
    });
  } catch (err) {
    console.error("Failed to start consumer:", err.message);
    // process.exit(1);
  }
};

run();
