
import express from "express";
import cors from "cors";
import { Kafka } from "kafkajs";

const app = express();

app.use(
  cors({
    origin: "http://localhost:3000",
  })
);

 // JSON 데이터 -> 자바스크립트 객체로 변환해 req.body에 넣어줍니다.
app.use(express.json());

const kafka = new Kafka({
  clientId: "payment-service",
  brokers: ["localhost:9094"], // ← 이게 브로커 주소!
});

const producer = kafka.producer();

const connectToKafka = async () => {
  try {
    await producer.connect();
    console.log("Producer connected!");
  } catch (err) {
    console.log("Error connecting to Kafka", err);
  }
};

app.post("/payment-service", async (req, res) => {
  const { cart } = req.body;
  // ASSUME THAT WE GET THE COOKIE AND DECRYPT THE USER ID
  const userId = "123";

  // TODO:PAYMENT

  // // KAFKA - send message to payment-successful topic
  await producer.send({
    topic: "payment-successful",
    messages: [{ value: JSON.stringify({ userId, cart }) }], // 1. json string으로 변환
  });

  setTimeout(() => {
    return res.status(200).send("Payment successful");
  }, 3000);
});

app.use((err, req, res, next) => {
  res.status(err.status || 500).send(err.message);
});

 // axios.post("http://localhost:8000/payment-service", { cart })
app.listen(8000, () => {
  connectToKafka();
  console.log("Payment service is running on port 8000");
});