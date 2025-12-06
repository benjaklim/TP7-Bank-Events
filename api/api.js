const express = require("express");
const cors = require("cors");
const { Kafka } = require("kafkajs");
const { v4: uuidv4 } = require("uuid");

const app = express();

app.use(cors({ origin: "http://localhost:5173" }));
app.use(express.json());

const kafka = new Kafka({
  clientId: "api-service",
  brokers: ["kafka:9092"],
});

const producer = kafka.producer();

async function start() {
  try {
    await producer.connect();
    console.log("Kafka Producer conectado");
  } catch (err) {
    console.error("Error de conexión con Kafka:", err);
  }
}

app.post("/transactions", async (req, res) => {
  const transactionId = uuidv4();

  const { fromAccount, toAccount, amount, currency, userId } = req.body;

  const event = {
    type: "TransactionInitiated",
    transactionId,
    fromAccount,
    toAccount,
    amount,
    currency,
    userId,
    timestamp: new Date().toISOString(),
  };

  try {
    await producer.send({
      topic: "txn.commands",
      messages: [
        {
          key: transactionId,
          value: JSON.stringify(event),
        },
      ],
    });

    console.log("Publicado en txn.commands:", event);

    return res.status(200).json({
      status: "ok",
      transactionId,
    });
  } catch (err) {
    console.error("Error publishing:", err);
    return res.status(500).json({ error: "Kafka error", detail: err.message });
  }
});

app.listen(3001, async () => {
  console.log("API escuchando en http://localhost:3001");
  await start();
});
