const { Kafka } = require("kafkajs");
const { v4: uuidv4 } = require("uuid");

const kafka = new Kafka({
  clientId: "orchestrator-service",
  brokers: [process.env.KAFKA_BROKERS || "kafka:9092"],
});

const consumer = kafka.consumer({ groupId: "orchestrator-group" });
const producer = kafka.producer();

function buildEvent(type, transactionId, userId, payload = {}, correlationId) {
  return {
    id: uuidv4(),
    type,
    version: 1,
    ts: Date.now(),
    transactionId,
    userId,
    payload,
    ...(correlationId && { correlationId }),
  };
}

function randomRisk() {
  return Math.random() < 0.7 ? "LOW" : "HIGH";
}

async function run() {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: "txn.commands", fromBeginning: false });

  console.log("Orchestrator escuchando txn.commands...");

  await consumer.run({
    eachMessage: async ({ message }) => {
      let cmd;

      try {
        cmd = JSON.parse(message.value.toString());
        console.log("Command recibido:", cmd);

        const { fromAccount, toAccount, userId, amount, transactionId } = cmd;

        // VALIDACIONES
        if (!fromAccount || typeof fromAccount !== "string") {
          throw new Error("fromAccount es obligatorio y debe ser string");
        }

        if (!toAccount || typeof toAccount !== "string") {
          throw new Error("toAccount es obligatorio y debe ser string");
        }

        if (!userId || typeof userId !== "string") {
          throw new Error("userId es obligatorio y debe ser string");
        }

        const numericAmount = Number(amount);
        if (!amount || isNaN(numericAmount) || numericAmount <= 0) {
          throw new Error("amount es obligatorio y debe ser un número > 0");
        }

        // FundsReserved
        await producer.send({
          topic: "txn.events",
          messages: [
            {
              key: transactionId,
              value: JSON.stringify(
                buildEvent(
                  "txn.FundsReserved",
                  transactionId,
                  userId,
                  {
                    fromAccount,
                    toAccount,
                    amount: numericAmount,
                  },
                  cmd.correlationId
                )
              ),
            },
          ],
        });

        console.log("Enviado txn.FundsReserved");

        //Fraud check
        const risk = randomRisk();

        await producer.send({
          topic: "txn.events",
          messages: [
            {
              key: transactionId,
              value: JSON.stringify(
                buildEvent(
                  "txn.FraudChecked",
                  transactionId,
                  userId,
                  { risk },
                  cmd.correlationId
                )
              ),
            },
          ],
        });

        console.log(`Enviado txn.FraudChecked (risk = ${risk})`);

        // Committed / Reversed
        if (risk === "LOW") {
          await producer.send({
            topic: "txn.events",
            messages: [
              {
                key: transactionId,
                value: JSON.stringify(
                  buildEvent(
                    "txn.Committed",
                    transactionId,
                    userId,
                    {},
                    cmd.correlationId
                  )
                ),
              },
            ],
          });

          console.log("Transaction FINALIZADA");
        } else {
          await producer.send({
            topic: "txn.events",
            messages: [
              {
                key: transactionId,
                value: JSON.stringify(
                  buildEvent(
                    "txn.Reversed",
                    transactionId,
                    userId,
                    { reason: "FRAUD_RISK" },
                    cmd.correlationId
                  )
                ),
              },
            ],
          });

          console.log("Transaction REVERTIDA POR FRAUDE");
        }
      } catch (err) {
        console.error("ERROR procesando comando:", err.message);

        // DLQ
        await producer.send({
          topic: "txn.dlq",
          messages: [
            {
              value: JSON.stringify({
                id: uuidv4(),
                ts: Date.now(),
                error: err.message,
                stack: err.stack,
                rawMessage: message?.value?.toString(),
              }),
            },
          ],
        });

        console.log("Mensaje enviado a txn.dlq");
      }
    },
  });
}

run();
