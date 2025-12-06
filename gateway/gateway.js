const { Kafka } = require("kafkajs");
const WebSocket = require("ws");

const kafka = new Kafka({
  clientId: "gateway-service",
  brokers: [process.env.KAFKA_BROKERS || "kafka:9092"],
});

const consumer = kafka.consumer({ groupId: "gateway-group" });

const WS_PORT = Number(process.env.WS_PORT || 4000);
const wss = new WebSocket.Server({ port: WS_PORT, host: "0.0.0.0" });

console.log(`Gateway WS corriendo en ws://localhost:${WS_PORT} (dentro del contenedor)`);

const clients = new Map();

wss.on("connection", (ws, req) => {
  console.log("Cliente conectado via WebSocket");

  ws.on("message", (msg) => {
    try {
      const data = JSON.parse(msg);
      if (data.userId) {
        clients.set(data.userId, ws);
        console.log(`Cliente registrado por userId: ${data.userId}`);
      }
      if (data.transactionId) {
        clients.set(data.transactionId, ws);
        console.log(`Cliente registrado por transactionId: ${data.transactionId}`);
      }
    } catch (err) {
      console.log("Mensaje WS inválido:", err.message);
    }
  });

  ws.on("close", () => {
    for (const [key, socket] of clients.entries()) {
      if (socket === ws) clients.delete(key);
    }
    console.log("Cliente desconectado");
  });
});

(async () => {
  try {
    await consumer.connect();
    await consumer.subscribe({ topic: "txn.events", fromBeginning: false });
    console.log("Gateway escuchando Kafka topic: txn.events");

    await consumer.run({
      eachMessage: async ({ message }) => {
        try {
          const event = JSON.parse(message.value.toString());
          const { transactionId, userId, type } = event;
          console.log(` Evento recibido: ${type} (${transactionId || "no-tx-id"})`);

          for (const [key, conn] of clients.entries()) {
            if ((key === userId || key === transactionId) && conn.readyState === WebSocket.OPEN) {
              conn.send(JSON.stringify(event));
              console.log(`Enviado a suscriptor: ${key}`);
            }
          }
        } catch (err) {
          console.error("Error procesando mensaje Kafka->WS:", err.message);
        }
      },
    });
  } catch (err) {
    console.error("Error inicializando consumer en gateway:", err);
    process.exit(1);
  }
})();
