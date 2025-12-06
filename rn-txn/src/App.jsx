import { useState, useEffect } from "react";
import "./App.css";

export default function App() {
  const [connected, setConnected] = useState(false);
  const [events, setEvents] = useState([]);
  const [formData, setFormData] = useState({
    fromAccount: "",
    toAccount: "",
    amount: "",
    currency: "ARS",
    userId: "user-123",
  });

  useEffect(() => {
    const ws = new WebSocket("ws://localhost:4000");

    ws.onopen = () => {
      console.log("WS abierto");
      setConnected(true);

      setTimeout(() => {
        ws.send(JSON.stringify({ userId: formData.userId }));
      }, 50);
    };

    ws.onmessage = (msg) => {
      const event = JSON.parse(msg.data);
      console.log("EVENTO RECIBIDO:", event);
      setEvents((prev) => [event, ...prev]);
    };

    ws.onclose = () => {
      console.log("WS Cerrado");
      setConnected(false);
    };

    return () => {
      console.log("WS Cleanup");
      ws.close();
    };
  }, []);


  function handleChange(e) {
    setFormData({
      ...formData,
      [e.target.name]: e.target.value,
    });
  }


  async function handleSubmit(e) {
    e.preventDefault();
    setEvents([]);

    try {
      const res = await fetch("http://localhost:3001/transactions", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(formData),
      });

      const data = await res.json();
      console.log("Transacción enviada:", data);
    } catch (error) {
      console.error("Error en POST:", error);
    }
  }

  return (
    <div className="container">
      {/* LEFT PANEL */}
      <div className="left">
        <h2> Nueva Transacción</h2>

        <p className="status">
          Estado WebSocket:{" "}
          {connected ? (
            <span className="ok"> Conectado</span>
          ) : (
            <span className="bad"> Desconectado</span>
          )}
        </p>

        <form className="form" onSubmit={handleSubmit}>
          <label>Cuenta origen:</label>
          <input name="fromAccount" value={formData.fromAccount} onChange={handleChange} required />

          <label>Cuenta destino:</label>
          <input name="toAccount" value={formData.toAccount} onChange={handleChange} required />

          <label>Monto:</label>
          <input type="number" name="amount" value={formData.amount} onChange={handleChange} required />

          <label>Moneda:</label>
          <select name="currency" value={formData.currency} onChange={handleChange}>
            <option value="ARS">ARS</option>
            <option value="USD">USD</option>
          </select>

          <label>User ID:</label>
          <input name="userId" value={formData.userId} onChange={handleChange} />

          <button type="submit"> Enviar Transacción</button>
        </form>
      </div>

      {/* RIGHT PANEL */}
      <div className="right">
        <h2>📩 Eventos recibidos</h2>

        {events.length === 0 ? (
          <p className="empty-msg">No hay eventos todavía</p>
        ) : (
          <div className="timeline">
            {events.map((ev, i) => (
              <div key={i} className="event-card">
                <b>{ev.type}</b>
                <div>ID: {ev.transactionId}</div>
                {ev.payload?.amount && (
                  <div>
                    Monto: {ev.payload.amount} {ev.payload.currency}
                  </div>
                )}
                {ev.payload?.risk && <div>Riesgo: {ev.payload.risk}</div>}
                <small className="ts">
                  {ev.ts ? new Date(Number(ev.ts)).toLocaleString() : "Sin timestamp"}
                </small>
              </div>
            ))}
          </div>
        )}
      </div>
    </div>
  );
}
