import React, { useEffect, useState } from 'react';
import { io } from 'socket.io-client';

const API_URL = import.meta.env.VITE_API_URL ?? 'http://localhost:3000';

export function App() {
  const [customerId, setCustomerId] = useState('C-1234');
  const [planId, setPlanId] = useState('PLAN DIGITAL');
  const [simulateFailure, setSimulateFailure] = useState<'none' | 'billing' | 'provisioning'>('none');
  const [activationId, setActivationId] = useState<string | null>(null);
  const [timeline, setTimeline] = useState<any[]>([]);

  useEffect(() => {
    const socket = io(API_URL);
    socket.on('activation.timeline', (msg: { activationId: string; event: any }) => {
      setTimeline((prev) => [...prev, msg]);
    });
    return () => { socket.disconnect(); };
  }, []);

  async function handleSubmit(e: React.FormEvent) {
    e.preventDefault();
    setTimeline([]);
    const res = await fetch(`${API_URL}/activations`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ customerId, planId, simulateFailure }),
    });
    const data = await res.json();
    setActivationId(data.activationId);
  }

  return (
    <main style={{ fontFamily: 'system-ui', maxWidth: 720, margin: '2rem auto', padding: '1rem' }}>
      <h1>POC Activación de Servicios con Kafka</h1>
      <form onSubmit={handleSubmit} style={{ display: 'grid', gap: 12, marginBottom: 24 }}>
        <label>
          Cliente ID:
          <input value={customerId} onChange={(e) => setCustomerId(e.target.value)} />
        </label>
        <label>
          Plan:
          <select value={planId} onChange={(e) => setPlanId(e.target.value)}>
            <option value="PLAN DIGITAL">PLAN DIGITAL</option>
            <option value="PLAN PREMIUM">PLAN PREMIUM</option>
          </select>
        </label>
        <label>
          Simular fallo:
          <select value={simulateFailure} onChange={(e) => setSimulateFailure(e.target.value as any)}>
            <option value="none">Ninguno (Camino feliz)</option>
            <option value="billing">Fallo en Billing</option>
            <option value="provisioning">Fallo en Provisioning</option>
          </select>
        </label>
        <button type="submit">Contratar Plan</button>
      </form>
      {activationId && <p><strong>Activación:</strong> {activationId}</p>}
      <h2>Timeline en vivo</h2>
      <ul>
        {timeline.map((item, idx) => (
          <li key={idx}>
            <strong>{item.event.eventType}</strong> ({item.event.source}) — {item.event.occurredAt}
          </li>
        ))}
      </ul>
    </main>
  );
}
