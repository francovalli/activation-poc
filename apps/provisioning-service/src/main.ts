import { MongoClient } from 'mongodb';
import { v4 as uuid } from 'uuid';
import { EventEnvelope, TOPICS } from '../../../../libs/contracts/src';
import { KafkaToolkit } from '../../../../libs/kafka-toolkit/src';

async function bootstrap() {
  const mongo = new MongoClient(process.env.MONGO_URI ?? 'mongodb://localhost:27017/provisioning_db');
  await mongo.connect();
  const db = mongo.db();
  await db.collection('processed_events').createIndex({ eventId: 1 }, { unique: true });

  const toolkit = new KafkaToolkit('provisioning-service', (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','));
  const producer = await toolkit.createProducer();

  await toolkit.startConsumer(
    'provisioning-svc',
    [TOPICS.ACTIVATION_REQUESTED],
    async (event: EventEnvelope<any>) => {
      try {
        await db.collection('processed_events').insertOne({ eventId: event.eventId, at: new Date() });
      } catch {
        return;
      }

      // Simular retardo de aprovisionamiento (1 a 3 segundos)
      const delayMs = 1000 + Math.floor(Math.random() * 2000);
      await new Promise((r) => setTimeout(r, delayMs));

      const fail = event.payload.simulateFailure === 'provisioning';
      await db.collection('provisioning_orders').insertOne({
        activationId: event.correlationId,
        planId: event.payload.planId,
        status: fail ? 'FAILED' : 'COMPLETED',
        createdAt: new Date(),
      });

      await toolkit.publishEvent(producer, TOPICS.PROVISIONING_EVENTS, {
        eventId: uuid(),
        eventType: fail ? 'ProvisioningFailed' : 'ProvisioningCompleted',
        version: 1,
        occurredAt: new Date().toISOString(),
        correlationId: event.correlationId,
        customerId: event.customerId,
        source: 'provisioning-service',
        payload: {
          activationId: event.correlationId,
          reason: fail ? 'Fallo forzado en aprovisionamiento' : undefined,
        },
      });
    },
    producer,
  );
}

bootstrap();
