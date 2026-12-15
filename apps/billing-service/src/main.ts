import { MongoClient } from 'mongodb';
import { v4 as uuid } from 'uuid';
import { EventEnvelope, TOPICS } from '../../../../libs/contracts/src';
import { KafkaToolkit } from '../../../../libs/kafka-toolkit/src';

async function bootstrap() {
  const mongo = new MongoClient(process.env.MONGO_URI ?? 'mongodb://localhost:27017/billing_db');
  await mongo.connect();
  const db = mongo.db();
  await db.collection('processed_events').createIndex({ eventId: 1 }, { unique: true });
  await db.collection('billing_accounts').createIndex({ activationId: 1 }, { unique: true });

  const toolkit = new KafkaToolkit('billing-service', (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','));
  const producer = await toolkit.createProducer();

  await toolkit.startConsumer(
    'billing-svc',
    [TOPICS.ACTIVATION_REQUESTED, TOPICS.ACTIVATION_EVENTS],
    async (event: EventEnvelope<any>) => {
      try {
        await db.collection('processed_events').insertOne({ eventId: event.eventId, at: new Date() });
      } catch {
        return;
      }

      if (event.eventType === 'ActivationRequested') {
        const activationId = event.correlationId;
        if (event.payload.simulateFailure === 'billing') {
          await toolkit.publishEvent(producer, TOPICS.BILLING_EVENTS, {
            eventId: uuid(),
            eventType: 'BillingFailed',
            version: 1,
            occurredAt: new Date().toISOString(),
            correlationId: activationId,
            customerId: event.customerId,
            source: 'billing-service',
            payload: { activationId, reason: 'Fallo forzado en facturacion' },
          });
          return;
        }

        // Caso borde: si ActivationFailed llego antes, crear directamente en CANCELLED
        const existingFailed = await db.collection('cancelled_pending').findOne({ activationId });
        const status = existingFailed ? 'CANCELLED' : 'CREATED';
        await db.collection('billing_accounts').updateOne(
          { activationId },
          { $setOnInsert: { activationId, customerId: event.customerId, status, createdAt: new Date() } },
          { upsert: true },
        );

        await toolkit.publishEvent(producer, TOPICS.BILLING_EVENTS, {
          eventId: uuid(),
          eventType: existingFailed ? 'BillingAccountCancelled' : 'BillingAccountCreated',
          version: 1,
          occurredAt: new Date().toISOString(),
          correlationId: activationId,
          customerId: event.customerId,
          source: 'billing-service',
          payload: { activationId },
        });
      } else if (event.eventType === 'ActivationFailed') {
        const activationId = event.correlationId;
        const res = await db.collection('billing_accounts').findOneAndUpdate(
          { activationId, status: 'CREATED' },
          { $set: { status: 'CANCELLED', cancelledAt: new Date() } },
        );
        if (!res) {
          await db.collection('cancelled_pending').updateOne(
            { activationId },
            { $set: { activationId, at: new Date() } },
            { upsert: true },
          );
          return;
        }
        await toolkit.publishEvent(producer, TOPICS.BILLING_EVENTS, {
          eventId: uuid(),
          eventType: 'BillingAccountCancelled',
          version: 1,
          occurredAt: new Date().toISOString(),
          correlationId: activationId,
          customerId: event.customerId,
          source: 'billing-service',
          payload: { activationId, reason: 'Compensacion por saga fallida' },
        });
      }
    },
    producer,
  );
}

bootstrap();
