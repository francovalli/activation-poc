import nodemailer from 'nodemailer';
import { MongoClient } from 'mongodb';
import { EventEnvelope, TOPICS } from '../../../../libs/contracts/src';
import { KafkaToolkit } from '../../../../libs/kafka-toolkit/src';

async function bootstrap() {
  const mongo = new MongoClient(process.env.MONGO_URI ?? 'mongodb://localhost:27017/notification_db');
  await mongo.connect();
  const db = mongo.db();
  await db.collection('processed_events').createIndex({ eventId: 1 }, { unique: true });

  const transporter = nodemailer.createTransport({
    host: process.env.SMTP_HOST ?? 'localhost',
    port: Number(process.env.SMTP_PORT ?? 1025),
    secure: false,
  });

  const toolkit = new KafkaToolkit('notification-service', (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','));
  const producer = await toolkit.createProducer();

  await toolkit.startConsumer(
    'notification-svc',
    [TOPICS.ACTIVATION_EVENTS],
    async (event: EventEnvelope<any>) => {
      try {
        await db.collection('processed_events').insertOne({ eventId: event.eventId, at: new Date() });
      } catch {
        return;
      }

      const subject = event.eventType === 'ActivationCompleted'
        ? `Plan activado (${event.correlationId})`
        : `Error activando plan (${event.correlationId})`;

      await transporter.sendMail({
        from: 'noreply@activation-poc.local',
        to: `${event.customerId}@cliente.local`,
        subject,
        text: `Evento: ${event.eventType}\nCorrelationId: ${event.correlationId}\nFecha: ${event.occurredAt}`,
      });

      await db.collection('notifications').insertOne({
        correlationId: event.correlationId,
        eventType: event.eventType,
        sentAt: new Date(),
      });
    },
    producer,
  );
}

bootstrap();
