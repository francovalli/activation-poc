import { MongoClient } from 'mongodb';
import { EventEnvelope, TOPICS } from '../../../../libs/contracts/src';
import { KafkaToolkit } from '../../../../libs/kafka-toolkit/src';

async function bootstrap() {
  const groupId = process.env.CONSUMER_GROUP ?? 'crm-analytics';
  const mongo = new MongoClient(process.env.MONGO_URI ?? 'mongodb://localhost:27017/crm_analytics_db');
  await mongo.connect();
  const db = mongo.db();
  await db.collection('processed_events').createIndex({ eventId: 1 }, { unique: true });

  const toolkit = new KafkaToolkit(groupId, (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','));
  const producer = await toolkit.createProducer();

  await toolkit.startConsumer(
    groupId,
    [TOPICS.ACTIVATION_REQUESTED, TOPICS.BILLING_EVENTS, TOPICS.PROVISIONING_EVENTS, TOPICS.ACTIVATION_EVENTS],
    async (event: EventEnvelope<any>) => {
      try {
        await db.collection('processed_events').insertOne({ eventId: event.eventId, at: new Date() });
      } catch {
        return;
      }
      await db.collection('event_log').insertOne({
        ...event,
        activationId: event.correlationId,
        ingestedBy: groupId,
        ingestedAt: new Date(),
      });
    },
    producer,
    true, // auto.offset.reset = earliest para replay completo
  );
}

bootstrap();
