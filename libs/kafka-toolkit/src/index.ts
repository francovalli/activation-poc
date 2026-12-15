import { Kafka, Producer, Consumer, EachMessagePayload } from 'kafkajs';
import { EventEnvelope, TOPICS } from '../../contracts/src';

export interface RetryPolicy {
  maxRetries: number;
  backoffMs: number[];
}

const DEFAULT_POLICY: RetryPolicy = {
  maxRetries: 3,
  backoffMs: [1000, 2000, 4000],
};

export class KafkaToolkit {
  private readonly kafka: Kafka;

  constructor(clientId: string, brokers: string[]) {
    this.kafka = new Kafka({ clientId, brokers });
  }

  async createProducer(): Promise<Producer> {
    const producer = this.kafka.producer();
    await producer.connect();
    return producer;
  }

  async publishEvent<T>(producer: Producer, topic: string, event: EventEnvelope<T>): Promise<void> {
    await producer.send({
      topic,
      messages: [
        {
          key: event.customerId,
          value: JSON.stringify(event),
          headers: {
            correlationId: event.correlationId,
            eventType: event.eventType,
            version: String(event.version),
          },
        },
      ],
    });
  }

  async startConsumer(
    groupId: string,
    topics: string[],
    handler: (event: EventEnvelope, raw: EachMessagePayload) => Promise<void>,
    producerForDlq: Producer,
    fromBeginning = false,
    policy: RetryPolicy = DEFAULT_POLICY,
  ): Promise<Consumer> {
    const consumer = this.kafka.consumer({ groupId });
    await consumer.connect();
    for (const topic of topics) {
      await consumer.subscribe({ topic, fromBeginning });
    }

    await consumer.run({
      autoCommit: false,
      eachMessage: async (payload) => {
        const { topic, partition, message } = payload;
        const rawValue = message.value?.toString() ?? '{}';
        const event = JSON.parse(rawValue) as EventEnvelope;

        let lastErr: unknown;
        for (let attempt = 0; attempt <= policy.maxRetries; attempt++) {
          try {
            await handler(event, payload);
            await consumer.commitOffsets([
              { topic, partition, offset: String(Number(message.offset) + 1) },
            ]);
            return;
          } catch (err) {
            lastErr = err;
            if (attempt < policy.maxRetries) {
              const wait = policy.backoffMs[attempt] ?? 4000;
              await new Promise((res) => setTimeout(res, wait));
            }
          }
        }

        // Enviar a DLQ tras 3 reintentos fallidos sin bloquear la particion
        await producerForDlq.send({
          topic: `${topic}${TOPICS.DLQ_SUFFIX}`,
          messages: [
            {
              key: message.key,
              value: message.value,
              headers: {
                ...message.headers,
                dlqError: String(lastErr instanceof Error ? lastErr.message : lastErr),
                originalTopic: topic,
              },
            },
          ],
        });
        await consumer.commitOffsets([
          { topic, partition, offset: String(Number(message.offset) + 1) },
        ]);
      },
    });

    return consumer;
  }
}
