import { Injectable, OnModuleInit } from '@nestjs/common';
import { MongoClient, Db } from 'mongodb';
import { v4 as uuid } from 'uuid';
import {
  ActivationStatus,
  EventEnvelope,
  SimulateFailure,
  TOPICS,
} from '../../../../libs/contracts/src';
import { KafkaToolkit } from '../../../../libs/kafka-toolkit/src';
import { ActivationGateway } from './activation.gateway';

@Injectable()
export class ActivationService implements OnModuleInit {
  private db!: Db;
  private toolkit!: KafkaToolkit;
  private producer: any;

  constructor(private readonly gateway: ActivationGateway) {}

  async onModuleInit() {
    const client = new MongoClient(process.env.MONGO_URI ?? 'mongodb://localhost:27017/activation_api');
    await client.connect();
    this.db = client.db();
    await this.db.collection('processed_events').createIndex({ eventId: 1 }, { unique: true });

    const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');
    this.toolkit = new KafkaToolkit('activation-api', brokers);
    this.producer = await this.toolkit.createProducer();

    await this.toolkit.startConsumer(
      'activation-api-saga',
      [TOPICS.BILLING_EVENTS, TOPICS.PROVISIONING_EVENTS],
      async (event) => this.handleServiceOutcome(event),
      this.producer,
    );
  }

  async createActivation(customerId: string, planId: string, simulateFailure: SimulateFailure = 'none') {
    const activationId = `act-${uuid().slice(0, 8)}`;
    const now = new Date().toISOString();

    const doc = {
      _id: activationId as any,
      customerId,
      planId,
      simulateFailure,
      status: 'PENDING' as ActivationStatus,
      billingOk: null as boolean | null,
      provisioningOk: null as boolean | null,
      history: [{ eventType: 'ActivationAccepted', occurredAt: now }],
      createdAt: now,
    };
    await this.db.collection('activations').insertOne(doc);

    const event: EventEnvelope = {
      eventId: uuid(),
      eventType: 'ActivationRequested',
      version: 1,
      occurredAt: now,
      correlationId: activationId,
      customerId,
      source: 'activation-api',
      payload: { planId, channel: 'web', simulateFailure },
    };

    await this.toolkit.publishEvent(this.producer, TOPICS.ACTIVATION_REQUESTED, event);
    this.gateway.emitTimelineEvent(activationId, event);
    return { activationId, status: 'PENDING' };
  }

  async getActivation(id: string) {
    return this.db.collection('activations').findOne({ _id: id as any });
  }

  private async handleServiceOutcome(event: EventEnvelope<any>) {
    // Idempotencia por eventId
    try {
      await this.db.collection('processed_events').insertOne({
        eventId: event.eventId,
        processedAt: new Date(),
      });
    } catch {
      return; // Evento duplicado descartado
    }

    const activationId = event.correlationId;
    const act = await this.db.collection('activations').findOne({ _id: activationId as any });
    if (!act) return;

    this.gateway.emitTimelineEvent(activationId, event);

    const update: Record<string, any> = {
      status: act.status === 'PENDING' ? 'IN_PROGRESS' : act.status,
    };
    if (event.eventType === 'BillingAccountCreated') update.billingOk = true;
    if (event.eventType === 'BillingFailed') update.billingOk = false;
    if (event.eventType === 'ProvisioningCompleted') update.provisioningOk = true;
    if (event.eventType === 'ProvisioningFailed') update.provisioningOk = false;

    await this.db.collection('activations').updateOne(
      { _id: activationId as any },
      { $set: update, $push: { history: { eventType: event.eventType, occurredAt: event.occurredAt } as any } },
    );

    const refreshed = await this.db.collection('activations').findOne({ _id: activationId as any });
    if (!refreshed || refreshed.status === 'ACTIVE' || refreshed.status === 'FAILED') return;

    const failed = refreshed.billingOk === false || refreshed.provisioningOk === false;
    const bothOk = refreshed.billingOk === true && refreshed.provisioningOk === true;

    if (failed || bothOk) {
      const finalStatus = bothOk ? 'ACTIVE' : 'FAILED';
      await this.db.collection('activations').updateOne(
        { _id: activationId as any },
        { $set: { status: finalStatus } },
      );

      const outcomeEvent: EventEnvelope = {
        eventId: uuid(),
        eventType: bothOk ? 'ActivationCompleted' : 'ActivationFailed',
        version: 1,
        occurredAt: new Date().toISOString(),
        correlationId: activationId,
        customerId: refreshed.customerId,
        source: 'activation-api',
        payload: { activationId, status: finalStatus },
      };
      await this.toolkit.publishEvent(this.producer, TOPICS.ACTIVATION_EVENTS, outcomeEvent);
      this.gateway.emitTimelineEvent(activationId, outcomeEvent);
    }
  }
}
