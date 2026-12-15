export const TOPICS = {
  ACTIVATION_REQUESTED: 'activation.requested',
  BILLING_EVENTS: 'billing.events',
  PROVISIONING_EVENTS: 'provisioning.events',
  ACTIVATION_EVENTS: 'activation.events',
  DLQ_SUFFIX: '.dlq',
} as const;

export type SimulateFailure = 'none' | 'billing' | 'provisioning';
export type ActivationStatus = 'PENDING' | 'IN_PROGRESS' | 'ACTIVE' | 'FAILED';

export interface EventEnvelope<T = Record<string, unknown>> {
  eventId: string;
  eventType: string;
  version: number;
  occurredAt: string;
  correlationId: string;
  customerId: string;
  source: string;
  payload: T;
}

export interface ActivationRequestedPayload {
  planId: string;
  channel: string;
  simulateFailure: SimulateFailure;
}

export interface BillingResultPayload {
  activationId: string;
  accountId?: string;
  reason?: string;
}

export interface ProvisioningResultPayload {
  activationId: string;
  orderId?: string;
  reason?: string;
}

export interface ActivationOutcomePayload {
  activationId: string;
  status: 'ACTIVE' | 'FAILED';
  reason?: string;
}
