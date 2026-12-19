export interface SorobanPulseClientOptions {
  apiKey: string;
  baseUrl?: string;
  timeoutMs?: number;
  maxRetries?: number;
}

/**
 * Canonical network-aware contract identity (Issue #1782).
 */
export interface ContractIdentity {
  contractId: string;
  network: string;
  qualifiedId: string;
  networkPassphraseHash?: string;
}

export interface SorobanEvent {
  id: string;
  contractId: string;
  network?: string;
  contractIdentity?: ContractIdentity;
  eventType: string;
  ledger: number;
  txHash: string;
  data: Record<string, unknown>;
  createdAt: string;
}

export interface Page<T> {
  data: T[];
  nextCursor: string | null;
}

export interface ListEventsParams {
  contractId?: string;
  network?: string;
  eventType?: string;
  limit?: number;
  cursor?: string;
}

export interface Subscription {
  id: string;
  contractId: string;
  network?: string;
  contractIdentity?: ContractIdentity;
  webhookUrl: string;
  eventTypes: string[];
  createdAt: string;
}

export interface CreateSubscriptionParams {
  contractId: string;
  network?: string;
  webhookUrl: string;
  eventTypes?: string[];
}

export type EventHandler = (event: SorobanEvent) => void;
