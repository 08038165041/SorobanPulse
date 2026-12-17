import { request } from './client';
import { clearCachedCredentials } from './credentials';
import { maskSecret } from './secrets';
import type {
  ContractInfo,
  ContractSummary,
  EventsPage,
  Paged,
  StatsHistoryPoint,
  TimeseriesBucket,
  WasmVersion,
} from './types';

// Backend field constraints for notification channel payloads. Kept in sync with
// the API contract so invalid forms fail fast before hitting the network.
export const NOTIFICATION_CHANNEL_LIMITS = {
  nameMaxLength: 100,
  urlMaxLength: 2048,
  secretMaxLength: 512,
  minRetries: 0,
  maxRetries: 10,
} as const;

export interface NotificationChannelPayload {
  name: string;
  url: string;
  secret?: string;
  retries?: number;
}

export function validateNotificationChannelPayload(payload: NotificationChannelPayload): string[] {
  const errors: string[] = [];
  const name = typeof payload.name === 'string' ? payload.name.trim() : '';
  if (!name) {
    errors.push('name is required');
  } else if (name.length > NOTIFICATION_CHANNEL_LIMITS.nameMaxLength) {
    errors.push(`name must be at most ${NOTIFICATION_CHANNEL_LIMITS.nameMaxLength} characters`);
  }

  const url = typeof payload.url === 'string' ? payload.url.trim() : '';
  if (!url) {
    errors.push('url is required');
  } else if (url.length > NOTIFICATION_CHANNEL_LIMITS.urlMaxLength) {
    errors.push(`url must be at most ${NOTIFICATION_CHANNEL_LIMITS.urlMaxLength} characters`);
  } else if (!/^https?:\/\//i.test(url)) {
    errors.push('url must use http or https');
  }

  if (payload.secret !== undefined) {
    if (typeof payload.secret !== 'string') {
      errors.push('secret must be a string');
    } else if (payload.secret.length > NOTIFICATION_CHANNEL_LIMITS.secretMaxLength) {
      errors.push(`secret must be at most ${NOTIFICATION_CHANNEL_LIMITS.secretMaxLength} characters`);
    }
  }

  if (payload.retries !== undefined) {
    if (
      typeof payload.retries !== 'number' ||
      !Number.isInteger(payload.retries) ||
      payload.retries < NOTIFICATION_CHANNEL_LIMITS.minRetries ||
      payload.retries > NOTIFICATION_CHANNEL_LIMITS.maxRetries
    ) {
      errors.push(
        `retries must be an integer between ${NOTIFICATION_CHANNEL_LIMITS.minRetries} and ${NOTIFICATION_CHANNEL_LIMITS.maxRetries}`,
      );
    }
  }

  return errors;
}

// Subscription secrets are masked by default; callers must opt in explicitly to
// receive the raw value, and raw values are never logged.
export function revealSubscriptionSecret(secret: string, reveal = false): string {
  return reveal ? secret : maskSecret(secret);
}

export function copySubscriptionSecret(secret: string, reveal = false): string {
  return revealSubscriptionSecret(secret, reveal);
}

export const contractsApi = {
  createNotificationChannel: async (payload: NotificationChannelPayload) => {
    const errors = validateNotificationChannelPayload(payload);
    if (errors.length > 0) {
      throw new Error(`Invalid notification channel: ${errors.join('; ')}`);
    }
    return request('/v1/notifications/channels', { method: 'POST', body: payload });
  },

  revokeApiKey: async (id: string) => {
    const res = await request(`/v1/api-keys/${id}/revoke`, { method: 'POST' });
    clearCachedCredentials();
    return res;
  },

  logout: async () => {
    try {
      return await request('/v1/auth/logout', { method: 'POST' });
    } finally {
      clearCachedCredentials();
    }
  },

  revealSubscriptionSecret: (secret: string, reveal = false) => revealSubscriptionSecret(secret, reveal),

  copySubscriptionSecret: (secret: string, reveal = false) => copySubscriptionSecret(secret, reveal),
  summary: (id: string) => request<ContractSummary>(`/v1/contracts/${id}/summary`),

  // /v1/contracts/search returns label and metadata when registered.
  info: async (id: string): Promise<ContractInfo> => {
    const res = await request<Paged<ContractInfo>>('/v1/contracts/search', { query: { q: id, limit: 1 } });
    return res.data?.find((c) => c.contract_id === id) ?? { contract_id: id };
  },

  timeseries: (id: string, bucket: '1h' | '1d', fromLedger?: number) =>
    request<{ bucket: string; data: TimeseriesBucket[] }>('/v1/events/timeseries', {
      query: { contract_id: id, bucket, from_ledger: fromLedger },
    }),

  statsHistory: (id: string, days: number) =>
    request<{ contract_id: string; bucket: string; data: StatsHistoryPoint[] }>(
      `/v1/contracts/${id}/stats/history`,
      { query: { days, bucket: '1d' } },
    ),

  events: (
    id: string,
    query: { page?: number; limit?: number; event_type?: string; from_ledger?: number; to_ledger?: number },
  ) =>
    // exact_count=false keeps large contracts fast: the count comes from planner stats.
    request<EventsPage>(`/v1/events/contract/${id}`, { query: { ...query, exact_count: false } }),

  wasmVersions: (id: string) => request<Paged<WasmVersion>>(`/v1/contracts/${id}/wasm-versions`),
};
