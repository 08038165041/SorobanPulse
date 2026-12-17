// Client-side mirror of `validate_callback_url` in src/subscriptions.rs.
// The server stays authoritative (it also applies SUBSCRIPTION_ALLOWED_URL_PREFIXES,
// which the browser cannot see); this just catches mistakes before a round trip.

export interface UrlRuleOptions {
  /** Production and staging only accept https. */
  requireHttps: boolean;
}

function isPrivateIpv4(host: string): boolean {
  const parts = host.split('.');
  if (parts.length !== 4 || parts.some((p) => !/^\d{1,3}$/.test(p))) return false;
  const [a, b, c] = parts.map(Number);
  return (
    a === 127 ||
    a === 10 ||
    (a === 172 && b >= 16 && b <= 31) ||
    (a === 192 && b === 168) ||
    (a === 169 && b === 254) ||
    (a === 0 && b === 0 && c === 0) ||
    a >= 224
  );
}

function isPrivateIpv6(host: string): boolean {
  const h = host.replace(/^\[|\]$/g, '').toLowerCase();
  if (!h.includes(':')) return false;
  if (h === '::1' || h === '::') return true;
  const first = parseInt(h.split(':')[0] || '0', 16);
  return (first & 0xffc0) === 0xfe80 || (first & 0xfe00) === 0xfc00;
}

export function isSsrfHost(host: string): boolean {
  const h = host.toLowerCase();
  if (h === 'localhost' || h.endsWith('.local') || h.endsWith('.localhost')) return true;
  if (isPrivateIpv4(h) || isPrivateIpv6(h)) return true;
  if (h.startsWith('10.') || h.startsWith('192.168.') || h.startsWith('169.254.')) return true;
  if (h.startsWith('172.')) {
    const second = Number(h.split('.')[1]);
    if (second >= 16 && second <= 31) return true;
  }
  return false;
}

/** Returns an error message, or null when the URL passes. */
export function validateCallbackUrl(raw: string, opts: UrlRuleOptions): string | null {
  if (!raw.trim()) return 'callback_url is required';
  let url: URL;
  try {
    url = new URL(raw);
  } catch {
    return 'callback_url is not a valid URL';
  }
  if (url.protocol === 'http:') {
    if (opts.requireHttps) return 'callback_url must use HTTPS in production';
  } else if (url.protocol !== 'https:') {
    return `callback_url scheme '${url.protocol.replace(':', '')}' is not permitted; use https`;
  }
  if (isSsrfHost(url.hostname)) {
    return 'callback_url points to a private, loopback, or link-local address';
  }
  return null;
}

const CONTRACT_ID_RE = /^C[A-Z2-7]{55}$/;

export function isContractId(s: string): boolean {
  return CONTRACT_ID_RE.test(s);
}

// ---------------------------------------------------------------------------
// Notification channel field constraints (mirror of backend validation).
// The server stays authoritative; these helpers catch mistakes client-side.
// ---------------------------------------------------------------------------

export type NotificationChannelType = 'webhook' | 'email' | 'slack' | 'discord' | 'telegram';

export const NOTIFICATION_CHANNEL_TYPES: readonly NotificationChannelType[] = [
  'webhook',
  'email',
  'slack',
  'discord',
  'telegram',
];

export const NOTIFICATION_CHANNEL_LIMITS = {
  nameMin: 1,
  nameMax: 100,
  urlMax: 2048,
  emailMax: 254,
  secretMax: 512,
  descriptionMax: 500,
} as const;

export interface NotificationChannelInput {
  name?: string;
  type?: string;
  url?: string;
  email?: string;
  secret?: string;
  description?: string;
  /** Retry/backoff bounds accepted by the backend. */
  retries?: number;
  timeoutMs?: number;
}

export interface NotificationChannelErrors {
  name?: string;
  type?: string;
  url?: string;
  email?: string;
  secret?: string;
  description?: string;
  retries?: string;
  timeoutMs?: string;
}

const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;

export function isNotificationChannelType(s: string): s is NotificationChannelType {
  return (NOTIFICATION_CHANNEL_TYPES as readonly string[]).includes(s);
}

export function validateNotificationChannel(
  input: NotificationChannelInput,
  opts: UrlRuleOptions,
): NotificationChannelErrors {
  const errors: NotificationChannelErrors = {};

  const name = (input.name ?? '').trim();
  if (!name) {
    errors.name = 'name is required';
  } else if (name.length < NOTIFICATION_CHANNEL_LIMITS.nameMin || name.length > NOTIFICATION_CHANNEL_LIMITS.nameMax) {
    errors.name = `name must be between ${NOTIFICATION_CHANNEL_LIMITS.nameMin} and ${NOTIFICATION_CHANNEL_LIMITS.nameMax} characters`;
  }

  const type = (input.type ?? '').trim();
  if (!type) {
    errors.type = 'type is required';
  } else if (!isNotificationChannelType(type)) {
    errors.type = `type must be one of: ${NOTIFICATION_CHANNEL_TYPES.join(', ')}`;
  }

  const url = (input.url ?? '').trim();
  if (type === 'webhook' || type === 'slack' || type === 'discord') {
    if (!url) {
      errors.url = 'url is required';
    } else if (url.length > NOTIFICATION_CHANNEL_LIMITS.urlMax) {
      errors.url = `url must be at most ${NOTIFICATION_CHANNEL_LIMITS.urlMax} characters`;
    } else {
      const urlError = validateCallbackUrl(url, opts);
      if (urlError) errors.url = urlError.replace(/^callback_url/, 'url');
    }
  } else if (url && url.length > NOTIFICATION_CHANNEL_LIMITS.urlMax) {
    errors.url = `url must be at most ${NOTIFICATION_CHANNEL_LIMITS.urlMax} characters`;
  }

  const email = (input.email ?? '').trim();
  if (type === 'email') {
    if (!email) {
      errors.email = 'email is required';
    } else if (email.length > NOTIFICATION_CHANNEL_LIMITS.emailMax) {
      errors.email = `email must be at most ${NOTIFICATION_CHANNEL_LIMITS.emailMax} characters`;
    } else if (!EMAIL_RE.test(email)) {
      errors.email = 'email is not a valid address';
    }
  }

  const secret = input.secret ?? '';
  if (secret.length > NOTIFICATION_CHANNEL_LIMITS.secretMax) {
    errors.secret = `secret must be at most ${NOTIFICATION_CHANNEL_LIMITS.secretMax} characters`;
  }

  const description = input.description ?? '';
  if (description.length > NOTIFICATION_CHANNEL_LIMITS.descriptionMax) {
    errors.description = `description must be at most ${NOTIFICATION_CHANNEL_LIMITS.descriptionMax} characters`;
  }

  if (input.retries !== undefined) {
    if (!Number.isInteger(input.retries) || input.retries < 0 || input.retries > 10) {
      errors.retries = 'retries must be an integer between 0 and 10';
    }
  }

  if (input.timeoutMs !== undefined) {
    if (!Number.isInteger(input.timeoutMs) || input.timeoutMs < 1000 || input.timeoutMs > 60000) {
      errors.timeoutMs = 'timeoutMs must be an integer between 1000 and 60000';
    }
  }

  return errors;
}

export function hasNotificationChannelErrors(errors: NotificationChannelErrors): boolean {
  return Object.values(errors).some((v) => v !== undefined);
}

// ---------------------------------------------------------------------------
// Cached credential clearing (logout / API-key revocation).
// Never logs secret values; only reports which storage keys were removed.
// ---------------------------------------------------------------------------

export interface CredentialStorage {
  readonly length: number;
  key(index: number): string | null;
  removeItem(key: string): void;
}

const CREDENTIAL_KEY_PATTERNS: readonly RegExp[] = [
  /(^|[._-])api[._-]?key($|[._-])/i,
  /(^|[._-])token($|[._-])/i,
  /(^|[._-])secret($|[._-])/i,
  /(^|[._-])credential/i,
  /(^|[._-])auth($|[._-])/i,
  /(^|[._-])session($|[._-])/i,
];

export function isCredentialStorageKey(key: string): boolean {
  return CREDENTIAL_KEY_PATTERNS.some((re) => re.test(key));
}

/**
 * Removes every cached API key/token/secret entry from the given storages.
 * Returns the list of removed key names (never values) for diagnostics.
 */
export function clearCachedCredentials(
  storages: readonly (CredentialStorage | null | undefined)[],
): string[] {
  const removed: string[] = [];
  for (const storage of storages) {
    if (!storage) continue;
    const keys: string[] = [];
    for (let i = 0; i < storage.length; i += 1) {
      const k = storage.key(i);
      if (k !== null) keys.push(k);
    }
    for (const k of keys) {
      if (isCredentialStorageKey(k)) {
        storage.removeItem(k);
        removed.push(k);
      }
    }
  }
  return removed;
}

// ---------------------------------------------------------------------------
// Subscription secret masking / copy helpers.
// Secrets are masked by default in every reveal and copy interaction.
// ---------------------------------------------------------------------------

export const SECRET_MASK = '••••••••';

export interface MaskOptions {
  /** Number of trailing characters to keep visible. Defaults to 0. */
  visibleTail?: number;
  /** Mask string used for hidden characters. */
  mask?: string;
}

/** Masks a secret for display. Empty input yields an empty string. */
export function maskSecret(secret: string, opts: MaskOptions = {}): string {
  if (!secret) return '';
  const mask = opts.mask ?? SECRET_MASK;
  const tail = Math.max(0, Math.min(opts.visibleTail ?? 0, secret.length));
  if (tail === 0) return mask;
  return `${mask}${secret.slice(secret.length - tail)}`;
}

export interface RevealState {
  revealed: boolean;
  value: string;
}

/** Returns the value to display for a reveal interaction, masked unless revealed. */
export function revealSecret(secret: string, revealed: boolean, opts: MaskOptions = {}): string {
  if (!secret) return '';
  return revealed ? secret : maskSecret(secret, opts);
}

export interface CopyResult {
  /** Text that is safe to place on the clipboard. */
  text: string;
  /** True when the clipboard text is the masked form. */
  masked: boolean;
}

/**
 * Produces the clipboard payload for a copy interaction. Secrets are masked
 * unless the caller explicitly opts in to copying the raw value.
 */
export function copySecret(
  secret: string,
  opts: MaskOptions & { allowRaw?: boolean } = {},
): CopyResult {
  if (!secret) return { text: '', masked: false };
  if (opts.allowRaw) return { text: secret, masked: false };
  return { text: maskSecret(secret, opts), masked: true };
}
