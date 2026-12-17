export interface RetryOptions {
  maxRetries: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  retryableStatusCodes?: number[];
}

const DEFAULT_RETRYABLE_STATUS_CODES = [408, 429, 500, 502, 503, 504];

const DEFAULT_BASE_DELAY_MS = 250;
const DEFAULT_MAX_DELAY_MS = 10_000;

function validateRetryOptions(options: RetryOptions): void {
  if (options === null || typeof options !== "object") {
    throw new TypeError("RetryOptions must be an object");
  }

  const { maxRetries, baseDelayMs, maxDelayMs, retryableStatusCodes } = options;

  if (typeof maxRetries !== "number" || !Number.isInteger(maxRetries) || maxRetries < 0) {
    throw new RangeError(
      `Invalid retry option "maxRetries": expected a non-negative integer, received ${String(maxRetries)}`,
    );
  }

  const resolvedBaseDelayMs = baseDelayMs ?? DEFAULT_BASE_DELAY_MS;
  if (
    typeof resolvedBaseDelayMs !== "number" ||
    !Number.isFinite(resolvedBaseDelayMs) ||
    resolvedBaseDelayMs < 0
  ) {
    throw new RangeError(
      `Invalid retry option "baseDelayMs": expected a finite non-negative number, received ${String(baseDelayMs)}`,
    );
  }

  const resolvedMaxDelayMs = maxDelayMs ?? DEFAULT_MAX_DELAY_MS;
  if (
    typeof resolvedMaxDelayMs !== "number" ||
    !Number.isFinite(resolvedMaxDelayMs) ||
    resolvedMaxDelayMs < 0
  ) {
    throw new RangeError(
      `Invalid retry option "maxDelayMs": expected a finite non-negative number, received ${String(maxDelayMs)}`,
    );
  }

  if (resolvedMaxDelayMs < resolvedBaseDelayMs) {
    throw new RangeError(
      `Invalid retry options: "maxDelayMs" (${resolvedMaxDelayMs}) must be greater than or equal to "baseDelayMs" (${resolvedBaseDelayMs})`,
    );
  }

  if (retryableStatusCodes !== undefined) {
    if (!Array.isArray(retryableStatusCodes)) {
      throw new TypeError(
        `Invalid retry option "retryableStatusCodes": expected an array of HTTP status codes, received ${String(retryableStatusCodes)}`,
      );
    }
    for (const code of retryableStatusCodes) {
      if (typeof code !== "number" || !Number.isInteger(code) || code < 100 || code > 599) {
        throw new RangeError(
          `Invalid retry option "retryableStatusCodes": expected integer HTTP status codes between 100 and 599, received ${String(code)}`,
        );
      }
    }
  }
}

function computeBackoffMs(attempt: number, baseDelayMs: number, maxDelayMs: number): number {
  const exponential = baseDelayMs * 2 ** attempt;
  const jitter = Math.random() * baseDelayMs;
  return Math.min(exponential + jitter, maxDelayMs);
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Runs `fn` with exponential backoff + jitter retry, retrying only on
 * network failures or status codes in `retryableStatusCodes`.
 */
export async function withRetry<T>(
  fn: () => Promise<T>,
  isRetryableError: (err: unknown) => boolean,
  options: RetryOptions,
): Promise<T> {
  validateRetryOptions(options);

  const baseDelayMs = options.baseDelayMs ?? DEFAULT_BASE_DELAY_MS;
  const maxDelayMs = options.maxDelayMs ?? DEFAULT_MAX_DELAY_MS;

  let lastError: unknown;
  for (let attempt = 0; attempt <= options.maxRetries; attempt++) {
    try {
      return await fn();
    } catch (err) {
      lastError = err;
      const retryable = isRetryableError(err);
      if (!retryable || attempt === options.maxRetries) {
        throw err;
      }
      await sleep(computeBackoffMs(attempt, baseDelayMs, maxDelayMs));
    }
  }
  throw lastError;
}

export function isRetryableStatusCode(
  statusCode: number,
  retryableStatusCodes: number[] = DEFAULT_RETRYABLE_STATUS_CODES,
): boolean {
  return retryableStatusCodes.includes(statusCode);
}
