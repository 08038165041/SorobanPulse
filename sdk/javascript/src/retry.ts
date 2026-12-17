export interface RetryOptions {
  maxRetries: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  retryableStatusCodes?: number[];
  /** Optional abort signal; when aborted, in-flight retries and backoff sleeps are cancelled. */
  signal?: AbortSignal;
  /**
   * Optional server-provided rate-limit reset delay (e.g. from a `Retry-After`
   * or `RateLimit-Reset` header). When finite, non-negative and within
   * `maxDelayMs`, it is used as the delay for the next retry instead of the
   * computed exponential backoff.
   */
  retryAfterMs?: number;
}

const DEFAULT_RETRYABLE_STATUS_CODES = [408, 429, 500, 502, 503, 504];

function computeBackoffMs(attempt: number, baseDelayMs: number, maxDelayMs: number): number {
  const exponential = baseDelayMs * 2 ** attempt;
  const jitter = Math.random() * baseDelayMs;
  return Math.min(exponential + jitter, maxDelayMs);
}

function createAbortError(signal: AbortSignal): unknown {
  const reason = (signal as AbortSignal & { reason?: unknown }).reason;
  if (reason !== undefined) {
    return reason;
  }
  if (typeof DOMException === "function") {
    return new DOMException("The operation was aborted.", "AbortError");
  }
  const err = new Error("The operation was aborted.");
  err.name = "AbortError";
  return err;
}

function isAbortError(err: unknown): boolean {
  if (err instanceof Error && err.name === "AbortError") {
    return true;
  }
  if (typeof DOMException === "function" && err instanceof DOMException && err.name === "AbortError") {
    return true;
  }
  return false;
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) {
    return Promise.reject(createAbortError(signal));
  }
  return new Promise<void>((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer);
      reject(createAbortError(signal as AbortSignal));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

function resolveRetryDelayMs(
  attempt: number,
  baseDelayMs: number,
  maxDelayMs: number,
  retryAfterMs?: number,
): number {
  if (
    typeof retryAfterMs === "number" &&
    Number.isFinite(retryAfterMs) &&
    retryAfterMs >= 0
  ) {
    return Math.min(retryAfterMs, maxDelayMs);
  }
  return computeBackoffMs(attempt, baseDelayMs, maxDelayMs);
}

/**
 * Runs `fn` with exponential backoff + jitter retry, retrying only on
 * network failures or status codes in `retryableStatusCodes`.
 *
 * When `options.signal` is provided, the retry loop is abort-aware: an
 * already-aborted signal rejects immediately, aborting during an in-flight
 * attempt or during a backoff sleep rejects promptly with the signal's reason
 * (or an `AbortError`), and abort errors are never retried.
 */
export async function withRetry<T>(
  fn: () => Promise<T>,
  isRetryableError: (err: unknown) => boolean,
  options: RetryOptions,
): Promise<T> {
  const baseDelayMs = options.baseDelayMs ?? 250;
  const maxDelayMs = options.maxDelayMs ?? 10_000;
  const signal = options.signal;

  if (signal?.aborted) {
    throw createAbortError(signal);
  }

  let lastError: unknown;
  for (let attempt = 0; attempt <= options.maxRetries; attempt++) {
    if (signal?.aborted) {
      throw createAbortError(signal);
    }
    try {
      return await fn();
    } catch (err) {
      lastError = err;
      if (signal?.aborted) {
        throw createAbortError(signal);
      }
      if (isAbortError(err)) {
        throw err;
      }
      const retryable = isRetryableError(err);
      if (!retryable || attempt === options.maxRetries) {
        throw err;
      }
      const delayMs = resolveRetryDelayMs(
        attempt,
        baseDelayMs,
        maxDelayMs,
        options.retryAfterMs,
      );
      await sleep(delayMs, signal);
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
