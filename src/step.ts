import { DBOSError } from './error';

/** The default upper bound, in seconds, on the delay between retry attempts of a step. */
export const DEFAULT_MAX_RETRY_INTERVAL_SECONDS = 3600;

/**
 * Configuration options for a `DBOS.step` function
 * These apply when a workflow hosts the step; called outside a workflow, a step is an ordinary function call
 */
export interface StepConfig {
  /** If `true`, the step will be retried if it throws an exception (default false) */
  retriesAllowed?: boolean;
  /** seconds to wait before the first retry attempt (default 1). */
  intervalSeconds?: number;
  /** If `retriesAllowed` is true: maximum number of retry attempts (default 3). If errors occur more times than this, throw an exception. */
  maxAttempts?: number;
  /** If `retriesAllowed` is true: the multiplier by which the retry interval increases after every retry attempt (default 2) */
  backoffRate?: number;
  /**
   * If `retriesAllowed` is true: the upper bound, in seconds, on the delay between retry attempts (default 3600, one hour).
   * The delay before retry `k` (0-based) is `min(intervalSeconds * backoffRate ** k, maxIntervalSeconds)`.
   * 0 retries without waiting; `Infinity` sets no cap.
   */
  maxIntervalSeconds?: number;
  /** If `retriesAllowed` is true: called after a step throws to decide whether to retry that error. Defaults to retrying every error. */
  shouldRetry?: (error: unknown) => boolean | Promise<boolean>;
  /**
   * If `true`, retry the step durably (default false): each attempt and each backoff wait is checkpointed as its own step,
   * so a recovered workflow resumes from its last attempt instead of restarting the retries.
   * Requires `retriesAllowed: true` and `maxAttempts` of at least 1. The step takes `2 * maxAttempts - 1` step IDs,
   * however many attempts it runs. Every attempt's error is checkpointed, so it must survive serialization.
   */
  durableRetries?: boolean;
  /**
   * Maximum duration in milliseconds of a single attempt of this step.
   * An attempt exceeding this fails with `DBOSStepTimeoutError`; if `retriesAllowed` is true, it is retried like any other failure.
   * While an attempt runs, `DBOS.stepStatus.timeoutSignal` fires when the timeout expires so the step can cancel its underlying operation.
   * Independently of any timeout, `DBOS.stepStatus.cancelSignal` fires if the step's workflow is cancelled.
   * Note the attempt's code is not forcibly terminated: code that does not observe the signal keeps running in the background and its result is discarded.
   */
  timeoutMS?: number;
  /** If specified, override step function name */
  name?: string;
}

/** Validate a step configuration, throwing `DBOSError` if it is invalid. */
export function validateStepConfig(config: StepConfig, stepName: string): void {
  const timeoutMS = config.timeoutMS;
  if (timeoutMS !== undefined && (typeof timeoutMS !== 'number' || !Number.isFinite(timeoutMS) || timeoutMS <= 0)) {
    throw new DBOSError(
      `Invalid timeoutMS (${timeoutMS}) in configuration of step ${stepName}: must be a positive number`,
    );
  }
  const maxIntervalSeconds = config.maxIntervalSeconds;
  // 0 means no wait, Infinity no cap.
  if (
    maxIntervalSeconds !== undefined &&
    (typeof maxIntervalSeconds !== 'number' || Number.isNaN(maxIntervalSeconds) || maxIntervalSeconds < 0)
  ) {
    throw new DBOSError(
      `Invalid maxIntervalSeconds (${maxIntervalSeconds}) in configuration of step ${stepName}: must be a non-negative number`,
    );
  }
  if (config.durableRetries) {
    if (!config.retriesAllowed) {
      throw new DBOSError(
        `Step ${stepName} sets durableRetries without retriesAllowed. Durable retries require retriesAllowed: true.`,
      );
    }
    const maxAttempts = config.maxAttempts ?? 3;
    if (!Number.isInteger(maxAttempts) || maxAttempts < 1) {
      throw new DBOSError(
        `Step ${stepName} has maxAttempts=${maxAttempts}. Durable retries need at least one attempt, as a whole number.`,
      );
    }
  }
}

/** Step IDs a step takes past its own: with durable retries, an attempt and a backoff sleep per retry. */
export function durableRetryReservedIDs(config: StepConfig): number {
  const maxAttempts = config.maxAttempts ?? 3;
  return config.durableRetries && maxAttempts > 1 ? 2 * (maxAttempts - 1) : 0;
}

/**
 * The delay, in seconds, before retry `attempt` (0-based): `min(intervalSeconds * backoffRate ** attempt, maxIntervalSeconds)`.
 * A backoff past the float range saturates, at the cap for a positive interval and at 0 otherwise, and a delay is never negative.
 */
export function retryDelaySeconds(
  intervalSeconds: number,
  backoffRate: number,
  maxIntervalSeconds: number,
  attempt: number,
): number {
  let delay = intervalSeconds * backoffRate ** attempt;
  // Past the float range (or 0 times an infinite backoff), long after the delay reached the cap.
  if (!Number.isFinite(delay)) delay = intervalSeconds > 0 ? maxIntervalSeconds : 0;
  return Math.max(0, Math.min(delay, maxIntervalSeconds));
}
