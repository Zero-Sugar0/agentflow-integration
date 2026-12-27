import type { Duration } from "./types.js";

/** Fails a step immediately with no further retries. Fails the run unless caught in workflow code. */
export class FatalError extends Error {
  readonly fatal = true;
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "FatalError";
  }
}

/** Retries a step. When `retryAfter` is set, the wait is a durable sleep, not an in-process delay. */
export class RetryableError extends Error {
  readonly retryAfter?: Duration;
  constructor(message: string, options?: { retryAfter?: Duration; cause?: unknown }) {
    super(message, { cause: options?.cause });
    this.name = "RetryableError";
    this.retryAfter = options?.retryAfter;
  }
}

const UNIT_SECONDS = { s: 1, m: 60, h: 3600, d: 86_400 } as const;

export function durationToSeconds(d: Duration): number {
  if (typeof d === "number") {
    if (!Number.isFinite(d) || d < 0) throw new Error(`agentflow: invalid duration ${d}`);
    return d;
  }
  const m = /^(\d+)([smhd])$/.exec(d);
  if (!m) throw new Error(`agentflow: invalid duration "${d}"`);
  return Number(m[1]) * UNIT_SECONDS[m[2] as keyof typeof UNIT_SECONDS];
}

export const errorMessage = (e: unknown): string => (e instanceof Error ? e.message : String(e));
