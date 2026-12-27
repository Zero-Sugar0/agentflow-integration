import type { Duration, FlowPayload } from "./types.js";

/**
 * The durable primitives a workflow body relies on. QStash Workflow's context satisfies this
 * interface, and so does the local runner used for tests and development.
 */
export interface DurableContext {
  readonly requestPayload: FlowPayload;
  run<T>(stepName: string, fn: () => Promise<T>): Promise<T>;
  sleep(stepName: string, duration: Duration): Promise<unknown>;
  waitForEvent<T>(
    stepId: string,
    eventId: string,
    options?: { timeout?: Duration },
  ): Promise<{ eventData: T; timeout: boolean }>;
}
