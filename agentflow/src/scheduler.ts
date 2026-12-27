import { Client as WorkflowClient } from "@upstash/workflow";
import type { FlowPayload } from "./types.js";

/**
 * Starts runs, delivers events, and cancels runs. QStash is the production implementation;
 * the local scheduler replays the same way in-process.
 */
export interface Scheduler {
  /** Starts the workflow. Returns the scheduler's run ID. */
  trigger(payload: FlowPayload, opts: { retries: number }): Promise<string>;
  /**
   * Delivers an event to whatever is waiting on eventId. Passing the scheduler run ID enables
   * lookback, so an event sent before the run reaches its wait is still delivered.
   */
  notify(eventId: string, eventData: unknown, schedulerRunId?: string): Promise<void>;
  cancel(schedulerRunId: string): Promise<void>;
}

export function qstashScheduler(opts: { token: string; url: string }): Scheduler {
  const client = new WorkflowClient({ token: opts.token });
  return {
    async trigger(payload, o) {
      const res = await client.trigger({ url: opts.url, body: payload, retries: o.retries });
      return res.workflowRunId;
    },
    async notify(eventId, eventData, schedulerRunId) {
      await client.notify({ eventId, eventData, workflowRunId: schedulerRunId });
    },
    async cancel(schedulerRunId) {
      await client.cancel({ workflowRunIds: [schedulerRunId] });
    },
  };
}
