import type { RunEvent } from "./types.js";

export type StepKind = "step" | "sleep" | "hook" | "webhook" | "agent-turn" | "child";
export type StepStatus = "running" | "retrying" | "completed" | "failed" | "waiting" | "timed-out" | "sleeping";

export interface StepSummary {
  kind: StepKind;
  name: string;
  status: StepStatus;
  attempts: number;
  startedAt: number;
  endedAt?: number;
  durationMs?: number;
  error?: string;
  detail?: unknown;
}

/**
 * Builds a readable view of what the run did, step by step, from its event log.
 * The event log is the source of truth. This view is derived from it.
 */
export function summarizeRun(events: RunEvent[]): StepSummary[] {
  const steps = new Map<string, StepSummary>();
  const order: string[] = [];

  const upsert = (key: string, init: Omit<StepSummary, "attempts" | "startedAt">, ts: number): StepSummary => {
    let s = steps.get(key);
    if (!s) {
      s = { attempts: 0, ...init, startedAt: ts };
      steps.set(key, s);
      order.push(key);
    }
    return s;
  };

  for (const ev of events) {
    const d = (ev.data ?? {}) as Record<string, unknown>;
    const name = typeof d.name === "string" ? d.name : "";
    switch (ev.type) {
      case "step.started": {
        const s = upsert(`step:${name}`, { kind: "step", name, status: "running" }, ev.ts);
        s.attempts = Math.max(s.attempts, Number(d.attempt ?? 1));
        s.status = "running";
        break;
      }
      case "step.completed": {
        const s = upsert(`step:${name}`, { kind: "step", name, status: "completed" }, ev.ts);
        s.status = "completed";
        s.endedAt = ev.ts;
        s.durationMs = ev.ts - s.startedAt;
        break;
      }
      case "step.failed": {
        const s = upsert(`step:${name}`, { kind: "step", name, status: "failed" }, ev.ts);
        s.error = String(d.error ?? "");
        if (d.fatal === true) {
          s.status = "failed";
          s.endedAt = ev.ts;
        } else {
          s.status = "retrying";
          s.detail = { retryInSeconds: d.retryInSeconds ?? null };
        }
        break;
      }
      case "sleep.started": {
        const s = upsert(`sleep:${name}`, { kind: "sleep", name, status: "sleeping" }, ev.ts);
        s.detail = { duration: d.duration };
        break;
      }
      case "hook.created": {
        const s = upsert(`hook:${name}`, { kind: "hook", name, status: "waiting" }, ev.ts);
        s.detail = { token: d.token, prompt: d.prompt ?? undefined, details: d.details ?? undefined };
        break;
      }
      case "hook.resolved": {
        const s = upsert(`hook:${name}`, { kind: "hook", name, status: "completed" }, ev.ts);
        s.status = d.timedOut === true ? "timed-out" : "completed";
        s.endedAt = ev.ts;
        s.durationMs = ev.ts - s.startedAt;
        break;
      }
      case "webhook.created": {
        const s = upsert(`webhook:${name}`, { kind: "webhook", name, status: "waiting" }, ev.ts);
        s.detail = { url: d.url };
        break;
      }
      case "child.started": {
        const s = upsert(`child:${name}`, { kind: "child", name, status: "waiting" }, ev.ts);
        s.detail = { workflow: d.workflow, childRunId: d.childRunId };
        break;
      }
      case "agent.turn.started": {
        const key = `turn:${String(d.agent)}:${String(d.turn)}`;
        const s = upsert(key, { kind: "agent-turn", name: `${String(d.agent)} · turn ${String(d.turn)}`, status: "running" }, ev.ts);
        s.attempts = Math.max(s.attempts, Number(d.attempt ?? 1));
        break;
      }
      case "agent.turn.completed": {
        const key = `turn:${String(d.agent)}:${String(d.turn)}`;
        const s = steps.get(key);
        if (s) {
          s.status = "completed";
          s.endedAt = ev.ts;
          s.durationMs = ev.ts - s.startedAt;
          s.detail = { toolCalls: d.toolCalls ?? 0 };
        }
        break;
      }
      default:
        break;
    }
  }
  return order.map((k) => steps.get(k) as StepSummary);
}
