import type { ModelMessage } from "ai";
import type { GenerateOptions, LLMProvider } from "./provider.js";

/** Seconds, or a duration string such as "30s", "10m", "2h", "1d". */
export type Duration = number | `${bigint}${"s" | "m" | "h" | "d"}`;

export type RunStatus = "queued" | "running" | "waiting" | "completed" | "failed" | "cancelled";

export const TERMINAL_STATUSES: readonly RunStatus[] = ["completed", "failed", "cancelled"];

export interface ParentRef {
  runId: string;
  /** Name of the hook in the parent that waits for this child to finish. */
  hook: string;
}

export interface RunMeta {
  id: string;
  workflow: string;
  status: RunStatus;
  input: unknown;
  output?: unknown;
  error?: string;
  parent?: ParentRef;
  createdAt: number;
  updatedAt: number;
}

export interface RunEvent {
  seq: number;
  type: string;
  data: unknown;
  ts: number;
}

/**
 * The payload QStash (or the local runner) delivers on every invocation. `input` is the
 * encoded form of the run input, because the payload travels as JSON.
 */
export interface FlowPayload {
  runId: string;
  workflow: string;
  input: string;
}

export interface HookResult<T> {
  timedOut: boolean;
  payload: T | null;
}

export interface ApprovalDecision {
  approved: boolean;
  reason?: string;
  by?: string;
}

export interface ApprovalResult extends ApprovalDecision {
  timedOut: boolean;
}

export interface WebhookHandle {
  name: string;
  token: string;
  url: string;
}

export interface ChildResult<O = unknown> {
  status: "completed" | "failed" | "timeout";
  childRunId?: string;
  output: O | null;
  error?: string;
}

export interface StepContext {
  runId: string;
  /** 1-based attempt number for this step. */
  attempt: number;
  emit: (type: string, data?: unknown) => Promise<void>;
}

/** Tools are heterogeneous, so the argument type defaults to `any` in registries. */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export interface AgentTool<A = any> {
  description: string;
  /** JSON Schema for the tool's input. */
  inputSchema: Record<string, unknown>;
  /** Pause for a reviewer before executing. May inspect the arguments. */
  requiresApproval?: boolean | ((args: A) => boolean);
  execute: (args: A, ctx: StepContext) => Promise<unknown>;
  /** Attempts before the tool is considered failed. Default: the agent's maxAttempts. */
  maxAttempts?: number;
  /**
   * What happens when the tool still fails after retries:
   * "return-to-model" (default) hands the error to the model so it can recover;
   * "fail-run" fails the whole run.
   */
  onFailure?: "return-to-model" | "fail-run";
}

export interface AgentConfig {
  system?: string;
  /** Shorthand for a single user message. */
  prompt?: string;
  messages?: ModelMessage[];
  tools?: Record<string, AgentTool>;
  /** Model turns before the loop stops. Default: 8. */
  maxTurns?: number;
  /** Attempts per model turn and per tool call. Default: 3. */
  maxAttempts?: number;
  /** Overrides the flow-level LLM provider for this agent. */
  llm?: LLMProvider;
  options?: GenerateOptions;
}

export interface AgentResult {
  text: string;
  messages: ModelMessage[];
  stopReason: "end_turn" | "max_turns";
  turns: number;
}
