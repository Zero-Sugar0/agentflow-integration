import { AsyncLocalStorage } from "node:async_hooks";
import { randomUUID } from "node:crypto";
import { decode, encode } from "./codec.js";
import type { ModelMessage } from "ai";
import type { DurableContext } from "./durable.js";
import { durationToSeconds, errorMessage, FatalError, RetryableError } from "./errors.js";
import type { GenerateRequest, LLMProvider, ToolCall, ToolDefinition, TurnResult } from "./provider.js";
import { hookPayloadKey, updateRun, webhookKey, type StateStore } from "./store.js";
import { hookToken } from "./tokens.js";
import type {
  AgentConfig,
  AgentResult,
  AgentTool,
  ApprovalDecision,
  ApprovalResult,
  ChildResult,
  Duration,
  FlowPayload,
  HookResult,
  ParentRef,
  StepContext,
  WebhookHandle,
} from "./types.js";

export interface StartOptions {
  retries?: number;
  parent?: ParentRef;
}

/** What the run context needs from the surrounding flow. */
export interface RuntimeDeps {
  store: StateStore;
  llm?: LLMProvider;
  startRun(workflow: string, input: unknown, opts?: StartOptions): Promise<{ runId: string }>;
  publicUrl(path: string): string;
}

export interface StepOptions {
  /** Attempts before the step fails. Default: 3. */
  maxAttempts?: number;
  /** Seconds to wait before the next attempt when the error gives no retryAfter. Default: exponential, capped at 60. */
  backoffSeconds?: (attempt: number) => number;
}

export interface HookOptions {
  timeout?: Duration;
  prompt?: string;
  details?: unknown;
}

/** Outcome of one step attempt. Stored as the step's result, so replays see the same outcome. */
type StepOutcome<T> =
  | { ok: true; value: T }
  | { ok: false; fatal: boolean; delaySeconds: number; error: string };

type ToolUseOutcome = { callId: string; toolName: string; isError: boolean; output: string };

const TOKEN_BATCH_CHARS = 64;

/** True while code runs inside a step callback, where events are written directly. */
const inStepScope = new AsyncLocalStorage<true>();

/**
 * Passed to every workflow. Each durable operation maps to a QStash step.
 *
 * Rules that follow from replay:
 *  - Only await these methods. Don't swallow their errors in try/catch.
 *  - Code outside steps re-runs on every invocation, so keep it deterministic.
 *  - Step results must be JSON-serializable.
 *  - Side effects (API calls, DB writes) belong inside step callbacks.
 */
export class RunContext<I = unknown> {
  constructor(
    private readonly raw: DurableContext,
    private readonly deps: RuntimeDeps,
    readonly runId: string,
    readonly workflow: string,
    readonly input: I,
  ) {}

  private emitCount = 0;

  /**
   * Appends a custom event to the run's stream.
   *  - Inside a step, the event is written directly.
   *  - In the workflow body, it becomes its own durable step, so a replay never writes it twice.
   *    Each such call is one QStash step, so emit from steps where you can.
   */
  async emit(type: string, data?: unknown): Promise<void> {
    if (inStepScope.getStore()) return this.write(type, data);
    const n = this.emitCount++;
    await this.raw.run(`emit#${n}`, () => this.write(type, data));
  }

  /** Direct, non-durable write. Only called from inside step callbacks. */
  private async write(type: string, data?: unknown): Promise<void> {
    await this.deps.store.appendEvent(this.runId, type, data);
  }

  /**
   * A durable step. Each attempt is its own QStash step, and the result is cached.
   *  - FatalError fails at once with no retry.
   *  - RetryableError with retryAfter waits that long, as a durable sleep, before retrying.
   *  - Any other error retries with exponential backoff until maxAttempts.
   */
  async step<T>(name: string, fn: (ctx: StepContext) => Promise<T>, opts: StepOptions = {}): Promise<T> {
    const maxAttempts = opts.maxAttempts ?? 3;
    const backoff = opts.backoffSeconds ?? ((attempt: number) => Math.min(2 ** attempt, 60));

    for (let attempt = 1; ; attempt++) {
      const outcome = await this.durable<StepOutcome<T>>(`${name}#${attempt}`, () =>
        inStepScope.run(true, async (): Promise<StepOutcome<T>> => {
          await this.write("step.started", { name, attempt });
          const stepCtx: StepContext = {
            runId: this.runId,
            attempt,
            emit: (t, d) => this.write(t, d),
          };
          try {
            const value = await fn(stepCtx);
            await this.write("step.completed", { name, attempt });
            return { ok: true, value };
          } catch (err) {
            const fatal = err instanceof FatalError;
            const error = errorMessage(err);
            const retryAfter =
              err instanceof RetryableError && err.retryAfter !== undefined
                ? durationToSeconds(err.retryAfter)
                : undefined;
            const delaySeconds = retryAfter ?? backoff(attempt);
            const willRetry = !fatal && attempt < maxAttempts;
            await this.write("step.failed", {
              name,
              attempt,
              fatal,
              error,
              retryInSeconds: willRetry ? delaySeconds : null,
            });
            return { ok: false, fatal, delaySeconds, error };
          }
        }),
      );

      if (outcome.ok) return outcome.value;
      if (outcome.fatal) throw new FatalError(`step "${name}" failed: ${outcome.error}`);
      if (attempt >= maxAttempts) {
        throw new FatalError(`step "${name}" failed after ${maxAttempts} attempts: ${outcome.error}`);
      }
      if (outcome.delaySeconds > 0) {
        await this.raw.sleep(`${name}#${attempt}:retry-wait`, outcome.delaySeconds);
      }
    }
  }

  /**
   * A durable step whose result crosses the QStash boundary as an encoded string,
   * so Dates, Maps, Sets, and bytes come back intact after replay.
   */
  private async durable<T>(name: string, fn: () => Promise<T>): Promise<T> {
    const encoded = await this.raw.run<string>(name, async () => encode(await fn()));
    return decode<T>(encoded);
  }

  /** Suspends the run without holding compute. */
  async sleep(name: string, duration: Duration): Promise<void> {
    await this.raw.run(`${name}:begin`, () => this.write("sleep.started", { name, duration }));
    await this.raw.sleep(name, duration);
  }

  /**
   * Waits for an external payload delivered with `flows.resumeHook(token, payload)`.
   * The token is deterministic, so you can send it from any service. One-shot: the first payload wins.
   */
  async hook<T>(name: string, opts: HookOptions = {}): Promise<HookResult<T>> {
    const token = hookToken(this.runId, name);
    const opened = await this.durable(`${name}:open`, async () => {
      await updateRun(this.deps.store, this.runId, { status: "waiting" });
      await this.write("hook.created", {
        name,
        token,
        prompt: opts.prompt ?? null,
        details: opts.details ?? null,
      });
      return this.earlyPayload<T>(token);
    });
    return this.finishWait<T>(name, token, opened, opts.timeout ?? "7d");
  }

  /**
   * Creates a public webhook URL for this run. Hand the URL to any service. A POST to it
   * resumes the matching awaitWebhook. The secret in the URL is the only credential.
   */
  async openWebhook(name: string): Promise<WebhookHandle> {
    return this.durable<WebhookHandle>(`${name}:open-webhook`, async () => {
      const secret = randomUUID();
      const token = hookToken(this.runId, name);
      await this.deps.store.kvSet(webhookKey(secret), { token });
      const url = this.deps.publicUrl(`/webhooks/${secret}`);
      await updateRun(this.deps.store, this.runId, { status: "waiting" });
      await this.write("webhook.created", { name, url });
      return { name, token, url };
    });
  }

  /** Waits for a POST to the handle's URL. */
  async awaitWebhook<T>(handle: WebhookHandle, opts: { timeout?: Duration } = {}): Promise<HookResult<T>> {
    const opened = await this.durable(`${handle.name}:await-webhook`, () =>
      this.earlyPayload<T>(handle.token),
    );
    return this.finishWait<T>(handle.name, handle.token, opened, opts.timeout ?? "7d");
  }

  /**
   * A human-in-the-loop gate. Resolve it with `flows.approve(runId, name, decision)`
   * or POST /runs/:id/approvals/:name. A timeout counts as rejection.
   */
  async approval(
    name: string,
    opts: { prompt: string; details?: unknown; timeout?: Duration },
  ): Promise<ApprovalResult> {
    const res = await this.hook<ApprovalDecision>(name, {
      prompt: opts.prompt,
      details: opts.details,
      timeout: opts.timeout,
    });
    if (res.timedOut) return { approved: false, reason: "timed out", timedOut: true };
    const decision: ApprovalDecision = res.payload ?? { approved: false, reason: "empty decision" };
    return { ...decision, approved: decision.approved === true, timedOut: false };
  }

  /**
   * Runs another workflow as a child run and waits for its result. The child's output
   * or error comes back as data, so the parent can branch on it.
   */
  async invoke<O = unknown>(
    name: string,
    workflow: string,
    input: unknown,
    opts: { timeout?: Duration } = {},
  ): Promise<ChildResult<O>> {
    const childHook = `${name}:child`;
    await this.step(`${name}:start`, async (sctx) => {
      const child = await this.deps.startRun(workflow, input, {
        parent: { runId: this.runId, hook: childHook },
      });
      await sctx.emit("child.started", { name, workflow, childRunId: child.runId });
      return child.runId;
    });
    const res = await this.hook<ChildResult<O>>(childHook, { timeout: opts.timeout ?? "7d" });
    if (res.timedOut || res.payload === null) return { status: "timeout", output: null };
    return res.payload;
  }

  /**
   * A tool-calling agent loop. Each model turn is a durable step that streams text deltas
   * into the event log. Each tool call is its own step, with retries, optional approval,
   * and failure handling.
   */
  async agent(name: string, cfg: AgentConfig): Promise<AgentResult> {
    const llm = cfg.llm ?? this.deps.llm;
    if (!llm) throw new Error("agentflow: no LLM provider. Set `llm` on the flow or on the agent.");

    const tools: Record<string, AgentTool> = cfg.tools ?? {};
    const defs: Record<string, ToolDefinition> = {};
    for (const [toolName, t] of Object.entries(tools)) {
      defs[toolName] = { description: t.description, inputSchema: t.inputSchema };
    }

    const messages: ModelMessage[] = [...(cfg.messages ?? [])];
    if (cfg.prompt !== undefined) messages.push({ role: "user", content: cfg.prompt });
    if (messages.length === 0) throw new Error(`agentflow: agent "${name}" needs a prompt or messages`);

    const maxTurns = cfg.maxTurns ?? 8;
    const maxAttempts = cfg.maxAttempts ?? 3;
    let text = "";

    for (let turn = 0; turn < maxTurns; turn++) {
      const history = [...messages];
      const result = await this.step<TurnResult>(
        `${name}:turn:${turn}`,
        (sctx) =>
          this.runTurn(name, turn, llm, sctx, {
            system: cfg.system,
            messages: history,
            tools: defs,
            options: cfg.options,
          }),
        { maxAttempts },
      );

      messages.push(assistantMessage(result));
      text = result.text;
      if (result.toolCalls.length === 0) {
        return { text, messages, stopReason: "end_turn", turns: turn + 1 };
      }

      // The turn's tool calls run side by side. Each one is its own durable step, and the
      // results come back in the order the model asked for them.
      const outcomes = await Promise.all(
        result.toolCalls.map((call) => this.runTool(name, turn, call, tools[call.name], maxAttempts)),
      );
      messages.push(toolMessage(outcomes));
    }

    return { text, messages, stopReason: "max_turns", turns: maxTurns };
  }

  // ---- internals -------------------------------------------------------------------------

  /** Reads a payload that arrived before the wait started. Lookback in the store. */
  private async earlyPayload<T>(token: string): Promise<{ ready: boolean; payload: T | null }> {
    const stored = await this.deps.store.kvGet<{ payload: T }>(hookPayloadKey(token));
    return stored ? { ready: true, payload: stored.payload } : { ready: false, payload: null };
  }

  /** Waits for the token unless the payload already arrived, then records the resolution. */
  private async finishWait<T>(
    name: string,
    token: string,
    opened: { ready: boolean; payload: T | null },
    timeout: Duration,
  ): Promise<HookResult<T>> {
    let timedOut = false;
    let payload: T | null = opened.payload;
    if (!opened.ready) {
      // Event data arrives encoded, because it travels through QStash's JSON transport.
      const res = await this.raw.waitForEvent<string>(name, token, { timeout });
      timedOut = res.timeout;
      payload = res.timeout ? null : decode<T>(res.eventData);
    }
    return this.durable<HookResult<T>>(`${name}:resolved`, async () => {
      await updateRun(this.deps.store, this.runId, { status: "running" });
      const result: HookResult<T> = { timedOut, payload };
      await this.write("hook.resolved", { name, ...result });
      return result;
    });
  }

  private async runTurn(
    agent: string,
    turn: number,
    llm: LLMProvider,
    sctx: StepContext,
    req: Omit<GenerateRequest, "abortSignal">,
  ): Promise<TurnResult> {
    await this.write("agent.turn.started", { agent, turn, attempt: sctx.attempt });

    // Batch small deltas so a long reply doesn't become one store write per token.
    let buffer = "";
    let chain: Promise<void> = Promise.resolve();
    const send = (delta: string): void => {
      chain = chain.then(() => this.write("token", { agent, turn, delta }));
      chain.catch(() => undefined); // reported when awaited below
    };

    const result = await llm.generate(req, {
      onText: (delta) => {
        buffer += delta;
        if (buffer.length >= TOKEN_BATCH_CHARS) {
          send(buffer);
          buffer = "";
        }
      },
    });
    if (buffer) send(buffer);
    await chain;

    await this.write("agent.turn.completed", {
      agent,
      turn,
      text: result.text,
      toolCalls: result.toolCalls.length,
      usage: result.usage ?? null,
    });
    return result;
  }

  private async runTool(
    agent: string,
    turn: number,
    call: ToolCall,
    tool: AgentTool | undefined,
    defaultAttempts: number,
  ): Promise<ToolUseOutcome> {
    const fail = (output: string): ToolUseOutcome => ({
      callId: call.id,
      toolName: call.name,
      isError: true,
      output,
    });
    if (!tool) return fail(`Unknown tool: ${call.name}`);

    const base = `${agent}:t${turn}:${call.id}`;
    const needsApproval =
      typeof tool.requiresApproval === "function"
        ? tool.requiresApproval(call.input)
        : tool.requiresApproval === true;

    if (needsApproval) {
      const decision = await this.approval(`${base}:approval`, {
        prompt: `Allow tool "${call.name}"?`,
        details: { tool: call.name, input: call.input },
      });
      if (!decision.approved) {
        return fail(`Rejected by reviewer${decision.reason ? `: ${decision.reason}` : ""}`);
      }
    }

    const t = tool;
    try {
      const value = await this.step<unknown>(`${base}:run`, (sctx) => t.execute(call.input, sctx), {
        maxAttempts: t.maxAttempts ?? defaultAttempts,
      });
      const output = typeof value === "string" ? value : JSON.stringify(value ?? null);
      return { callId: call.id, toolName: call.name, isError: false, output };
    } catch (err) {
      // Only FatalError means the tool gave up. Other errors are durable-control signals and must propagate.
      if (!(err instanceof FatalError)) throw err;
      if (t.onFailure === "fail-run") throw err;
      return fail(errorMessage(err));
    }
  }
}

function assistantMessage(result: TurnResult): ModelMessage {
  const content: Array<
    { type: "text"; text: string } | { type: "tool-call"; toolCallId: string; toolName: string; input: unknown }
  > = [];
  if (result.text) content.push({ type: "text", text: result.text });
  for (const c of result.toolCalls) {
    content.push({ type: "tool-call", toolCallId: c.id, toolName: c.name, input: c.input });
  }
  return { role: "assistant", content } as ModelMessage;
}

function toolMessage(outcomes: ToolUseOutcome[]): ModelMessage {
  return {
    role: "tool",
    content: outcomes.map((o) => ({
      type: "tool-result",
      toolCallId: o.callId,
      toolName: o.toolName,
      output: o.isError ? { type: "error-text", value: o.output } : { type: "text", value: o.output },
    })),
  } as ModelMessage;
}
