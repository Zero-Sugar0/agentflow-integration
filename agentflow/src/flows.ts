import { randomUUID, timingSafeEqual } from "node:crypto";
import type { DurableContext } from "./durable.js";
import { decode, encode } from "./codec.js";
import { errorMessage, FatalError } from "./errors.js";
import { handleRequest } from "./http.js";
import { summarizeRun, type StepSummary } from "./inspect.js";
import { localScheduler } from "./local.js";
import type { LLMProvider } from "./provider.js";
import { RunContext, type RuntimeDeps, type StartOptions } from "./context.js";
import { qstashScheduler, type Scheduler } from "./scheduler.js";
import { hookPayloadKey, schedulerKey, updateRun, webhookKey, type StateStore } from "./store.js";
import { hookToken, parseHookToken } from "./tokens.js";
import { TERMINAL_STATUSES, type ChildResult, type FlowPayload, type RunEvent, type RunMeta } from "./types.js";

export interface QStashOptions {
  token: string;
  /** Route the workflow endpoint is served at. Default: /api/flows/workflow */
  workflowPath?: string;
}

export interface LocalOptions {
  /** Multiplies every sleep and timeout. Default: 1 (real time). */
  timeScale?: number;
  /** Failed invocations before a run is marked failed. Default: 3. */
  maxInvocationAttempts?: number;
}

export interface FlowsConfig {
  store: StateStore;
  /** Public origin of this app. QStash calls back into it, and webhook URLs are built from it. */
  appUrl: string;
  /** Default model provider for agents. Agents can override it. */
  llm?: LLMProvider;
  /** Bearer token for the management API. Required unless `authorize` is set. */
  apiKey?: string;
  /** Custom auth for the management API. Takes precedence over apiKey. */
  authorize?: (req: Request) => boolean | Promise<boolean>;
  /** Prefix of the management API. Default: /api/flows */
  apiBasePath?: string;
  /** Retries for the initial trigger. Default: 3. */
  retries?: number;
  /** Run on QStash Workflow. Exactly one of qstash or local is required. */
  qstash?: QStashOptions;
  /** Run in-process with QStash's replay semantics. For tests and local development. */
  local?: LocalOptions;
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type WorkflowFn = (ctx: RunContext<any>) => Promise<unknown>;

const DEFAULT_API_BASE = "/api/flows";

export class Flows {
  readonly apiBasePath: string;
  private readonly registry = new Map<string, WorkflowFn>();
  private readonly scheduler: Scheduler;
  private readonly deps: RuntimeDeps;
  private readonly base: string;

  constructor(private readonly cfg: FlowsConfig) {
    if (!cfg.apiKey && !cfg.authorize) {
      throw new Error("agentflow: set apiKey or authorize to protect the management API");
    }
    if (Boolean(cfg.qstash) === Boolean(cfg.local)) {
      throw new Error("agentflow: configure exactly one of `qstash` or `local`");
    }
    this.apiBasePath = DEFAULT_API_BASE;
    this.base = cfg.appUrl.replace(/\/$/, "");
    const workflowPath = cfg.qstash?.workflowPath ?? `${DEFAULT_API_BASE}/workflow`;

    this.scheduler = cfg.qstash
      ? qstashScheduler({ token: cfg.qstash.token, url: `${this.base}${workflowPath}` })
      : localScheduler({
          timeScale: cfg.local?.timeScale,
          maxInvocationAttempts: cfg.local?.maxInvocationAttempts,
          invoke: (raw) => this.workflowBody(raw),
          onFailure: (payload, message) => this.recordFailure(payload, message),
        });

    this.deps = {
      store: cfg.store,
      llm: cfg.llm,
      startRun: (workflow, input, opts) => this.start(workflow, input, opts),
      publicUrl: (path) => `${this.base}${this.apiBasePath}${path}`,
    };
  }

  /** Registers a workflow by name. Call at module load so every route instance sees it. */
  define<I, O>(name: string, fn: (ctx: RunContext<I>) => Promise<O>): this {
    if (this.registry.has(name)) throw new Error(`agentflow: workflow "${name}" is already defined`);
    this.registry.set(name, fn as WorkflowFn);
    return this;
  }

  hasWorkflow(name: string): boolean {
    return this.registry.has(name);
  }

  /**
   * The body of the workflow endpoint. Pass it to serve() in your workflow route, along with
   * `serveOptions`. It dispatches to the registered workflow named in the payload.
   */
  readonly workflowBody = async (raw: DurableContext): Promise<void> => {
    const payload = raw.requestPayload;
    const fn = this.registry.get(payload.workflow);
    if (!fn) {
      await this.recordFailure(payload, `unknown workflow "${payload.workflow}"`);
      return;
    }

    const input = decode<unknown>(payload.input);
    const ctx = new RunContext<unknown>(raw, this.deps, payload.runId, payload.workflow, input);
    try {
      await raw.run("af:start", () => this.recordStart(payload));
      const output = await fn(ctx);
      await raw.run("af:complete", () => this.recordCompletion(payload, output ?? null));
    } catch (err) {
      // A fatal error fails the run. Record it durably, then end cleanly (no QStash retry).
      // Anything else is a control signal or a crash, so rethrow and let QStash retry.
      if (!(err instanceof FatalError)) throw err;
      await raw.run("af:failed", () => this.recordFailure(payload, err.message));
    }
  };

  /** Pass as the second argument to serve(). Runs after QStash has exhausted its retries. */
  readonly serveOptions = {
    failureFunction: async ({
      context,
      failResponse,
    }: {
      context: { requestPayload: FlowPayload };
      failResponse?: string;
    }) => {
      await this.recordFailure(context.requestPayload, failResponse || "workflow failed after retries");
    },
  };

  /** Starts a run. Returns immediately. The run continues in the background. */
  async start(workflow: string, input: unknown, opts: StartOptions = {}): Promise<{ runId: string }> {
    if (!this.registry.has(workflow)) throw new Error(`agentflow: unknown workflow "${workflow}"`);
    const runId = randomUUID();
    const now = Date.now();
    await this.cfg.store.saveRun({
      id: runId,
      workflow,
      status: "queued",
      input,
      parent: opts.parent,
      createdAt: now,
      updatedAt: now,
    });

    let schedulerRunId: string;
    try {
      schedulerRunId = await this.scheduler.trigger(
        { runId, workflow, input: encode(input) },
        { retries: opts.retries ?? this.cfg.retries ?? 3 },
      );
    } catch (err) {
      await updateRun(this.cfg.store, runId, { status: "failed", error: `trigger failed: ${errorMessage(err)}` });
      throw err;
    }
    await this.cfg.store.kvSet(schedulerKey(runId), schedulerRunId);
    return { runId };
  }

  /**
   * Delivers a payload to a hook. One-shot: the first payload wins. Works before the
   * hook opens, because the payload is stored and delivered at the wait (lookback).
   */
  async resumeHook(token: string, payload: unknown): Promise<{ accepted: boolean; reason?: string }> {
    const { runId, name } = parseHookToken(token);
    if (!(await this.cfg.store.getRun(runId))) return { accepted: false, reason: "run-not-found" };

    const first = await this.cfg.store.kvSetIfAbsent(hookPayloadKey(token), { payload });
    if (!first) return { accepted: false, reason: "already-resumed" };

    await this.cfg.store.appendEvent(runId, "hook.received", { name });
    const schedulerRunId = (await this.cfg.store.kvGet<string>(schedulerKey(runId))) ?? undefined;
    await this.scheduler.notify(token, encode(payload), schedulerRunId);
    return { accepted: true };
  }

  /** Resumes the hook behind a webhook URL. */
  async resumeWebhook(secret: string, payload: unknown): Promise<{ accepted: boolean; reason?: string }> {
    const mapping = await this.cfg.store.kvGet<{ token: string }>(webhookKey(secret));
    if (!mapping) return { accepted: false, reason: "unknown-secret" };
    return this.resumeHook(mapping.token, payload);
  }

  /** Approves or rejects a pending approval gate. */
  approve(runId: string, name: string, decision: { approved: boolean; reason?: string; by?: string }) {
    return this.resumeHook(hookToken(runId, name), decision);
  }

  async cancel(runId: string): Promise<void> {
    const schedulerRunId = await this.cfg.store.kvGet<string>(schedulerKey(runId));
    if (schedulerRunId) await this.scheduler.cancel(schedulerRunId);
    await updateRun(this.cfg.store, runId, { status: "cancelled" });
    await this.cfg.store.appendEvent(runId, "run.cancelled", {});
  }

  getRun(runId: string): Promise<RunMeta | null> {
    return this.cfg.store.getRun(runId);
  }

  events(runId: string, afterSeq: number, limit = 200): Promise<RunEvent[]> {
    return this.cfg.store.readEvents(runId, afterSeq, limit);
  }

  /** The step-by-step view of a run, derived from its event log. */
  async getSteps(runId: string): Promise<StepSummary[]> {
    const all: RunEvent[] = [];
    for (;;) {
      const page = await this.cfg.store.readEvents(runId, all.length, 500);
      all.push(...page);
      if (page.length < 500) break;
    }
    return summarizeRun(all);
  }

  /**
   * Async iterator over a run's events, in order. Ends when the run reaches a terminal status.
   * Use it from server code. Use the SSE route from browsers.
   */
  async *stream(runId: string, opts: { after?: number; signal?: AbortSignal; pollMs?: number } = {}): AsyncGenerator<RunEvent> {
    let cursor = opts.after ?? 0;
    const pollMs = opts.pollMs ?? 300;
    let drained = false;
    while (!opts.signal?.aborted) {
      const events = await this.events(runId, cursor, 200);
      for (const ev of events) {
        cursor = ev.seq;
        yield ev;
      }
      if (events.length > 0) continue;

      const run = await this.getRun(runId);
      if (!run) return;
      if (TERMINAL_STATUSES.includes(run.status)) {
        if (drained) return;
        drained = true;
        continue;
      }
      await new Promise((r) => setTimeout(r, pollMs));
    }
  }

  async authorize(req: Request): Promise<boolean> {
    if (this.cfg.authorize) return this.cfg.authorize(req);
    const a = Buffer.from(req.headers.get("authorization") ?? "");
    const b = Buffer.from(`Bearer ${this.cfg.apiKey}`);
    return a.length === b.length && timingSafeEqual(a, b);
  }

  /** Web-standard handler for the management API. Mount it on a catch-all route. */
  handle(req: Request): Promise<Response> {
    return handleRequest(this, req);
  }

  // ---- durable bookkeeping, called from inside steps ---------------------------------

  private async recordStart(payload: FlowPayload): Promise<void> {
    await updateRun(this.cfg.store, payload.runId, { status: "running" });
    await this.cfg.store.appendEvent(payload.runId, "run.started", { workflow: payload.workflow });
  }

  private async recordCompletion(payload: FlowPayload, output: unknown): Promise<void> {
    // Write the event before the status, so a reader that sees "completed" also sees the event.
    await this.cfg.store.appendEvent(payload.runId, "run.completed", { output });
    await updateRun(this.cfg.store, payload.runId, { status: "completed", output });
    const run = await this.cfg.store.getRun(payload.runId);
    if (run) await this.notifyParent(run, { status: "completed", childRunId: run.id, output, error: undefined });
  }

  /** Records a failure. Safe to call more than once for the same run. */
  async recordFailure(payload: FlowPayload, message: string): Promise<void> {
    const run = await this.cfg.store.getRun(payload.runId);
    if (!run || TERMINAL_STATUSES.includes(run.status)) return;
    await this.cfg.store.appendEvent(payload.runId, "run.failed", { error: message });
    await updateRun(this.cfg.store, payload.runId, { status: "failed", error: message });
    await this.notifyParent(run, { status: "failed", childRunId: run.id, output: null, error: message });
  }

  private async notifyParent(run: RunMeta, result: ChildResult): Promise<void> {
    if (!run.parent) return;
    await this.resumeHook(hookToken(run.parent.runId, run.parent.hook), result);
  }
}

export function createFlows(cfg: FlowsConfig): Flows {
  return new Flows(cfg);
}

