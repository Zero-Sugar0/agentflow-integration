# agentflow

Durable, streaming, approval-gated agent workflows on Upstash QStash Workflow.
Works with any AI SDK provider: Vercel AI Gateway, OpenAI, Google, Anthropic, Mistral, Bedrock,
OpenAI-compatible endpoints, or your own backend.

Every step is its own durable unit. You can watch each one as it happens, approve tool calls,
wait on webhooks, sleep for days, and call child workflows.

## Install

```bash
npm install agentflow ai
npm install @ai-sdk/openai   # or @ai-sdk/google, @ai-sdk/anthropic, ... only the ones you use
```

## Quick start

```ts
import { createFlows, MemoryStore, aiSdkProvider, FatalError } from "agentflow";

const flows = createFlows({
  store: new MemoryStore(),                     // use UpstashStore in production
  appUrl: "https://app.example.com",
  llm: aiSdkProvider({ model: "anthropic/claude-sonnet-5" }), // Vercel AI Gateway
  apiKey: process.env.AGENTFLOW_API_KEY!,
  qstash: { token: process.env.QSTASH_TOKEN! },  // or: local: {} for development
});

flows.define("refund-agent", async (ctx) => {
  const order = await ctx.step("load-order", () => db.orders.find(ctx.input.orderId));
  if (!order) throw new FatalError("unknown order");   // fails the run, no retries

  const result = await ctx.agent("support", {
    prompt: ctx.input.message,
    tools: {
      issue_refund: {
        description: "Refund an amount to the original payment method",
        inputSchema: { type: "object", properties: { amount: { type: "number" } }, required: ["amount"] },
        requiresApproval: ({ amount }) => amount > 100,   // a human decides above 100
        execute: ({ amount }) => payments.refund(order.id, amount),
      },
    },
  });

  const ack = await ctx.hook("customer-ack", { timeout: "2d" }); // waits for POST /runs/:id/hooks/customer-ack
  return { reply: result.text, acknowledged: !ack.timedOut };
});
```

Mount the routes (see `examples/nextjs`):

```ts
// app/api/flows/workflow/route.ts      QStash calls this once per step
export const { POST } = serve(flows.workflowBody, flows.serveOptions);

// app/api/flows/[...path]/route.ts     management API and public webhooks
export const GET = (req: Request) => flows.handle(req);
export const POST = (req: Request) => flows.handle(req);
```

## Providers

Every built-in provider goes through the AI SDK, so there's one adapter and one code path:

| You want | Use |
|---|---|
| Vercel AI Gateway (hundreds of models, one key) | `aiSdkProvider({ model: "openai/gpt-5.6-sol" })` |
| OpenAI | `aiSdkProvider({ model: openai("gpt-5") })` |
| Google | `aiSdkProvider({ model: google("gemini-3.8-flash") })` |
| Anthropic | `aiSdkProvider({ model: anthropic("claude-sonnet-5") })` |
| Any OpenAI-compatible server | `aiSdkProvider({ model: createOpenAICompatible({...})("model") })` |
| Failover between providers | `fallbackProvider([primary, backup])` |
| Anything else | implement `LLMProvider` (`generate(req, { onText })`) |

## Durable semantics

| Primitive | What it does |
|---|---|
| `ctx.step(name, fn, { maxAttempts })` | Each attempt is a durable step. The result is cached and never re-run. |
| `FatalError` | Fails at once. No retries. |
| `RetryableError({ retryAfter })` | Waits that long as a durable sleep, then retries. |
| other errors | Retried with exponential backoff up to `maxAttempts`. |
| `ctx.sleep(name, "1d")` | Suspends without holding compute. |
| `ctx.hook(name, { timeout })` | Waits for `flows.resumeHook(token, payload)`. One-shot. Lookback: a payload that arrives early is kept. |
| `ctx.openWebhook(name)` + `ctx.awaitWebhook(handle)` | A public URL with an unguessable secret. A POST resumes the run. |
| `ctx.approval(name, { prompt, details })` | A hook with a yes/no decision and the reviewer's identity. A timeout counts as rejection. |
| `ctx.invoke(name, workflow, input)` | Runs a child workflow and returns its output or error as data. |
| `ctx.agent(name, config)` | A tool-calling loop. Each turn streams tokens. Each tool call is a step with retries and optional approval. |
| `ctx.emit(type, data)` | Adds a custom event to the stream. |
| `flows.start` / `getRun` / `cancel` | Start, read, and cancel runs from code. |
| `flows.stream(runId)` | Async iterator over events. |
| `flows.getSteps(runId)` | The step-by-step view: status, attempts, durations, errors, waits. |

## HTTP API

```
POST   /api/flows/runs                          { workflow, input }                 -> 202 { runId }
GET    /api/flows/runs/:id                      run status and output
GET    /api/flows/runs/:id/steps                step-by-step view
GET    /api/flows/runs/:id/events               SSE, resumable with Last-Event-ID or ?after=
POST   /api/flows/runs/:id/approvals/:name      { approved, reason?, by? }
POST   /api/flows/runs/:id/hooks/:name          <any JSON>
POST   /api/flows/runs/:id/cancel
POST   /api/flows/webhooks/:secret              public, authenticated by the secret in the URL
```

## Rules for workflow code

QStash replays your workflow function on every step, so:

1. Put side effects in `ctx.step` or in tool `execute` functions, never directly in the workflow body.
2. Keep code between steps deterministic: no `Date.now()` or `Math.random()` deciding which step runs next.
3. Step results must be JSON-serializable.
4. Don't wrap `ctx.*` calls in a `try/catch` that swallows them. Only `FatalError` is meant to be caught.
5. Each `ctx.emit` called from the workflow body is its own durable step. Emit from inside steps where you can.

## Live integration check

The suite runs on a mock model and the local runner. To check the real stack, deploy the example app and run the harness against it. QStash has to reach your app, so it can't run against localhost unless you tunnel it.

You need: a QStash token, an Upstash Redis database (REST URL and token), a model key (an AI Gateway key, or an OpenAI/Google/Anthropic key for the matching provider), and a deployed `APP_URL`.

```bash
APP_URL=https://your-app.vercel.app AGENTFLOW_API_KEY=... npm run integration
```

It starts a refund run, approves the approval gate, resumes the customer hook, checks the steps view and the event stream (including resume with `Last-Event-ID`), confirms auth is enforced, and cancels a second run. It exits non-zero if any check fails.

## Testing locally

```ts
const flows = createFlows({ store: new MemoryStore(), appUrl: "http://localhost", apiKey: "k", local: { timeScale: 0.01 } });
```

The local runner replays the way QStash does: a completed step ends the invocation, the next one replays from the top, cached results are returned, and sleeps and waits park the run. Code that depends on non-determinism shows up in tests here. The suite runs with `npm test`.

## Compared with Vercel Workflow SDK

**Covered:** steps with retries, `FatalError`, `RetryableError` with `retryAfter`, `sleep`, hooks with `resumeHook`, webhooks, `start`/`getRun`/`cancel`, streaming, step observability, agents with tool approval, and child workflows.

**Different on purpose:**
- Any model provider through the AI SDK, not only Vercel's stack. Stores and schedulers are pluggable too.
- Approvals carry the reviewer's identity and reason, and a rejected tool call is handed back to the model so it can recover.
- Tool failures go back to the model by default. `onFailure: "fail-run"` escalates them.
- Fallback chains across providers.
- Streaming is an ordered event log over SSE, with resume by `Last-Event-ID`, and you can read it from code with an async iterator.

**Serialization:** values cross every durable boundary with devalue, the library Workflow SDK uses. That covers `Date`, `Map`, `Set`, `RegExp`, `BigInt`, `URL`, typed arrays, and cyclic references in step results, hook payloads, run input and output, events, and stored records. Functions and symbols are rejected with an error. One exception: the HTTP API speaks JSON, so a `Date` in a response body arrives as an ISO string.

**Parallel steps:** `Promise.all` works. Steps started together run side by side, each one is durable and retried on its own, and the results come back in order. Tool calls in one model turn run in parallel the same way.

**Not covered:**
- No CLI, dashboard, or `wakeUp`. The step view is available through the API and code.
- No Python SDK.

## Known limitations

- **Live services are unverified until the integration check passes.** The local runner models QStash's replay rules, but it is not QStash. Treat the first integration run as the real test.
- **Token duplication on retry.** If a model turn fails after streaming some tokens, its retry streams them again. Clients should key on `turn`.
- **Fallback partial output.** Text streamed by a failed provider is not retracted before the fallback answers.
- **Message count.** Each step, sleep start, hook open, and resolution is its own QStash step, so a run uses more messages than the minimum. Compare this against your Workflow SDK bill at your real volume.
- **Platform limits.** One step must finish within the platform's function time limit, including a single model call.
- **Run listing.** There is no list endpoint. Add an index in your store if you need one.
- **Authorization is your responsibility.** `apiKey` is one shared secret. For per-user access pass `authorize` and check run ownership.
