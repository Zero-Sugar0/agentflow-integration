import { test } from "node:test";
import assert from "node:assert/strict";
import { MockLanguageModelV3 } from "ai/test";
import { simulateReadableStream } from "ai";
import {
  createFlows, MemoryStore, aiSdkProvider, fallbackProvider, FatalError, RetryableError,
} from "../dist/index.js";

// ---- helpers ----------------------------------------------------------------------------

const finish = (reason) => ({
  type: "finish",
  finishReason: { unified: reason, raw: reason },
  usage: {
    inputTokens: { total: 5, noCache: 5, cacheRead: undefined, cacheWrite: undefined },
    outputTokens: { total: 3, text: 3, reasoning: undefined },
  },
});
const textTurn = (...deltas) => ({
  stream: simulateReadableStream({
    chunks: [
      { type: "stream-start", warnings: [] },
      { type: "text-start", id: "t" },
      ...deltas.map((d) => ({ type: "text-delta", id: "t", delta: d })),
      { type: "text-end", id: "t" },
      finish("stop"),
    ],
  }),
});
const toolTurn = (toolCallId, toolName, input) => ({
  stream: simulateReadableStream({
    chunks: [
      { type: "stream-start", warnings: [] },
      { type: "tool-call", toolCallId, toolName, input: JSON.stringify(input) },
      finish("tool-calls"),
    ],
  }),
});

function makeFlows(extra = {}) {
  const store = new MemoryStore();
  const flows = createFlows({
    store,
    appUrl: "https://app.test",
    apiKey: "k",
    local: { timeScale: 0.01 },
    ...extra,
  });
  return { flows, store };
}

async function waitTerminal(flows, runId, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const run = await flows.getRun(runId);
    if (["completed", "failed", "cancelled"].includes(run.status)) return run;
    if (Date.now() > deadline) throw new Error(`run ${runId} stuck in ${run.status}`);
    await new Promise((r) => setTimeout(r, 10));
  }
}

async function waitFor(fn, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > deadline) throw new Error("condition not met in time");
    await new Promise((r) => setTimeout(r, 10));
  }
}

const eventTypes = async (store, runId) =>
  (await store.readEvents(runId, 0, 10_000)).map((e) => e.type);

// ---- the provider layer ------------------------------------------------------------------

test("aiSdkProvider streams text deltas and returns tool calls through the AI SDK", async () => {
  const model = new MockLanguageModelV3({
    doStream: [toolTurn("call_1", "lookup", { q: "weather" })],
  });
  const provider = aiSdkProvider({ model });
  const seen = [];
  const res = await provider.generate(
    {
      messages: [{ role: "user", content: "hi" }],
      tools: { lookup: { description: "look up", inputSchema: { type: "object", properties: { q: { type: "string" } } } } },
    },
    { onText: (d) => seen.push(d) },
  );
  assert.equal(res.toolCalls.length, 1);
  assert.equal(res.toolCalls[0].name, "lookup");
  assert.deepEqual(res.toolCalls[0].input, { q: "weather" });
  assert.equal(res.finishReason, "tool-calls");
  // Tools are declared without execute, so the SDK must not run them.
  const sent = model.doStreamCalls[0];
  assert.ok(sent.tools.some((t) => t.name === "lookup"));
});

test("fallbackProvider moves to the next provider when one fails", async () => {
  const failing = { name: "a", generate: async () => { throw new Error("down"); } };
  const working = { name: "b", generate: async () => ({ text: "from b", toolCalls: [], finishReason: "stop" }) };
  const p = fallbackProvider([failing, working]);
  const res = await p.generate({ messages: [], tools: {} }, { onText() {} });
  assert.equal(res.text, "from b");
  assert.equal(p.name, "fallback(a > b)");
});

// ---- agents ---------------------------------------------------------------------------------

test("agent runs a tool, streams tokens, and records every step", async () => {
  let executed = 0;
  const model = new MockLanguageModelV3({
    doStream: [toolTurn("c1", "lookup", { q: "rain" }), textTurn("It ", "will rain.")],
  });
  const { flows, store } = makeFlows({ llm: aiSdkProvider({ model }) });
  flows.define("chat", async (ctx) => {
    const r = await ctx.agent("assistant", {
      system: "be brief",
      prompt: ctx.input.question,
      tools: {
        lookup: {
          description: "look up a term",
          inputSchema: { type: "object", properties: { q: { type: "string" } } },
          execute: async ({ q }) => {
            executed++;
            return { answer: `forecast for ${q}` };
          },
        },
      },
    });
    return { reply: r.text, turns: r.turns };
  });

  const { runId } = await flows.start("chat", { question: "weather?" });
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.deepEqual(run.output, { reply: "It will rain.", turns: 2 });
  assert.equal(executed, 1, "tool must run exactly once despite replays");

  const types = await eventTypes(store, runId);
  assert.ok(types.includes("token"), "tokens are streamed");
  const steps = await flows.getSteps(runId);
  const names = steps.map((s) => s.name);
  assert.ok(names.includes("assistant:turn:0"));
  assert.ok(names.includes("assistant:t0:c1:run"));
  assert.ok(steps.every((s) => s.status === "completed"));
});

test("tool approval: a rejection means the tool never runs and the model is told why", async () => {
  let executed = 0;
  const model = new MockLanguageModelV3({
    doStream: [toolTurn("r1", "refund", { amount: 500 }), textTurn("Refund declined.")],
  });
  const { flows, store } = makeFlows({ llm: aiSdkProvider({ model }) });
  flows.define("refunds", async (ctx) => {
    const r = await ctx.agent("support", {
      prompt: "refund 500",
      tools: {
        refund: {
          description: "refund",
          inputSchema: { type: "object" },
          requiresApproval: (args) => args.amount > 100,
          execute: async () => { executed++; return { ok: true }; },
        },
      },
    });
    return r.text;
  });

  const { runId } = await flows.start("refunds", {});
  const pending = await waitFor(async () => {
    const e = (await store.readEvents(runId, 0, 1000)).find((x) => x.type === "hook.created");
    return e;
  });
  assert.equal(pending.data.prompt, 'Allow tool "refund"?');

  const approvalName = pending.data.name;
  const res = await flows.approve(runId, approvalName, { approved: false, reason: "too large", by: "ops" });
  assert.equal(res.accepted, true);

  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.equal(run.output, "Refund declined.");
  assert.equal(executed, 0);

  // A second decision for the same gate is refused: hooks are one-shot.
  const again = await flows.approve(runId, approvalName, { approved: true });
  assert.equal(again.accepted, false);
});

test("tool approval: an approved call runs once and the decision is recorded", async () => {
  let executed = 0;
  const model = new MockLanguageModelV3({
    doStream: [toolTurn("r2", "refund", { amount: 500 }), textTurn("Done.")],
  });
  const { flows, store } = makeFlows({ llm: aiSdkProvider({ model }) });
  flows.define("refunds2", async (ctx) => {
    const r = await ctx.agent("support", {
      prompt: "refund",
      tools: {
        refund: {
          description: "refund",
          inputSchema: { type: "object" },
          requiresApproval: true,
          execute: async () => { executed++; return "refunded"; },
        },
      },
    });
    return r.text;
  });
  const { runId } = await flows.start("refunds2", {});
  const gate = await waitFor(async () =>
    (await store.readEvents(runId, 0, 1000)).find((x) => x.type === "hook.created"),
  );
  await flows.approve(runId, gate.data.name, { approved: true, by: "alice" });
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.equal(executed, 1);
  const resolved = (await store.readEvents(runId, 0, 1000)).find((x) => x.type === "hook.resolved");
  assert.equal(resolved.data.payload.by, "alice");
});

test("agent tool failures go back to the model after retries, not to the run", async () => {
  let attempts = 0;
  const model = new MockLanguageModelV3({
    doStream: [toolTurn("x1", "flaky", {}), textTurn("Sorry, the lookup is down.")],
  });
  const { flows } = makeFlows({ llm: aiSdkProvider({ model }) });
  flows.define("flaky", async (ctx) => {
    const r = await ctx.agent("a", {
      prompt: "go",
      maxAttempts: 2,
      tools: {
        flaky: {
          description: "always fails",
          inputSchema: { type: "object" },
          execute: async () => { attempts++; throw new Error("upstream 500"); },
        },
      },
    });
    return r.text;
  });
  const { runId } = await flows.start("flaky", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.equal(run.output, "Sorry, the lookup is down.");
  assert.equal(attempts, 2, "two attempts before giving up");
  const tool = (await flows.getSteps(runId)).find((s) => s.name.endsWith(":run#1") || s.name.includes(":run"));
  assert.ok(tool);
});

test("onFailure: fail-run escalates a tool's failure to the whole run", async () => {
  const model = new MockLanguageModelV3({ doStream: [toolTurn("y1", "strict", {})] });
  const { flows } = makeFlows({ llm: aiSdkProvider({ model }) });
  flows.define("strict", async (ctx) => {
    const r = await ctx.agent("a", {
      prompt: "go",
      maxAttempts: 1,
      tools: {
        strict: {
          description: "x",
          inputSchema: { type: "object" },
          onFailure: "fail-run",
          execute: async () => { throw new FatalError("policy violation"); },
        },
      },
    });
    return r.text;
  });
  const { runId } = await flows.start("strict", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "failed");
  assert.match(run.error, /policy violation/);
});

// ---- durable semantics -------------------------------------------------------------------

test("a step runs once per attempt, and its result is cached across replays", async () => {
  const calls = { a: 0, b: 0 };
  const { flows, store } = makeFlows();
  flows.define("cache", async (ctx) => {
    const a = await ctx.step("a", async () => { calls.a++; return 1; });
    await ctx.sleep("pause", "1s");
    const b = await ctx.step("b", async () => { calls.b++; return a + 1; });
    return b;
  });
  const { runId } = await flows.start("cache", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.equal(run.output, 2);
  assert.equal(calls.a, 1, "completed step must not re-run on replay");
  assert.equal(calls.b, 1);
  assert.ok((await eventTypes(store, runId)).includes("sleep.started"));
});

test("retries: a failing step succeeds on a later attempt, and every attempt is recorded", async () => {
  let n = 0;
  const { flows } = makeFlows();
  flows.define("retry", async (ctx) =>
    ctx.step("flaky", async () => {
      n++;
      if (n < 3) throw new Error(`transient ${n}`);
      return "ok";
    }),
  );
  const { runId } = await flows.start("retry", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.equal(run.output, "ok");
  assert.equal(n, 3);
  const [step] = (await flows.getSteps(runId)).filter((s) => s.name === "flaky");
  assert.equal(step.status, "completed");
});

test("retries exhausted: the run fails after maxAttempts with the last error", async () => {
  let n = 0;
  const { flows } = makeFlows();
  flows.define("exhaust", async (ctx) =>
    ctx.step("always", async () => { n++; throw new Error("boom"); }, { maxAttempts: 2 }),
  );
  const { runId } = await flows.start("exhaust", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "failed");
  assert.equal(n, 2);
  assert.match(run.error, /after 2 attempts: boom/);
});

test("FatalError fails the step immediately with no retry", async () => {
  let n = 0;
  const { flows } = makeFlows();
  flows.define("fatal", async (ctx) =>
    ctx.step("bad-input", async () => {
      n++;
      throw new FatalError("missing customer id");
    }),
  );
  const { runId } = await flows.start("fatal", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "failed");
  assert.equal(n, 1, "fatal errors are never retried");
  assert.match(run.error, /missing customer id/);
});

test("RetryableError with retryAfter waits that long as a durable sleep before retrying", async () => {
  let n = 0;
  const { flows, store } = makeFlows();
  flows.define("ratelimited", async (ctx) =>
    ctx.step("api", async () => {
      n++;
      if (n === 1) throw new RetryableError("429", { retryAfter: "30s" });
      return "fine";
    }),
  );
  const { runId } = await flows.start("ratelimited", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.equal(run.output, "fine");
  const failed = (await store.readEvents(runId, 0, 1000)).find((e) => e.type === "step.failed");
  assert.equal(failed.data.retryInSeconds, 30, "the scheduled wait is recorded in the event log");
  const steps = await flows.getSteps(runId);
  assert.equal(steps.find((s) => s.name === "api").status, "completed");
});

test("hooks time out and report it as data, not an exception", async () => {
  const { flows } = makeFlows();
  flows.define("slow-hook", async (ctx) => {
    const res = await ctx.hook("never", { timeout: "1s" });
    return res;
  });
  const { runId } = await flows.start("slow-hook", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.deepEqual(run.output, { timedOut: true, payload: null });
});

test("lookback: a hook resumed before the workflow reaches it still delivers its payload", async () => {
  const { flows } = makeFlows();
  flows.define("early", async (ctx) => {
    await ctx.sleep("wait-a-bit", "1s");
    const res = await ctx.hook("decision");
    return res.payload;
  });
  const { runId } = await flows.start("early", {});
  // Resume while the run is still sleeping, long before the hook opens.
  const res = await flows.resumeHook(`hook:${runId}:decision`, { go: true });
  assert.equal(res.accepted, true);
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.deepEqual(run.output, { go: true });
});

test("webhooks: a POST to the public URL resumes the awaiting run", async () => {
  const { flows } = makeFlows();
  flows.define("hooked", async (ctx) => {
    const handle = await ctx.openWebhook("payment");
    const res = await ctx.awaitWebhook(handle, { timeout: "1d" });
    return { url: handle.url, got: res.payload };
  });
  const { runId } = await flows.start("hooked", {});
  const { runId: _ignore, ...rest } = {};
  const created = await waitFor(async () =>
    (await flows.events(runId, 0, 1000)).find((e) => e.type === "webhook.created"),
  );
  const url = new URL(created.data.url);
  const secretPath = url.pathname.replace("/api/flows/webhooks/", "");
  const res = await flows.handle(
    new Request(`https://app.test/api/flows/webhooks/${secretPath}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ paid: 42 }),
    }),
  );
  assert.equal(res.status, 202);
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.deepEqual(run.output.got, { paid: 42 });
  assert.equal(rest && true, true);
});

test("webhook secrets are one-shot and unknown secrets are rejected", async () => {
  const { flows } = makeFlows();
  flows.define("once", async (ctx) => {
    const h = await ctx.openWebhook("cb");
    await ctx.awaitWebhook(h, { timeout: "1d" });
    return "done";
  });
  const { runId } = await flows.start("once", {});
  const created = await waitFor(async () =>
    (await flows.events(runId, 0, 1000)).find((e) => e.type === "webhook.created"),
  );
  const secret = created.data.url.split("/").pop();
  const post = () =>
    flows.handle(new Request(`https://app.test/api/flows/webhooks/${secret}`, { method: "POST", body: "{}" }));
  assert.equal((await post()).status, 202);
  assert.equal((await post()).status, 409);
  const bogus = await flows.handle(new Request("https://app.test/api/flows/webhooks/nope", { method: "POST", body: "{}" }));
  assert.equal(bogus.status, 404);
  await waitTerminal(flows, runId);
});

test("child workflows: the parent receives the child's output as data", async () => {
  const { flows } = makeFlows();
  flows.define("child", async (ctx) => ctx.step("calc", async () => ctx.input.n * 2));
  flows.define("parent", async (ctx) => {
    const res = await ctx.invoke("double", "child", { n: 21 });
    return { status: res.status, value: res.output };
  });
  const { runId } = await flows.start("parent", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.deepEqual(run.output, { status: "completed", value: 42 });
});

test("child workflows: a failing child is reported to the parent, which can decide what to do", async () => {
  const { flows } = makeFlows();
  flows.define("bad-child", async (ctx) =>
    ctx.step("x", async () => { throw new FatalError("nope"); }),
  );
  flows.define("careful-parent", async (ctx) => {
    const res = await ctx.invoke("risky", "bad-child", {});
    return res.status;
  });
  const { runId } = await flows.start("careful-parent", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.equal(run.output, "failed");
});

test("cancel stops a sleeping run and nothing completes afterwards", async () => {
  const { flows, store } = makeFlows({ local: { timeScale: 1 } });
  flows.define("long", async (ctx) => {
    await ctx.sleep("nap", "5s");
    return ctx.step("after", async () => "never");
  });
  const { runId } = await flows.start("long", {});
  await waitFor(async () => (await flows.getRun(runId)).status === "running");
  await flows.cancel(runId);
  await new Promise((r) => setTimeout(r, 300));
  const run = await flows.getRun(runId);
  assert.equal(run.status, "cancelled");
  assert.ok(!(await eventTypes(store, runId)).includes("run.completed"));
});

test("a fatal error is recorded once, even if the run is replayed", async () => {
  const { flows, store } = makeFlows();
  flows.define("replayed-fatal", async (ctx) => {
    await ctx.sleep("s", "1s");
    return ctx.step("f", async () => { throw new FatalError("bad"); });
  });
  const { runId } = await flows.start("replayed-fatal", {});
  await waitTerminal(flows, runId);
  const failures = (await eventTypes(store, runId)).filter((t) => t === "run.failed");
  assert.equal(failures.length, 1);
});

test("streaming: flows.stream yields events in order and ends when the run finishes", async () => {
  const { flows } = makeFlows();
  flows.define("streamy", async (ctx) => {
    await ctx.emit("progress", { pct: 50 });
    return ctx.step("s", async () => "x");
  });
  const { runId } = await flows.start("streamy", {});
  const seen = [];
  for await (const ev of flows.stream(runId, { pollMs: 5 })) seen.push(ev);
  const seqs = seen.map((e) => e.seq);
  assert.deepEqual(seqs, [...seqs].sort((a, b) => a - b));
  assert.equal(new Set(seqs).size, seqs.length);
  assert.ok(seen.some((e) => e.type === "progress"));
  assert.equal(seen.at(-1).type, "run.completed");
});

// ---- HTTP surface ------------------------------------------------------------------------

test("HTTP API: auth, start, status, steps, hook 409 on replay, unknown routes", async () => {
  const { flows } = makeFlows();
  flows.define("api", async (ctx) => {
    const res = await ctx.hook("ok", { timeout: "1d" });
    return res.payload;
  });
  const base = "https://app.test/api/flows";
  const auth = { authorization: "Bearer k", "content-type": "application/json" };

  assert.equal((await flows.handle(new Request(`${base}/runs/x`))).status, 401);

  const started = await flows.handle(new Request(`${base}/runs`, {
    method: "POST", headers: auth, body: JSON.stringify({ workflow: "api", input: {} }),
  }));
  assert.equal(started.status, 202);
  const { runId } = await started.json();

  const hook = await waitFor(async () => {
    const r = await flows.handle(new Request(`${base}/runs/${runId}/steps`, { headers: auth }));
    const body = await r.json();
    return body.steps.find((s) => s.kind === "hook" && s.status === "waiting");
  });
  assert.ok(hook);

  const resumed = await flows.handle(new Request(`${base}/runs/${runId}/hooks/ok`, {
    method: "POST", headers: auth, body: JSON.stringify({ v: 1 }),
  }));
  assert.equal(resumed.status, 202);
  const again = await flows.handle(new Request(`${base}/runs/${runId}/hooks/ok`, {
    method: "POST", headers: auth, body: JSON.stringify({ v: 2 }),
  }));
  assert.equal(again.status, 409);

  const run = await waitTerminal(flows, runId);
  assert.deepEqual(run.output, { v: 1 });

  const unknownWf = await flows.handle(new Request(`${base}/runs`, {
    method: "POST", headers: auth, body: JSON.stringify({ workflow: "nope" }),
  }));
  assert.equal(unknownWf.status, 404);

  const missing = await flows.handle(new Request(`${base}/runs/does-not-exist`, { headers: auth }));
  assert.equal(missing.status, 404);
});

test("HTTP API: the SSE endpoint streams events with ids and closes after a terminal status", async () => {
  const { flows } = makeFlows();
  flows.define("sse", async (ctx) => ctx.step("only", async () => "done"));
  const { runId } = await flows.start("sse", {});
  await waitTerminal(flows, runId);
  const res = await flows.handle(new Request(`https://app.test/api/flows/runs/${runId}/events`, {
    headers: { authorization: "Bearer k" },
  }));
  assert.equal(res.headers.get("content-type"), "text/event-stream");
  const body = await res.text();
  const ids = [...body.matchAll(/^id: (\d+)$/gm)].map((m) => Number(m[1]));
  assert.ok(ids.length > 0);
  assert.deepEqual(ids, [...ids].sort((a, b) => a - b));
  assert.match(body, /event: run\.completed/);

  const resumed = await flows.handle(new Request(`https://app.test/api/flows/runs/${runId}/events`, {
    headers: { authorization: "Bearer k", "last-event-id": String(ids[1]) },
  }));
  const resumedIds = [...(await resumed.text()).matchAll(/^id: (\d+)$/gm)].map((m) => Number(m[1]));
  assert.deepEqual(resumedIds, ids.slice(2));
});

test("configuration guards: refuses an unprotected API or an ambiguous scheduler", () => {
  const store = new MemoryStore();
  assert.throws(() => createFlows({ store, appUrl: "https://x", local: {} }), /apiKey or authorize/);
  assert.throws(() => createFlows({ store, appUrl: "https://x", apiKey: "k" }), /exactly one/);
  assert.throws(
    () => createFlows({ store, appUrl: "https://x", apiKey: "k", local: {}, qstash: { token: "t" } }),
    /exactly one/,
  );
});

test("a turn with several tool calls runs each exactly once, in order", async () => {
  const order = [];
  const model = new MockLanguageModelV3({
    doStream: [
      {
        stream: simulateReadableStream({
          chunks: [
            { type: "stream-start", warnings: [] },
            { type: "tool-call", toolCallId: "a", toolName: "step_one", input: "{}" },
            { type: "tool-call", toolCallId: "b", toolName: "step_two", input: "{}" },
            finish("tool-calls"),
          ],
        }),
      },
      textTurn("both done"),
    ],
  });
  const { flows } = makeFlows({ llm: aiSdkProvider({ model }) });
  const tool = (label) => ({
    description: label,
    inputSchema: { type: "object" },
    execute: async () => { order.push(label); return label; },
  });
  flows.define("multi", async (ctx) => {
    const r = await ctx.agent("m", {
      prompt: "go",
      tools: { step_one: tool("one"), step_two: tool("two") },
    });
    return r.text;
  });
  const { runId } = await flows.start("multi", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.equal(run.output, "both done");
  assert.deepEqual(order, ["one", "two"]);
});

test("a crashed invocation is retried and completed steps are not re-run", async () => {
  let crashes = 0;
  let stepRuns = 0;
  const { flows } = makeFlows();
  flows.define("crashy", async (ctx) => {
    const v = await ctx.step("work", async () => { stepRuns++; return "v"; });
    if (crashes === 0) {
      crashes++;
      // A plain error outside any step crashes the invocation, the way a dead worker would.
      throw new Error("worker crashed");
    }
    return v;
  });
  const { runId } = await flows.start("crashy", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.equal(run.output, "v");
  assert.equal(stepRuns, 1, "the completed step must not run again after the crash");
});

// ---- serialization fidelity -------------------------------------------------------------

test("serialization: Date, Map, Set, bytes and BigInt survive steps, hooks, events, input and output", async () => {
  const { flows, store } = makeFlows();
  const when = new Date("2026-06-01T10:00:00.000Z");
  flows.define("typed", async (ctx) => {
    const seenInput = ctx.input.when;
    const fromStep = await ctx.step("build", async () => ({
      when: new Date(0),
      tags: new Map([["k", new Set([1, 2])]]),
      bytes: new Uint8Array([9, 8, 7]),
      big: 12345678901234567890n,
    }));
    await ctx.emit("typed-event", { at: when });
    const got = await ctx.hook("payload");
    return { seenInput, fromStep, got: got.payload };
  });

  const { runId } = await flows.start("typed", { when });
  await waitFor(async () => (await store.readEvents(runId, 0, 1000)).some((e) => e.type === "hook.created"));
  await flows.resumeHook(`hook:${runId}:payload`, {
    at: new Date(1),
    m: new Map([["x", 1]]),
  });
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");

  assert.ok(run.output.seenInput instanceof Date, "input Date");
  assert.equal(run.output.seenInput.toISOString(), when.toISOString());
  assert.ok(run.output.fromStep.when instanceof Date);
  assert.ok(run.output.fromStep.tags instanceof Map);
  assert.ok(run.output.fromStep.tags.get("k") instanceof Set);
  assert.deepEqual([...run.output.fromStep.tags.get("k")], [1, 2]);
  assert.ok(run.output.fromStep.bytes instanceof Uint8Array);
  assert.deepEqual([...run.output.fromStep.bytes], [9, 8, 7]);
  assert.equal(run.output.fromStep.big, 12345678901234567890n);
  assert.ok(run.output.got.at instanceof Date, "hook payload Date");
  assert.ok(run.output.got.m instanceof Map, "hook payload Map");

  const ev = (await store.readEvents(runId, 0, 1000)).find((e) => e.type === "typed-event");
  assert.ok(ev.data.at instanceof Date, "event data Date");
});

test("serialization: undefined inside a step result survives replay", async () => {
  const { flows } = makeFlows();
  flows.define("nothing", async (ctx) => {
    const v = await ctx.step("void", async () => undefined);
    return { v };
  });
  const { runId } = await flows.start("nothing", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.equal(run.status, "completed");
  assert.equal(run.output.v, undefined);
  assert.ok("v" in run.output);
});

// ---- parallel steps ---------------------------------------------------------------------

test("Promise.all: steps run side by side, not one after another", async () => {
  const counts = { a: 0, b: 0 };
  const { flows } = makeFlows();
  flows.define("fanout", async (ctx) => {
    const [a, b] = await Promise.all([
      ctx.step("a", async () => { counts.a++; await sleep(80); return "A"; }),
      ctx.step("b", async () => { counts.b++; await sleep(80); return "B"; }),
    ]);
    return a + b;
  });
  const started = Date.now();
  const { runId } = await flows.start("fanout", {});
  const run = await waitTerminal(flows, runId);
  const elapsed = Date.now() - started;
  assert.equal(run.status, "completed");
  assert.equal(run.output, "AB");
  assert.deepEqual(counts, { a: 1, b: 1 }, "each branch runs exactly once");
  assert.ok(elapsed < 250, `expected concurrent execution, took ${elapsed}ms`);
});

test("agent: a turn's tool calls run concurrently and results keep the model's order", async () => {
  let inFlight = 0;
  let peak = 0;
  const slow = (label) => ({
    description: label,
    inputSchema: { type: "object" },
    execute: async () => {
      inFlight++;
      peak = Math.max(peak, inFlight);
      await sleep(80);
      inFlight--;
      return label;
    },
  });
  const model = new MockLanguageModelV3({
    doStream: [
      {
        stream: simulateReadableStream({
          chunks: [
            { type: "stream-start", warnings: [] },
            { type: "tool-call", toolCallId: "p", toolName: "alpha", input: "{}" },
            { type: "tool-call", toolCallId: "q", toolName: "beta", input: "{}" },
            finish("tool-calls"),
          ],
        }),
      },
      textTurn("parallel ok"),
    ],
  });
  const { flows } = makeFlows({ llm: aiSdkProvider({ model }) });
  flows.define("par-agent", async (ctx) => {
    const r = await ctx.agent("p", { prompt: "go", tools: { alpha: slow("alpha"), beta: slow("beta") } });
    return r.text;
  });
  const { runId } = await flows.start("par-agent", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.equal(run.output, "parallel ok");
  assert.equal(peak, 2, "both tools were in flight at the same time");

  // The tool results reach the model in the order the model requested them.
  const second = model.doStreamCalls[1].prompt;
  const toolResults = second.filter((m) => m.role === "tool").flatMap((m) => m.content);
  assert.deepEqual(toolResults.map((r) => r.toolCallId), ["p", "q"]);
});

test("Promise.all: one failing branch fails the run, and the sibling still ran exactly once", async () => {
  const counts = { ok: 0, bad: 0 };
  const { flows } = makeFlows();
  flows.define("partial", async (ctx) => {
    await Promise.all([
      ctx.step("ok-branch", async () => { counts.ok++; await sleep(30); return 1; }),
      ctx.step("bad-branch", async () => { counts.bad++; throw new FatalError("boom"); }),
    ]);
    return "unreachable";
  });
  const { runId } = await flows.start("partial", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "failed");
  assert.match(run.error, /boom/);
  assert.equal(counts.ok, 1, "the sibling branch is not re-run");
  assert.equal(counts.bad, 1);
});

test("agent: an approval inside a parallel turn gates only its own tool", async () => {
  const executed = [];
  const model = new MockLanguageModelV3({
    doStream: [
      {
        stream: simulateReadableStream({
          chunks: [
            { type: "stream-start", warnings: [] },
            { type: "tool-call", toolCallId: "safe", toolName: "lookup", input: "{}" },
            { type: "tool-call", toolCallId: "risky", toolName: "refund", input: JSON.stringify({ amount: 900 }) },
            finish("tool-calls"),
          ],
        }),
      },
      textTurn("handled"),
    ],
  });
  const { flows, store } = makeFlows({ llm: aiSdkProvider({ model }) });
  flows.define("gated", async (ctx) => {
    const r = await ctx.agent("g", {
      prompt: "go",
      tools: {
        lookup: {
          description: "lookup",
          inputSchema: { type: "object" },
          execute: async () => { executed.push("lookup"); return "found"; },
        },
        refund: {
          description: "refund",
          inputSchema: { type: "object" },
          requiresApproval: (args) => args.amount > 100,
          execute: async () => { executed.push("refund"); return "refunded"; },
        },
      },
    });
    return r.text;
  });
  const { runId } = await flows.start("gated", {});
  const gate = await waitFor(async () =>
    (await store.readEvents(runId, 0, 1000)).find((e) => e.type === "hook.created"),
  );
  // The safe tool runs while the refund waits for a human.
  await waitFor(async () => executed.includes("lookup"));
  assert.deepEqual(executed, ["lookup"]);
  await flows.approve(runId, gate.data.name, { approved: true, by: "ops" });

  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.equal(run.output, "handled");
  assert.deepEqual([...executed].sort(), ["lookup", "refund"]);
});

test("parallel steps survive a crashed invocation without re-running completed branches", async () => {
  const counts = { a: 0, b: 0 };
  let crashed = false;
  const { flows } = makeFlows();
  flows.define("crash-fan", async (ctx) => {
    const res = await Promise.all([
      ctx.step("pa", async () => { counts.a++; return 1; }),
      ctx.step("pb", async () => { counts.b++; return 2; }),
    ]);
    if (!crashed) {
      crashed = true;
      throw new Error("worker died after the fan-out");
    }
    return res;
  });
  const { runId } = await flows.start("crash-fan", {});
  const run = await waitTerminal(flows, runId);
  assert.equal(run.status, "completed");
  assert.deepEqual(run.output, [1, 2]);
  assert.deepEqual(counts, { a: 1, b: 1 });
});

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}
