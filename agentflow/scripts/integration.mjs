#!/usr/bin/env node
/**
 * Live integration check against a DEPLOYED app (QStash has to reach APP_URL, so this cannot run on localhost
 * unless you tunnel it). It exercises the real QStash scheduler, your real store, and your real model.
 *
 * Required env:
 *   APP_URL            public origin of the deployed app, e.g. https://your-app.vercel.app
 *   AGENTFLOW_API_KEY  the bearer key the app was deployed with
 * Optional:
 *   WORKFLOW           default: refund-agent
 *   INPUT              JSON input for the run
 *   TIMEOUT_MS         default: 600000
 */
const APP_URL = process.env.APP_URL?.replace(/\/$/, "");
const KEY = process.env.AGENTFLOW_API_KEY;
const WORKFLOW = process.env.WORKFLOW ?? "refund-agent";
const INPUT = JSON.parse(process.env.INPUT ?? '{"orderId":"o_1","message":"Please refund 500 for order o_1, the item arrived broken."}');
const TIMEOUT_MS = Number(process.env.TIMEOUT_MS ?? 600_000);

if (!APP_URL || !KEY) {
  console.error("Set APP_URL and AGENTFLOW_API_KEY.");
  process.exit(2);
}

const api = `${APP_URL}/api/flows`;
const headers = { authorization: `Bearer ${KEY}`, "content-type": "application/json" };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const results = [];
const check = (name, ok, detail = "") => {
  results.push({ name, ok });
  console.log(`${ok ? "PASS" : "FAIL"}  ${name}${detail ? `  (${detail})` : ""}`);
};

async function call(method, path, body) {
  const res = await fetch(`${api}${path}`, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await res.text();
  let json;
  try { json = JSON.parse(text); } catch { json = text; }
  return { status: res.status, body: json };
}

async function main() {
  // 1. Start a run and check it is accepted.
  const started = await call("POST", "/runs", { workflow: WORKFLOW, input: INPUT });
  check("start run returns 202 with a runId", started.status === 202 && started.body.runId, `status ${started.status}`);
  const runId = started.body.runId;

  // 2. Drive the run: approve any gate, acknowledge any customer hook, until it reaches a terminal status.
  const handled = new Set();
  const deadline = Date.now() + TIMEOUT_MS;
  let run;
  for (;;) {
    run = (await call("GET", `/runs/${runId}`)).body;
    if (["completed", "failed", "cancelled"].includes(run.status)) break;
    if (Date.now() > deadline) break;

    const steps = (await call("GET", `/runs/${runId}/steps`)).body.steps ?? [];
    for (const s of steps) {
      if (s.kind !== "hook" || s.status !== "waiting" || handled.has(s.name)) continue;
      handled.add(s.name);
      if (s.detail?.prompt) {
        console.log(`      gate "${s.name}": ${s.detail.prompt}`);
        const r = await call("POST", `/runs/${runId}/approvals/${encodeURIComponent(s.name)}`, {
          approved: true,
          by: "integration-check",
          reason: "automated approval for the integration check",
        });
        check(`approve gate "${s.name}"`, r.status === 202, `status ${r.status}`);
      } else {
        const r = await call("POST", `/runs/${runId}/hooks/${encodeURIComponent(s.name)}`, { ack: true });
        check(`resume hook "${s.name}"`, r.status === 202, `status ${r.status}`);
      }
    }
    await sleep(1500);
  }

  check("run reached a terminal status", ["completed", "failed", "cancelled"].includes(run.status), `status ${run.status}`);
  check("run completed", run.status === "completed", run.error ? `error: ${run.error}` : "");

  // 3. Steps view: every model turn and tool call is listed with a status.
  const steps = (await call("GET", `/runs/${runId}/steps`)).body.steps ?? [];
  check("steps view lists model turns", steps.some((s) => s.kind === "agent-turn"), `${steps.length} entries`);
  check("no step left running or retrying", steps.every((s) => !["running", "retrying"].includes(s.status)));

  // 4. Event stream: ids are increasing and resume with Last-Event-ID.
  const sse = await fetch(`${api}/runs/${runId}/events`, { headers: { authorization: `Bearer ${KEY}` } });
  const body = await sse.text();
  const ids = [...body.matchAll(/^id: (\d+)$/gm)].map((m) => Number(m[1]));
  check("event stream returns ordered ids", ids.length > 0 && ids.every((v, i) => i === 0 || v > ids[i - 1]), `${ids.length} events`);
  check("event stream contains run.completed", /event: run\.completed/.test(body));
  if (ids.length > 2) {
    const resumed = await fetch(`${api}/runs/${runId}/events`, {
      headers: { authorization: `Bearer ${KEY}`, "last-event-id": String(ids[1]) },
    });
    const rids = [...(await resumed.text()).matchAll(/^id: (\d+)$/gm)].map((m) => Number(m[1]));
    check("resume with Last-Event-ID skips earlier events", rids[0] === ids[2]);
  }

  // 5. Auth is enforced on the management API.
  const unauth = await fetch(`${api}/runs/${runId}`);
  check("management API rejects requests without the key", unauth.status === 401);

  // 6. Cancel a fresh run that is waiting on a long sleep-free gate.
  const second = await call("POST", "/runs", { workflow: WORKFLOW, input: { ...INPUT, orderId: "o_cancel" } });
  await sleep(2000);
  const cancel = await call("POST", `/runs/${second.body.runId}/cancel`);
  check("cancel returns ok", cancel.status === 200, `status ${cancel.status}`);
  const after = (await call("GET", `/runs/${second.body.runId}`)).body;
  check("cancelled run reports cancelled", after.status === "cancelled", `status ${after.status}`);

  const passed = results.filter((r) => r.ok).length;
  console.log(`\n${passed}/${results.length} checks passed`);
  process.exit(passed === results.length ? 0 : 1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
