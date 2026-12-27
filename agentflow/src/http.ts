import type { Flows } from "./flows.js";
import { TERMINAL_STATUSES, type ApprovalDecision } from "./types.js";

const STREAM_MAX_MS = 4 * 60 * 1000; // serverless functions have time limits; clients reconnect
const STREAM_POLL_MS = 500;
const STREAM_BATCH = 200;

const json = (body: unknown, status = 200): Response =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

const delay = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

async function readJson(req: Request): Promise<unknown> {
  const text = await req.text();
  return text.length === 0 ? null : JSON.parse(text);
}

/**
 * Routes (under apiBasePath):
 *   POST   /runs                          start a run              { workflow, input }
 *   GET    /runs/:id                      run status and output
 *   GET    /runs/:id/steps                step-by-step view of the run
 *   GET    /runs/:id/events               SSE stream, resumable with Last-Event-ID or ?after=
 *   POST   /runs/:id/hooks/:name          resume a hook            <any JSON payload>
 *   POST   /runs/:id/approvals/:name      approve or reject         { approved, reason?, by? }
 *   POST   /runs/:id/cancel               cancel a run
 *   POST   /webhooks/:secret              public webhook (no API key; the secret is the credential)
 */
export async function handleRequest(flows: Flows, req: Request): Promise<Response> {
  const url = new URL(req.url);
  if (!url.pathname.startsWith(flows.apiBasePath)) return json({ error: "not found" }, 404);

  let segments: string[];
  try {
    segments = url.pathname
      .slice(flows.apiBasePath.length)
      .split("/")
      .filter(Boolean)
      .map((s) => decodeURIComponent(s));
  } catch {
    return json({ error: "malformed path" }, 400);
  }

  // Public webhook: authenticated by its unguessable secret, not by the API key.
  if (segments[0] === "webhooks" && segments.length === 2 && req.method === "POST") {
    return webhook(flows, segments[1], req);
  }

  if (!(await flows.authorize(req))) return json({ error: "unauthorized" }, 401);

  const [resource, runId, action, name] = segments;
  if (resource !== "runs") return json({ error: "not found" }, 404);

  try {
    if (req.method === "POST" && !runId) {
      const body = (await readJson(req)) as { workflow?: unknown; input?: unknown } | null;
      if (!body || typeof body.workflow !== "string") return json({ error: "workflow is required" }, 400);
      if (!flows.hasWorkflow(body.workflow)) return json({ error: `unknown workflow "${body.workflow}"` }, 404);
      return json(await flows.start(body.workflow, body.input ?? null), 202);
    }
    if (!runId) return json({ error: "not found" }, 404);

    if (req.method === "GET" && !action) {
      const run = await flows.getRun(runId);
      return run ? json(run) : json({ error: "run not found" }, 404);
    }
    if (req.method === "GET" && action === "steps") {
      if (!(await flows.getRun(runId))) return json({ error: "run not found" }, 404);
      return json({ runId, steps: await flows.getSteps(runId) });
    }
    if (req.method === "GET" && action === "events") {
      if (!(await flows.getRun(runId))) return json({ error: "run not found" }, 404);
      return streamEvents(flows, runId, req);
    }
    if (req.method === "POST" && action === "hooks" && name) {
      const payload = await readJson(req);
      return hookResponse(await flows.resumeHook(`hook:${runId}:${name}`, payload));
    }
    if (req.method === "POST" && action === "approvals" && name) {
      const body = (await readJson(req)) as Partial<ApprovalDecision> | null;
      if (!body || typeof body.approved !== "boolean") return json({ error: "approved (boolean) is required" }, 400);
      const decision: ApprovalDecision = { approved: body.approved, reason: body.reason, by: body.by };
      return hookResponse(await flows.resumeHook(`hook:${runId}:${name}`, decision));
    }
    if (req.method === "POST" && action === "cancel") {
      if (!(await flows.getRun(runId))) return json({ error: "run not found" }, 404);
      await flows.cancel(runId);
      return json({ ok: true });
    }
    return json({ error: "not found" }, 404);
  } catch (err) {
    return json({ error: err instanceof Error ? err.message : "internal error" }, 500);
  }
}

function hookResponse(res: { accepted: boolean; reason?: string }): Response {
  if (res.accepted) return json({ accepted: true }, 202);
  if (res.reason === "run-not-found") return json({ error: "run not found" }, 404);
  return json({ accepted: false, reason: res.reason }, 409);
}

async function webhook(flows: Flows, secret: string, req: Request): Promise<Response> {
  let payload: unknown;
  const text = await req.text();
  try {
    payload = text.length === 0 ? null : JSON.parse(text);
  } catch {
    payload = text;
  }
  const res = await flows.resumeWebhook(secret, payload);
  if (res.reason === "unknown-secret") return json({ error: "not found" }, 404);
  return hookResponse(res);
}

function streamEvents(flows: Flows, runId: string, req: Request): Response {
  const encoder = new TextEncoder();
  const url = new URL(req.url);
  const start = req.headers.get("last-event-id") ?? url.searchParams.get("after") ?? "0";
  let cursor = Number(start) || 0;

  const body = new ReadableStream<Uint8Array>({
    async start(controller) {
      const write = (chunk: string) => controller.enqueue(encoder.encode(chunk));
      const deadline = Date.now() + STREAM_MAX_MS;
      let drainedAfterTerminal = false;
      try {
        write(": connected\n\n");
        while (!req.signal.aborted && Date.now() < deadline) {
          const events = await flows.events(runId, cursor, STREAM_BATCH);
          for (const ev of events) {
            write(`id: ${ev.seq}\nevent: ${ev.type}\ndata: ${JSON.stringify(ev)}\n\n`);
            cursor = ev.seq;
          }
          if (events.length > 0) continue;

          const run = await flows.getRun(runId);
          if (!run) {
            write(`event: error\ndata: ${JSON.stringify({ error: "run not found" })}\n\n`);
            break;
          }
          if (TERMINAL_STATUSES.includes(run.status)) {
            // Events are written before the status changes, so one more read catches the last ones.
            if (drainedAfterTerminal) break;
            drainedAfterTerminal = true;
            continue;
          }
          write(": ping\n\n");
          await delay(STREAM_POLL_MS);
        }
      } catch {
        // Client disconnected or store error. The client reconnects with Last-Event-ID.
      } finally {
        try {
          controller.close();
        } catch {
          // already closed
        }
      }
    },
  });

  return new Response(body, {
    headers: {
      "content-type": "text/event-stream",
      "cache-control": "no-cache, no-transform",
      "x-accel-buffering": "no",
    },
  });
}
