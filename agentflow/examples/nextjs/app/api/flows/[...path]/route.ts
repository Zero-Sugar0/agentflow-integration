import { flows } from "@/lib/flows";
import "@/lib/workflows/refund-agent";

// Management API: start runs, read status and steps, stream events, approve, resume hooks, cancel.
// Also serves the public webhook route at /api/flows/webhooks/:secret.
export const GET = (req: Request) => flows.handle(req);
export const POST = (req: Request) => flows.handle(req);
