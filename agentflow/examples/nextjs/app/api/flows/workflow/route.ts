import { serve } from "@upstash/workflow/nextjs";
import { flows } from "@/lib/flows";
import "@/lib/workflows/refund-agent";

// QStash calls this once per step. serve() verifies the QStash signature.
export const { POST } = serve(flows.workflowBody, flows.serveOptions);
export const maxDuration = 300;
