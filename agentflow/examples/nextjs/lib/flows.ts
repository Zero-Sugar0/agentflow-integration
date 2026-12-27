import { Redis } from "@upstash/redis";
import { aiSdkProvider, createFlows, UpstashStore } from "agentflow";

export const flows = createFlows({
  store: new UpstashStore(Redis.fromEnv(), { prefix: "agentflow" }),
  appUrl: process.env.APP_URL!,
  llm: aiSdkProvider({ model: process.env.AGENT_MODEL ?? "anthropic/claude-sonnet-5" }),
  apiKey: process.env.AGENTFLOW_API_KEY!,
  retries: 3,
  qstash: { token: process.env.QSTASH_TOKEN! },
});
