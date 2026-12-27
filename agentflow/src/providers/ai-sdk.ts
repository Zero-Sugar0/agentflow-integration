import { jsonSchema, stepCountIs, streamText, tool, type LanguageModel, type ToolSet } from "ai";
import type { GenerateRequest, LLMProvider, ToolCall, TurnEvents, TurnResult } from "../provider.js";

export interface AiSdkProviderOptions {
  /**
   * Any AI SDK model:
   *  - a model string routed through Vercel AI Gateway, e.g. "anthropic/claude-sonnet-5" or "openai/gpt-5.6-sol"
   *  - a provider model, e.g. openai("gpt-5"), google("gemini-3.8-flash"), anthropic("claude-sonnet-5"),
   *    or any OpenAI-compatible endpoint built with @ai-sdk/openai-compatible
   */
  model: LanguageModel;
  name?: string;
  /** Retries inside one model call. Durable retries across turns happen in the workflow. Default: 0. */
  maxRetries?: number;
}

/**
 * The single built-in adapter. Because it wraps the AI SDK, it runs on every provider the
 * AI SDK supports, including AI Gateway, OpenAI, Google, Anthropic, Mistral, Bedrock, and others.
 *
 * Tools are declared without `execute`, so the model only proposes calls. agentflow runs
 * them as durable steps, which is what makes approvals and retries possible.
 */
export function aiSdkProvider(opts: AiSdkProviderOptions): LLMProvider {
  const name =
    opts.name ?? (typeof opts.model === "string" ? opts.model : (opts.model as { modelId: string }).modelId);

  return {
    name,
    async generate(req: GenerateRequest, events: TurnEvents): Promise<TurnResult> {
      const tools: ToolSet = {};
      for (const [toolName, def] of Object.entries(req.tools)) {
        tools[toolName] = tool({
          description: def.description,
          inputSchema: jsonSchema(def.inputSchema as Parameters<typeof jsonSchema>[0]),
        });
      }

      const result = streamText({
        model: opts.model,
        system: req.system,
        messages: req.messages,
        tools: Object.keys(tools).length > 0 ? tools : undefined,
        stopWhen: stepCountIs(1),
        abortSignal: req.abortSignal,
        maxOutputTokens: req.options?.maxOutputTokens,
        temperature: req.options?.temperature,
        providerOptions: req.options?.providerOptions as Parameters<typeof streamText>[0]["providerOptions"],
        maxRetries: opts.maxRetries ?? 0,
      });

      let text = "";
      const toolCalls: ToolCall[] = [];
      for await (const part of result.fullStream) {
        switch (part.type) {
          case "text-delta":
            text += part.text;
            events.onText(part.text);
            break;
          case "tool-call":
            toolCalls.push({ id: part.toolCallId, name: part.toolName, input: part.input });
            break;
          case "error":
            throw part.error instanceof Error ? part.error : new Error(String(part.error));
          default:
            break;
        }
      }

      const usage = await result.usage;
      return {
        text,
        toolCalls,
        finishReason: await result.finishReason,
        usage: { inputTokens: usage.inputTokens, outputTokens: usage.outputTokens },
      };
    },
  };
}
