import type { ModelMessage } from "ai";

export interface ToolDefinition {
  description: string;
  /** JSON Schema describing the tool input. */
  inputSchema: Record<string, unknown>;
}

export interface ToolCall {
  id: string;
  name: string;
  input: unknown;
}

export interface GenerateOptions {
  maxOutputTokens?: number;
  temperature?: number;
  /** Provider-specific options, keyed by provider name (as the AI SDK expects). */
  providerOptions?: Record<string, Record<string, unknown>>;
}

export interface GenerateRequest {
  system?: string;
  messages: ModelMessage[];
  tools: Record<string, ToolDefinition>;
  options?: GenerateOptions;
  abortSignal?: AbortSignal;
}

export interface TurnEvents {
  /** Called for each text delta as it arrives. */
  onText(delta: string): void;
}

export interface TurnResult {
  text: string;
  toolCalls: ToolCall[];
  finishReason: string;
  usage?: { inputTokens?: number; outputTokens?: number };
}

/**
 * Anything that can run one model turn. Implement this to plug in a backend the
 * AI SDK does not cover. Every provider built into agentflow goes through the AI SDK.
 */
export interface LLMProvider {
  readonly name: string;
  generate(req: GenerateRequest, events: TurnEvents): Promise<TurnResult>;
}

export interface FallbackOptions {
  name?: string;
  /** Decide whether an error should move on to the next provider. Default: every error. */
  shouldFallback?: (error: unknown) => boolean;
}

/**
 * Tries providers in order. Moves on when a provider throws. Text already streamed
 * by a failed provider is not retracted, so clients may see partial output before a fallback.
 */
export function fallbackProvider(providers: LLMProvider[], opts: FallbackOptions = {}): LLMProvider {
  if (providers.length === 0) throw new Error("agentflow: fallbackProvider needs at least one provider");
  const shouldFallback = opts.shouldFallback ?? (() => true);
  return {
    name: opts.name ?? `fallback(${providers.map((p) => p.name).join(" > ")})`,
    async generate(req, events) {
      let lastError: unknown;
      for (const provider of providers) {
        try {
          return await provider.generate(req, events);
        } catch (err) {
          lastError = err;
          if (!shouldFallback(err)) throw err;
        }
      }
      throw lastError;
    },
  };
}
