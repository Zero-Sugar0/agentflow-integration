/**
 * Every provider goes through aiSdkProvider. Pick the model; agentflow does not change.
 * Install only the provider packages you use.
 */
import { aiSdkProvider, fallbackProvider } from "agentflow";
import { openai } from "@ai-sdk/openai";
import { google } from "@ai-sdk/google";
import { anthropic } from "@ai-sdk/anthropic";
import { createOpenAICompatible } from "@ai-sdk/openai-compatible";

// 1. Vercel AI Gateway: a plain "creator/model" string, no provider package needed.
//    Authenticates with AI_GATEWAY_API_KEY, or OIDC when deployed on Vercel.
export const viaGateway = aiSdkProvider({ model: "anthropic/claude-sonnet-5" });

// 2. OpenAI directly.
export const viaOpenAI = aiSdkProvider({ model: openai("gpt-5") });

// 3. Google directly.
export const viaGoogle = aiSdkProvider({ model: google("gemini-3.8-flash") });

// 4. Anthropic directly.
export const viaAnthropic = aiSdkProvider({ model: anthropic("claude-sonnet-5") });

// 5. Any OpenAI-compatible endpoint (Ollama, OpenRouter, Groq, vLLM, your own gateway).
const local = createOpenAICompatible({ name: "ollama", baseURL: "http://localhost:11434/v1" });
export const viaLocal = aiSdkProvider({ model: local("llama3.3") });

// 6. Resilience: try the primary, fall back to a second provider when it errors.
export const resilient = fallbackProvider([viaGateway, viaOpenAI], {
  shouldFallback: (err) => !(err instanceof Error && err.name === "FatalError"),
});

// 7. Bring your own backend: implement LLMProvider with any SDK or raw HTTP.
//    generate(req, { onText }) -> { text, toolCalls, finishReason }
