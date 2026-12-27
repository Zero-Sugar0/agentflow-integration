/** Deterministic hook token for a named hook inside a run. */
export const hookToken = (runId: string, name: string): string => `hook:${runId}:${name}`;

/** Inverse of hookToken. Run IDs are UUIDs, so the first two colons delimit them safely. */
export function parseHookToken(token: string): { runId: string; name: string } {
  const first = token.indexOf(":");
  const second = first < 0 ? -1 : token.indexOf(":", first + 1);
  if (first < 0 || second < 0 || token.slice(0, first) !== "hook") {
    throw new Error(`agentflow: malformed hook token "${token}"`);
  }
  return { runId: token.slice(first + 1, second), name: token.slice(second + 1) };
}
