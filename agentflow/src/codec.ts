import { parse, stringify } from "devalue";

/**
 * Full-fidelity serialization for everything that crosses a durable boundary: step results,
 * hook payloads, run input and output, events, and stored records. Handles Date, Map, Set,
 * RegExp, BigInt, URL, typed arrays, and cyclic references. Functions and symbols throw.
 *
 * `undefined` survives the round trip, as it does in JavaScript.
 */
export function encode(value: unknown): string {
  return stringify(value);
}

export function decode<T>(text: string): T {
  return parse(text) as T;
}

/** Stored records get a prefix. That keeps the stored value a plain string even if the Redis client tries JSON. */
const STORED_PREFIX = "df:";

export function encodeStored(value: unknown): string {
  return STORED_PREFIX + encode(value);
}

export function decodeStored<T>(raw: unknown): T {
  if (typeof raw !== "string" || !raw.startsWith(STORED_PREFIX)) {
    throw new Error("agentflow: stored value is not in the expected format");
  }
  return decode<T>(raw.slice(STORED_PREFIX.length));
}
