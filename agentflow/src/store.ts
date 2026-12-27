import type { Redis } from "@upstash/redis";
import { decodeStored, encodeStored } from "./codec.js";
import type { RunEvent, RunMeta } from "./types.js";

/** Persistence for run metadata, the ordered event log, and small key-value records. Values round-trip with full fidelity. */
export interface StateStore {
  saveRun(run: RunMeta): Promise<void>;
  getRun(id: string): Promise<RunMeta | null>;
  /** Appends an event. Sequence numbers are 1-based and monotonic per run. */
  appendEvent(runId: string, type: string, data?: unknown): Promise<RunEvent>;
  /** Events with seq > afterSeq, in order. */
  readEvents(runId: string, afterSeq: number, limit: number): Promise<RunEvent[]>;
  kvSet(key: string, value: unknown): Promise<void>;
  /** Writes only if the key is absent. Returns false if it already existed. */
  kvSetIfAbsent(key: string, value: unknown): Promise<boolean>;
  kvGet<T>(key: string): Promise<T | null>;
}

export const runKey = (runId: string): string => `af:run:${runId}`;
export const schedulerKey = (runId: string): string => `af:run:${runId}:scheduler`;
export const hookPayloadKey = (token: string): string => `af:hook:${token}:payload`;
export const webhookKey = (secret: string): string => `af:webhook:${secret}`;

/** Read-modify-write. Last write wins, which is right for run status. */
export async function updateRun(store: StateStore, id: string, patch: Partial<RunMeta>): Promise<void> {
  const current = await store.getRun(id);
  if (!current) throw new Error(`agentflow: run not found: ${id}`);
  await store.saveRun({ ...current, ...patch, updatedAt: Date.now() });
}

/**
 * In-process store for tests and local development. Every record is encoded on write and
 * decoded on read, so it behaves like the production store.
 */
export class MemoryStore implements StateStore {
  private runs = new Map<string, string>();
  private events = new Map<string, string[]>();
  private kv = new Map<string, string>();

  async saveRun(run: RunMeta): Promise<void> {
    this.runs.set(run.id, encodeStored(run));
  }

  async getRun(id: string): Promise<RunMeta | null> {
    const raw = this.runs.get(id);
    return raw === undefined ? null : decodeStored<RunMeta>(raw);
  }

  async appendEvent(runId: string, type: string, data?: unknown): Promise<RunEvent> {
    const list = this.events.get(runId) ?? [];
    const ev = { type, data: data === undefined ? null : data, ts: Date.now() };
    list.push(encodeStored(ev));
    this.events.set(runId, list);
    return { seq: list.length, ...ev };
  }

  async readEvents(runId: string, afterSeq: number, limit: number): Promise<RunEvent[]> {
    const list = this.events.get(runId) ?? [];
    return list
      .slice(afterSeq, afterSeq + limit)
      .map((raw, i) => ({ seq: afterSeq + i + 1, ...decodeStored<Omit<RunEvent, "seq">>(raw) }));
  }

  async kvSet(key: string, value: unknown): Promise<void> {
    this.kv.set(key, encodeStored(value));
  }

  async kvSetIfAbsent(key: string, value: unknown): Promise<boolean> {
    if (this.kv.has(key)) return false;
    this.kv.set(key, encodeStored(value));
    return true;
  }

  async kvGet<T>(key: string): Promise<T | null> {
    const raw = this.kv.get(key);
    return raw === undefined ? null : decodeStored<T>(raw);
  }
}

export interface UpstashStoreOptions {
  /** Key prefix, to share a Redis database with other apps. */
  prefix?: string;
  /** Expiry for run data in seconds. Default: 30 days. */
  ttlSeconds?: number;
}

/**
 * Upstash Redis store. Records are stored as encoded strings. Events live in a list, and
 * RPUSH returns the new length, which is the event's sequence number.
 */
export class UpstashStore implements StateStore {
  private readonly ttl: number;
  private readonly prefix: string;

  constructor(
    private readonly redis: Redis,
    opts: UpstashStoreOptions = {},
  ) {
    this.ttl = opts.ttlSeconds ?? 60 * 60 * 24 * 30;
    this.prefix = opts.prefix ?? "";
  }

  private k(key: string): string {
    return this.prefix ? `${this.prefix}:${key}` : key;
  }

  private eventsKey(runId: string): string {
    return this.k(`af:events:${runId}`);
  }

  async saveRun(run: RunMeta): Promise<void> {
    await this.redis.set(this.k(runKey(run.id)), encodeStored(run), { ex: this.ttl });
  }

  async getRun(id: string): Promise<RunMeta | null> {
    const raw = await this.redis.get<string>(this.k(runKey(id)));
    return raw === null ? null : decodeStored<RunMeta>(raw);
  }

  async appendEvent(runId: string, type: string, data?: unknown): Promise<RunEvent> {
    const ev = { type, data: data === undefined ? null : data, ts: Date.now() };
    const key = this.eventsKey(runId);
    const seq = await this.redis.rpush(key, encodeStored(ev));
    await this.redis.expire(key, this.ttl);
    return { seq, ...ev };
  }

  async readEvents(runId: string, afterSeq: number, limit: number): Promise<RunEvent[]> {
    const items = await this.redis.lrange<string>(this.eventsKey(runId), afterSeq, afterSeq + limit - 1);
    return items.map((raw, i) => ({ seq: afterSeq + i + 1, ...decodeStored<Omit<RunEvent, "seq">>(raw) }));
  }

  async kvSet(key: string, value: unknown): Promise<void> {
    await this.redis.set(this.k(key), encodeStored(value), { ex: this.ttl });
  }

  async kvSetIfAbsent(key: string, value: unknown): Promise<boolean> {
    const res = await this.redis.set(this.k(key), encodeStored(value), { nx: true, ex: this.ttl });
    return res !== null;
  }

  async kvGet<T>(key: string): Promise<T | null> {
    const raw = await this.redis.get<string>(this.k(key));
    return raw === null ? null : decodeStored<T>(raw);
  }
}
