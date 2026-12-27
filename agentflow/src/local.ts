import { randomUUID } from "node:crypto";
import { durationToSeconds, errorMessage } from "./errors.js";
import type { DurableContext } from "./durable.js";
import type { Scheduler } from "./scheduler.js";
import type { Duration, FlowPayload } from "./types.js";

/** Ends an invocation, the way QStash ends one after a step completes. */
class Yield extends Error {
  constructor() {
    super("agentflow:yield");
    this.name = "Yield";
  }
}

interface Waiter {
  stepId: string;
  timer: ReturnType<typeof setTimeout>;
}

interface LocalRun {
  id: string;
  payload: FlowPayload;
  /** Completed step results. Replays read from here, as QStash does. */
  cache: Map<string, unknown>;
  /** Steps started in the current invocation. Cleared at the start of each invocation. */
  startedNow: Map<string, Promise<void>>;
  /** Bookkeeping for steps still running, settled before an invocation ends. */
  pending: Set<Promise<void>>;
  /** Events delivered before anyone waited for them (lookback). */
  delivered: Map<string, unknown>;
  waiters: Map<string, Waiter>;
  timers: Set<ReturnType<typeof setTimeout>>;
  parked: boolean;
  running: boolean;
  done: boolean;
  cancelled: boolean;
  invocationFailures: number;
}

export interface LocalSchedulerOptions {
  /** Multiplies every sleep and timeout. Tests use small values. Default: 1 (real time). */
  timeScale?: number;
  /** Failed invocations before the run is marked failed. Mirrors QStash invocation retries. Default: 3. */
  maxInvocationAttempts?: number;
  invoke: (ctx: DurableContext) => Promise<void>;
  onFailure: (payload: FlowPayload, message: string) => Promise<void>;
}

/**
 * An in-process durable runner with QStash's replay semantics:
 *  - a completed step ends the invocation, and the next invocation replays from the top
 *  - completed steps return their cached result and never run again
 *  - steps started together (Promise.all) all run in the same invocation, and the
 *    invocation ends only after every one of them has finished
 *  - sleeps and event waits park the run until a timer or notify wakes it
 *  - an event sent before its wait is kept (lookback) and delivered at the wait
 *
 * Because it enforces replay, code that depends on non-determinism fails here, in tests.
 */
export function localScheduler(opts: LocalSchedulerOptions): Scheduler {
  const runs = new Map<string, LocalRun>();
  const timeScale = opts.timeScale ?? 1;
  const maxInvocationAttempts = opts.maxInvocationAttempts ?? 3;

  const later = (run: LocalRun, ms: number, fn: () => void): void => {
    const t = setTimeout(() => {
      run.timers.delete(t);
      fn();
    }, ms);
    run.timers.add(t);
  };

  const wake = (run: LocalRun): void => {
    run.parked = false;
    if (!run.running && !run.done) setImmediate(() => void drive(run));
  };

  const makeContext = (run: LocalRun): DurableContext => ({
    requestPayload: run.payload,

    async run<T>(stepName: string, fn: () => Promise<T>): Promise<T> {
      // Completed in an earlier invocation: return the cached result and keep going.
      if (run.cache.has(stepName) && !run.startedNow.has(stepName)) {
        return run.cache.get(stepName) as T;
      }
      let started = run.startedNow.get(stepName);
      if (!started) {
        started = Promise.resolve().then(fn).then((v) => {
          run.cache.set(stepName, v === undefined ? null : v);
        });
        run.startedNow.set(stepName, started);
        // Bookkeeping that never rejects, so the invocation can settle every step it started.
        const settled: Promise<void> = started
          .then(
            () => undefined,
            () => undefined,
          )
          .then(() => {
            run.pending.delete(settled);
          });
        run.pending.add(settled);
      }
      await started; // a failure in fn propagates to the workflow
      throw new Yield(); // the step finished in this invocation: end it, the next one replays
    },

    async sleep(stepName: string, duration: Duration): Promise<unknown> {
      if (run.cache.has(stepName)) return undefined;
      const ms = durationToSeconds(duration) * 1000 * timeScale;
      run.parked = true;
      later(run, ms, () => {
        run.cache.set(stepName, true);
        wake(run);
      });
      throw new Yield();
    },

    async waitForEvent<T>(stepId: string, eventId: string, options?: { timeout?: Duration }) {
      if (run.cache.has(stepId)) {
        return run.cache.get(stepId) as { eventData: T; timeout: boolean };
      }
      if (run.delivered.has(eventId)) {
        const result = { eventData: run.delivered.get(eventId) as T, timeout: false };
        run.delivered.delete(eventId);
        run.cache.set(stepId, result);
        return result;
      }
      const seconds = durationToSeconds(options?.timeout ?? "7d");
      run.parked = true;
      const timer = setTimeout(() => {
        run.timers.delete(timer);
        run.waiters.delete(eventId);
        run.cache.set(stepId, { eventData: null, timeout: true });
        wake(run);
      }, seconds * 1000 * timeScale);
      run.timers.add(timer);
      run.waiters.set(eventId, { stepId, timer });
      throw new Yield();
    },
  });

  const settleStarted = async (run: LocalRun): Promise<void> => {
    while (run.pending.size > 0) await Promise.all([...run.pending]);
  };

  async function drive(run: LocalRun): Promise<void> {
    if (run.running || run.done) return;
    run.running = true;
    try {
      while (!run.cancelled) {
        run.parked = false;
        run.startedNow.clear();
        let completed = false;
        let thrown: unknown;
        try {
          await opts.invoke(makeContext(run));
          completed = true;
        } catch (err) {
          thrown = err;
        }
        await settleStarted(run);

        if (completed) {
          run.done = true;
          return;
        }
        if (thrown instanceof Yield) {
          if (run.parked) return; // waiting on a timer or an event
          continue; // a step finished: replay now
        }
        run.invocationFailures++;
        if (run.invocationFailures >= maxInvocationAttempts) {
          run.done = true;
          await opts.onFailure(run.payload, errorMessage(thrown));
          return;
        }
        // Retry the invocation. Completed steps are not re-run.
      }
    } finally {
      run.running = false;
    }
  }

  return {
    async trigger(payload) {
      const id = randomUUID();
      const run: LocalRun = {
        id,
        payload,
        cache: new Map(),
        startedNow: new Map(),
        pending: new Set(),
        delivered: new Map(),
        waiters: new Map(),
        timers: new Set(),
        parked: false,
        running: false,
        done: false,
        cancelled: false,
        invocationFailures: 0,
      };
      runs.set(id, run);
      setImmediate(() => void drive(run));
      return id;
    },

    async notify(eventId, eventData, schedulerRunId) {
      const candidates = schedulerRunId ? [runs.get(schedulerRunId)] : [...runs.values()];
      for (const run of candidates) {
        if (!run) continue;
        const waiter = run.waiters.get(eventId);
        if (waiter) {
          clearTimeout(waiter.timer);
          run.timers.delete(waiter.timer);
          run.waiters.delete(eventId);
          run.cache.set(waiter.stepId, { eventData, timeout: false });
          wake(run);
          return;
        }
      }
      // No one is waiting yet. Keep the event for the named run (lookback).
      const target = schedulerRunId ? runs.get(schedulerRunId) : undefined;
      if (target) target.delivered.set(eventId, eventData);
    },

    async cancel(schedulerRunId) {
      const run = runs.get(schedulerRunId);
      if (!run) return;
      run.cancelled = true;
      for (const t of run.timers) clearTimeout(t);
      run.timers.clear();
      run.waiters.clear();
    },
  };
}
