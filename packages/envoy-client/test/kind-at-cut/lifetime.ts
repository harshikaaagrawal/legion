import type { Subprocess } from "bun";
import { releaseAll, stopProcess } from "../envoy-stack";

class Stopping extends Error {}

/**
 * What one capture or replay owns, and its one stop. Each database, server, reader and directory
 * it makes is made through `acquire` or `hold`, which registers its release with it. Once `stop`
 * has begun, `acquire`, `hold` and `refuseOnceStopping` throw, so nothing more starts. `stop`
 * first waits for each acquisition already under way to settle, with no deadline of its own.
 * Each success has registered its release by then; each failure has finished its own cleanup
 * attempt. Only then does the stop run every registered release, the last registered first.
 * Acquisition and cleanup failures are reported, not treated as a successful stop. The operations
 * keep their own deadlines; the stop can outlast the proof deadline, and the process stays up
 * until every acquisition and cleanup attempt has ended.
 */
export interface Lifetime {
  /** `make`'s value, whose `release` `stop` runs. `make` resolves with what it made, or rejects
   *  after cleaning up any partial acquisition. If that cleanup fails, its error identifies the
   *  owned resource and retains the acquisition failure too. `acquire` refuses once `stop` has
   *  begun, and also when `stop` begins while `make` runs: the value is released and the caller
   *  goes no further. A `make` that awaits before starting a process calls `refuseOnceStopping`
   *  again in the step that starts it. */
  acquire<T>(
    doing: string,
    make: () => Promise<T>,
    release: (value: T) => Promise<void>
  ): Promise<T>;
  /** Registers the `release` of what the caller has just made in the same synchronous step. */
  hold(doing: string, release: () => Promise<void>): void;
  /** Throws once `stop` has begun, so the caller does not go on to `doing`. */
  refuseOnceStopping(doing: string): void;
  /** The one stop, however many callers ask for it. */
  stop(): Promise<void>;
}

export function lifetime(what: string): Lifetime {
  const acquiring = new Set<Promise<unknown>>();
  const releases: (() => Promise<void>)[] = [];
  let stopping: Promise<void> | undefined;
  const refuseOnceStopping = (doing: string): void => {
    if (stopping !== undefined) throw new Stopping(`Not ${doing}: ${what} is stopping`);
  };
  const stopAll = async (): Promise<void> => {
    const outcomes = await Promise.allSettled([...acquiring]);
    const failures: unknown[] = [];
    for (const outcome of outcomes) {
      if (outcome.status === "rejected" && !(outcome.reason instanceof Stopping)) {
        failures.push(outcome.reason);
      }
    }
    try {
      await releaseAll(releases, `the releases of ${what}`);
    } catch (error) {
      failures.push(error);
    }
    if (failures.length === 1) throw failures[0];
    if (failures.length > 1) {
      throw new AggregateError(
        failures,
        `${failures.length} acquisition or cleanup failures in ${what}`
      );
    }
  };
  async function acquire<T>(
    doing: string,
    make: () => Promise<T>,
    release: (value: T) => Promise<void>
  ): Promise<T> {
    refuseOnceStopping(doing);
    const made = make().then((value) => {
      releases.push(() => release(value));
      return value;
    });
    acquiring.add(made);
    try {
      const value = await made;
      refuseOnceStopping(`going on after ${doing}`);
      return value;
    } finally {
      acquiring.delete(made);
    }
  }
  return {
    acquire,
    hold(doing, release) {
      refuseOnceStopping(doing);
      releases.push(release);
    },
    refuseOnceStopping,
    stop() {
      stopping ??= stopAll();
      return stopping;
    },
  };
}

/** Stops `child` with SIGINT, the stop the server and the readers take, unless it has exited. */
export async function stopChild(child: Subprocess): Promise<void> {
  if (child.exitCode === null && child.signalCode === null) await stopProcess(child, "SIGINT");
}
