import { mkdirSync } from "node:fs";
import * as path from "node:path";
import { fixtureSecret } from "@legion/test-fixtures/fixture-secret";
import { ownDatabase } from "@legion/test-fixtures/postgres";
import { temporaryDirectory } from "@legion/test-fixtures/temporary-directories";
import type { Subprocess } from "bun";
import { dispatchServerEnvironment } from "./dispatch-child-environment";
import {
  awaitReady,
  buildGoBinaries,
  ENVOY_MODULE,
  type PortChosen,
  type ReadyBudget,
  startOnHeldPort,
  stopProcess,
} from "./envoy-stack";

const {
  LEGION_E2E_DISPATCH_STACK,
  DISPATCH_TEST_DATABASE_URL,
  PATH: SHELL_PATH = "",
} = process.env;

/**
 * Whether the tests that run a real Dispatch server run: they build `./cmd/dispatch` with Go and
 * write to the Postgres `DISPATCH_TEST_DATABASE_URL` names, neither of which a Bun-only job has,
 * so they run only where `LEGION_E2E_DISPATCH_STACK=1` says both are there. With it set, a
 * missing `go`, a missing DSN, a failed build and a server that never answers each fail the test
 * instead of skipping it.
 */
export const dispatchStackEnabled = LEGION_E2E_DISPATCH_STACK === "1";

/** A real Dispatch server, built from this checkout, on a database of its own. */
export interface DispatchStack {
  /** The server's base URL, `http://127.0.0.1:<port>`, as `DISPATCH_URL` takes it. */
  readonly url: string;
  /** The bearer token the server accepts for an agent, as `DISPATCH_TOKEN` takes it. */
  readonly token: string;
  /** Stops the server and drops its database. Its scratch directory is the caller's, and goes
   *  with it. */
  stop(): Promise<void>;
}

/**
 * Reserves the directory one stack works in — its Go binary, the server's home and its log — and
 * returns its path.
 *
 * Every test file that starts a stack calls this once per stack, at its own module scope, as
 * `const stackDirectory = useDispatchStackDirectory()`, and hands the path to `startDispatchStack`.
 * The call cannot live in this module's body, and the `afterAll` hands the directory to a removal
 * it does not wait for, both for the reasons `useEnvoyStackDirectory` states.
 */
export function useDispatchStackDirectory(): string {
  return temporaryDirectory("dispatch-stack", { removeInBackground: true });
}

/** What a caller may change about the stack it starts. */
export interface DispatchStackOptions {
  /**
   * The directory the stack works in, which the caller reserved with
   * {@link useDispatchStackDirectory}, whose `afterAll` hands it to a removal of its own. It exists
   * and is empty when `startDispatchStack` is called, and one stack has it to itself.
   */
  readonly work: string;
  /**
   * Settings the server is given beside the stack's own, for a row that needs a deployment the
   * default stack is not: `DISPATCH_OIDC_ISSUER` and `DISPATCH_OIDC_AUDIENCE` make a server that
   * verifies projected service-account tokens, and an issuer nothing serves makes every such
   * verification answer `503 OIDC_ISSUER_UNAVAILABLE`
   * (`src/__tests__/dispatch-keyed-resend-live.test.ts`); the CI results stack names its secrets
   * broker and its stand-in of GitHub here. A name the stack sets itself is refused, so a row
   * cannot quietly take the server's database, port or token away from it, but for
   * `DISPATCH_SERVER_URL`: a stack whose callers reach the server by another name (the CI results
   * stack's public URL, which only the airlock's proxy reaches) names the URL they reach it at.
   */
  readonly env?: Readonly<Record<string, string>> | undefined;
  /** Called with the port the stack chooses for the server, before the server starts. */
  readonly portChosen?: PortChosen;
}

const WEB_DIST = path.resolve(import.meta.dir, "../../dispatch/web/dist");
// The server migrates a database of its own as it boots, and a cold `go build` of ./cmd/dispatch
// comes first, so it is given twice the Envoy stack's budget; 20 lines of its log say why a boot
// that never answered stopped.
const DISPATCH_READY: ReadyBudget = { timeoutMs: 120_000, tailLines: 20 };

/** The test server's DSN, or the error that says the run has none: the CI results stack makes its
 *  secrets broker's database on the server the Dispatch stack makes its own on. */
export function testDatabaseServer(): string {
  if (DISPATCH_TEST_DATABASE_URL === undefined || DISPATCH_TEST_DATABASE_URL === "") {
    throw new Error(
      "the Dispatch stack needs DISPATCH_TEST_DATABASE_URL, the Postgres it makes its own database on"
    );
  }
  return DISPATCH_TEST_DATABASE_URL;
}

/**
 * Starts a real Dispatch server, built from this checkout, on a loopback port and a database of
 * its own: a copy of template1 that `@legion/test-fixtures/postgres` makes on the server
 * `DISPATCH_TEST_DATABASE_URL` names, which the server migrates itself as it boots. It resolves
 * once `GET /api/v1` answers 200, and throws, naming why, when `go` or the DSN is missing, the
 * build fails, or the server does not come up.
 *
 * The server runs with NATS off and with header identity on (`X-Dispatch-User`), as
 * `startScratchDispatchOn` runs it for the daemon's own tests: no event leaves the process, and a
 * person's write is the header alone. Nothing of the caller's Dispatch, Envoy or NATS environment
 * reaches it, since the child is given `dispatchServerEnvironment`, with `options.env` over it, and
 * nothing else. It serves on a
 * socket the stack holds from the choice of its port (`DISPATCH_LISTEN_FD`, {@link startOnHeldPort}),
 * so no other program can take the port before it serves.
 *
 * The stack works in `options.work`, which the caller reserved with
 * {@link useDispatchStackDirectory}: `stop` leaves it, and the fixture removes it once the file
 * that reserved it is done, whether or not the stack ever reached `stop`.
 */
export async function startDispatchStack(options: DispatchStackOptions): Promise<DispatchStack> {
  const work = options.work;
  // The server applies its migrations into this database at boot.
  const database = await ownDatabase("dispatch_stack", "DISPATCH_TEST_DATABASE_URL");
  let child: Subprocess | undefined;
  const stop = async (): Promise<void> => {
    if (child !== undefined) {
      const stopping = child;
      child = undefined;
      // SIGINT is the stop the server takes: it closes its listener and its pool on it.
      await stopProcess(stopping, "SIGINT");
    }
    // Dropped with force: the server's pool is gone with the process above, and a connection the
    // run left behind must not keep the database on the shared test server.
    await database.drop();
  };
  try {
    const bin = path.join(work, "bin");
    await buildGoBinaries({
      bin,
      packages: ["./cmd/dispatch"],
      stack: "Dispatch",
      binaries: "./cmd/dispatch",
    });
    const token = fixtureSecret("dsp");
    const home = path.join(work, "home");
    mkdirSync(home);
    const log = path.join(work, "dispatch.log");
    const started = await startOnHeldPort(
      "dispatch",
      "DISPATCH_LISTEN_FD",
      options.portChosen,
      (port) => {
        const settings = dispatchServerEnvironment({
          path: SHELL_PATH,
          home,
          databaseUrl: database.url,
          token,
          port,
          webDist: WEB_DIST,
        });
        for (const [name, value] of Object.entries(options.env ?? {})) {
          if (name in settings && name !== "DISPATCH_SERVER_URL") {
            throw new Error(
              `the Dispatch stack sets ${name} itself; a caller's env may not replace it`
            );
          }
          settings[name] = value;
        }
        return {
          command: [path.join(bin, "dispatch")],
          cwd: ENVOY_MODULE,
          env: settings,
          log,
        };
      }
    );
    child = started.child;
    const url = `http://127.0.0.1:${started.port}`;
    await awaitReady("Dispatch", started.child, log, DISPATCH_READY, async () => {
      const response = await fetch(`${url}/api/v1`, { signal: AbortSignal.timeout(2_000) });
      return response.ok;
    });
    return { url, token, stop };
  } catch (error) {
    await stop();
    throw error;
  }
}
