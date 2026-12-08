import { bunCacheOff } from "@legion/test-fixtures/bun-child-environment";

// The whole environments of the two Dispatch children a fixture starts: a Dispatch server of its
// own, and the `dispatch` CLI that reaches it. A child gets one of these and nothing of the
// caller's Dispatch, Envoy or NATS environment. This module imports no test hook, so the scripts
// that run outside `bun test`, kind-at-cut/capture.ts and kind-at-cut/replay.ts, give their
// children the same environments as dispatch-stack.ts and dispatch-cli-live.ts.

/** What a fixture's Dispatch server takes from its caller. */
interface DispatchServerSettings {
  /** The server's `PATH`, which the caller reads from its own environment. */
  readonly path: string;
  /** The server's `HOME`, a directory of the caller's. */
  readonly home: string;
  /** The DSN of the database the server has to itself. */
  readonly databaseUrl: string;
  /** The bearer token the server accepts for an agent. */
  readonly token: string;
  /** The port of the loopback socket the caller holds for the server (`DISPATCH_LISTEN_FD`). */
  readonly port: number;
  /** The directory of the web build the server serves. */
  readonly webDist: string;
}

/**
 * The whole environment of a fixture's Dispatch server: NATS off, header identity on
 * (`X-Dispatch-User`), and the caller's agent token. Each call returns a new object, so a caller
 * may add its own settings to it.
 */
export function dispatchServerEnvironment(
  settings: DispatchServerSettings
): Record<string, string> {
  return {
    ...bunCacheOff,
    PATH: settings.path,
    HOME: settings.home,
    DATABASE_URL: settings.databaseUrl,
    DISPATCH_AGENT_TOKEN: settings.token,
    DISPATCH_IDENTITY: "header:X-Dispatch-User",
    DISPATCH_IDENTITY_HEADER_TRUSTED: "1",
    DISPATCH_NATS_DISABLED: "1",
    // With DISPATCH_LISTEN_FD these name the held socket's address, which the server checks.
    DISPATCH_LISTEN_HOST: "127.0.0.1",
    DISPATCH_PORT: String(settings.port),
    DISPATCH_SERVER_URL: `http://127.0.0.1:${settings.port}`,
    DISPATCH_WEB_DIST: settings.webDist,
  };
}

/** What one run of the `dispatch` CLI takes from its caller. */
interface DispatchCliSettings {
  /** The CLI's `PATH`, which the caller reads from its own environment and passes on unchanged,
   *  `undefined` included. */
  readonly path: string | undefined;
  /** The CLI's `HOME` and its state directory (`DISPATCH_STATE_DIR`). */
  readonly state: string;
  /** The session the CLI acts as (`DISPATCH_SESSION_ID`). */
  readonly session: string;
  /** The Dispatch the CLI reaches (`DISPATCH_URL`). */
  readonly url: string;
  /** The bearer token the CLI sends (`DISPATCH_TOKEN`). */
  readonly token: string;
}

/** The whole environment of one run of the `dispatch` CLI, as an Oh My Pi session runs it. */
export function dispatchCliEnvironment(
  settings: DispatchCliSettings
): Record<string, string | undefined> {
  return {
    ...bunCacheOff,
    PATH: settings.path,
    HOME: settings.state,
    DISPATCH_STATE_DIR: settings.state,
    DISPATCH_HOST: "omp",
    DISPATCH_SESSION_ID: settings.session,
    DISPATCH_URL: settings.url,
    DISPATCH_TOKEN: settings.token,
  };
}
