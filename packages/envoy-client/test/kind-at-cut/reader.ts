import { createHash } from "node:crypto";
import { mkdirSync, readFileSync } from "node:fs";
import { createServer, type IncomingHttpHeaders } from "node:http";
import { join } from "node:path";
import { loopbackHost } from "@legion/test-fixtures/loopback-host";
import { settled } from "@legion/test-fixtures/wait";
import { dispatchCliEnvironment } from "../dispatch-child-environment";
import { type Lifetime, stopChild } from "./lifetime";
import { bytesOf, type Exchange, pictureLines, type ReaderRun } from "./recordings";

export function fileHash(path: string): string {
  return createHash("sha256").update(readFileSync(path)).digest("hex");
}

/** The environment `dispatchCliEnvironment` gives the CLI, as dispatch-cli-live.ts runs it, in
 *  session ses-kind-at-cut. No caller endpoint or credential is inherited. */
export function readerEnvironment(
  home: string,
  url: string,
  token: string
): Record<string, string | undefined> {
  const { PATH = "" } = process.env;
  return dispatchCliEnvironment({
    path: PATH,
    state: home,
    session: "ses-kind-at-cut",
    url,
    token,
  });
}

type ReaderTransport = (
  source: string,
  method: string,
  route: string,
  headers: IncomingHttpHeaders,
  body: Buffer
) => Promise<Exchange>;

/** Run a supplied bundle, not this checkout's reader. Keep refusals as results. Each reader's
 *  directory and process are made through `owner`, so neither is made once its stop has begun, and
 *  a reader that stop ended is no result. */
export async function runBundle(
  bundle: string,
  commands: Readonly<Record<string, readonly string[]>>,
  work: string,
  token: string,
  transport: ReaderTransport,
  owner: Lifetime
): Promise<{
  bundle_sha256: string;
  runs: Record<string, ReaderRun>;
  exchanges: Exchange[];
  failures: string[];
}> {
  const exchanges: Exchange[] = [];
  const runs: Record<string, ReaderRun> = {};
  const failures: string[] = [];
  let active = "";
  let requested: number[] = [];
  let requestedRoutes: string[] = [];
  const proxy = createServer(async (incoming, outgoing) => {
    const method = incoming.method ?? "GET";
    const route = incoming.url ?? "/";
    const source = active;
    const indexes = requested;
    requestedRoutes.push(`${method} ${route}`);
    try {
      const chunks: Buffer[] = [];
      for await (const chunk of incoming) chunks.push(chunk);
      const exchange = await transport(
        source,
        method,
        route,
        incoming.headers,
        Buffer.concat(chunks)
      );
      indexes.push(exchanges.length);
      exchanges.push(exchange);
      // The new connection owns its framing. The captured header array remains unchanged.
      const headers: string[] = [];
      for (let index = 0; index < exchange.headers.length; index += 2) {
        const name = exchange.headers[index] ?? "";
        if (["connection", "keep-alive", "transfer-encoding"].includes(name.toLowerCase()))
          continue;
        headers.push(name, exchange.headers[index + 1] ?? "");
      }
      outgoing.writeHead(exchange.status, exchange.status_text, headers);
      outgoing.end(bytesOf(exchange));
    } catch (error) {
      failures.push(`${source}: ${method} ${route}: ${String(error)}`);
      // An unmatched replay request gets no invented HTTP answer.
      outgoing.destroy(error instanceof Error ? error : new Error(String(error)));
    }
  });
  const listening = Promise.withResolvers<void>();
  proxy.once("error", listening.reject);
  proxy.listen(0, loopbackHost(), listening.resolve);
  try {
    await settled("the reader recording proxy to listen", listening.promise);
    const address = proxy.address();
    if (address === null || typeof address === "string") {
      throw new Error("The reader proxy has no TCP address");
    }
    const url = `http://${address.address}:${address.port}`;
    for (const [name, argv] of Object.entries(commands)) {
      active = name;
      requested = [];
      requestedRoutes = [];
      const home = join(work, name);
      const child = await owner.acquire(
        `starting dispatch ${argv.join(" ")}`,
        async () => {
          mkdirSync(home, { recursive: true });
          return Bun.spawn([process.execPath, bundle, ...argv], {
            cwd: home,
            env: readerEnvironment(home, url, token),
            stdin: "ignore",
            stdout: "pipe",
            stderr: "pipe",
          });
        },
        stopChild
      );
      try {
        const [stdout, stderr, code] = await settled(
          `dispatch ${argv.join(" ")} to exit`,
          Promise.all([
            new Response(child.stdout).arrayBuffer(),
            new Response(child.stderr).arrayBuffer(),
            child.exited,
          ])
        );
        owner.refuseOnceStopping(`recording dispatch ${argv.join(" ")}`);
        const stdoutBytes = Buffer.from(stdout);
        runs[name] = {
          argv,
          dispatch_url: url,
          code,
          signal: child.signalCode,
          stdout_base64: stdoutBytes.toString("base64"),
          stderr_base64: Buffer.from(stderr).toString("base64"),
          picture_lines: pictureLines(stdoutBytes.toString("utf8")),
          exchanges: [...requested],
          requests: [...requestedRoutes],
        };
      } finally {
        await stopChild(child);
      }
    }
  } finally {
    proxy.closeAllConnections();
    const closed = Promise.withResolvers<void>();
    proxy.close((error) => (error === undefined ? closed.resolve() : closed.reject(error)));
    await settled("the reader recording proxy to close", closed.promise);
  }
  return { bundle_sha256: fileHash(bundle), runs, exchanges, failures };
}
