import { type IncomingHttpHeaders, request } from "node:http";
import { settled, timeLeft } from "@legion/test-fixtures/wait";
import type { Exchange } from "./recordings";

/** Keep response bytes and raw header pairs. Do not parse and rewrite a producer answer. */
export async function recordHttp(
  origin: string,
  commit: string,
  source: string,
  method: string,
  route: string,
  headers: IncomingHttpHeaders = {},
  body: Buffer = Buffer.alloc(0)
): Promise<Exchange> {
  const url = new URL(route, origin);
  const { promise, resolve, reject } = Promise.withResolvers<Exchange>();
  const outgoing = request(
    url,
    {
      method,
      headers: { ...headers, host: url.host, "accept-encoding": "identity" },
      signal: AbortSignal.timeout(timeLeft()),
    },
    (incoming) => {
      const chunks: Buffer[] = [];
      incoming.on("data", (chunk: Buffer) => chunks.push(chunk));
      incoming.on("error", reject);
      incoming.on("end", () => {
        if (incoming.statusCode === undefined) {
          reject(new Error(`${method} ${route} has no HTTP status`));
          return;
        }
        resolve({
          commit,
          source,
          method,
          route: `${url.pathname}${url.search}`,
          request_body_base64: body.toString("base64"),
          // Retain representation selectors, never credentials.
          request_headers: ["dispatch-asks", "dispatch-trees"].flatMap((name) => {
            const value = headers[name];
            return value === undefined ? [] : [[name, String(value)] as [string, string]];
          }),
          status: incoming.statusCode,
          status_text: incoming.statusMessage ?? "",
          http_version: incoming.httpVersion,
          headers: incoming.rawHeaders,
          body_base64: Buffer.concat(chunks).toString("base64"),
        });
      });
    }
  );
  outgoing.on("error", reject);
  outgoing.end(body);
  return settled(`${method} ${route}`, promise);
}
