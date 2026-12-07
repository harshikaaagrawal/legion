// A DISPATCH_URL that carries a user name and a password, beside the token files, with
// DISPATCH_PUBLIC_URL on the same origin and with it unset. Each proof's htu must be the request's
// target URI: its origin and path, with no query, no fragment and no user info (RFC 9449 Section
// 4.2; an http(s) URI carries no userinfo, RFC 9110 Section 4.2.4).
import { afterAll, describe, expect, test } from "bun:test";
import { generateKeyPairSync } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import * as path from "node:path";
import { fixtureSecret } from "@legion/test-fixtures/fixture-secret";
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories";
import { runDispatchCli } from "../dispatch-cli";
import { resetAdviceMemory } from "../dispatch-execute";
import { WHOAMI_NO_CUT } from "./whoami-stand-in";

const heard: { path: string; htu: string }[] = [];
const server = Bun.serve({
  port: 0,
  hostname: "127.0.0.1",
  fetch(request) {
    const url = new URL(request.url);
    const dpop = request.headers.get("DPoP") ?? "";
    const claims = JSON.parse(
      Buffer.from(dpop.split(".")[1] ?? "e30", "base64url").toString("utf8")
    );
    heard.push({ path: url.pathname, htu: String(claims.htu) });
    if (url.pathname === "/api/v1/whoami") return Response.json(WHOAMI_NO_CUT);
    if (url.pathname === "/api/v1/projects") {
      return Response.json([
        { key: "CORE", name: "Core", open_asks: 0, created_at: "2026-09-01T00:00:00Z" },
      ]);
    }
    return Response.json({ code: "NOT_FOUND", error: "no such route" }, { status: 404 });
  },
});
afterAll(() => server.stop(true));
const origin = `http://127.0.0.1:${server.port}`;
const makeDirectory = temporaryDirectories("proof-user-info");

function scene(): Record<string, string> {
  const dir = makeDirectory();
  writeFileSync(path.join(dir, "token"), `${fixtureSecret("brk")}\n`);
  writeFileSync(
    path.join(dir, "key.pem"),
    generateKeyPairSync("ec", { namedCurve: "P-256" })
      .privateKey.export({ type: "pkcs8", format: "pem" })
      .toString()
  );
  writeFileSync(path.join(dir, "envoy.json"), "{}\n");
  return {
    DISPATCH_HOST: "omp",
    DISPATCH_SESSION_ID: "ses-1",
    ENVOY_CONFIG_FILE: path.join(dir, "envoy.json"),
    DISPATCH_STATE_DIR: path.join(dir, "state"),
    DISPATCH_BROKER_TOKEN_FILE: path.join(dir, "token"),
    DISPATCH_BROKER_DPOP_KEY_FILE: path.join(dir, "key.pem"),
    HOME: dir,
  };
}

describe("a DISPATCH_URL with user info beside the token files", () => {
  const password = fixtureSecret("pw");
  for (const [label, publicUrl] of [
    ["on DISPATCH_PUBLIC_URL's own origin", origin],
    ["with DISPATCH_PUBLIC_URL unset", undefined],
  ] as const) {
    test(`${label}: each proof's htu is the request's origin and path, with no user info`, async () => {
      heard.length = 0;
      resetAdviceMemory();
      const env: Record<string, string> = {
        ...scene(),
        DISPATCH_URL: `http://reader:${password}@127.0.0.1:${server.port}`,
        ...(publicUrl === undefined ? {} : { DISPATCH_PUBLIC_URL: publicUrl }),
      };
      let out = "";
      const code = await runDispatchCli(["projects"], env, {
        stdout: (t) => {
          out += t;
        },
        stderr: (t) => {
          out += t;
        },
        readText: (file) => readFileSync(file, "utf8"),
        cwd: env.HOME,
      });
      expect([code, out.includes(password)]).toEqual([0, false]);
      expect(heard.length).toBeGreaterThan(0);
      expect(heard.map(({ path: p, htu }) => [p, htu])).toEqual(
        heard.map(({ path: p }) => [p, `${origin}${p}`])
      );
    });
  }
});
