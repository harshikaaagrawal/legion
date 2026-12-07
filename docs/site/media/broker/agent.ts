import { type ChildProcess, spawn } from "node:child_process";
import { setTimeout as sleep } from "node:timers/promises";

import { printed, reason } from "./flow";

export interface Running {
  done: Promise<{ code: number | null; stdout: string; stderr: string }>;
  child: ChildProcess;
  output: () => string;
}

function run(agentExec: string, argv: string[], stdin: "ignore" | "pipe" = "ignore"): Running {
  const child = spawn(agentExec, argv, { stdio: [stdin, "pipe", "pipe"] });
  let stdout = "";
  let stderr = "";
  child.stdout?.on("data", (chunk) => {
    stdout += chunk;
  });
  child.stderr?.on("data", (chunk) => {
    stderr += chunk;
  });
  const finished = Promise.withResolvers<{ code: number | null; stdout: string; stderr: string }>();
  child.on("close", (code) => finished.resolve({ code, stdout, stderr }));
  const done = finished.promise;
  return { child, done, output: () => stdout + stderr };
}

export async function waitForOutput(
  running: Running,
  pattern: RegExp,
  what: string,
  timeoutMs = 60_000
): Promise<RegExpMatchArray> {
  let exited = false;
  void running.done.then(() => {
    exited = true;
  });
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const match = running.output().match(pattern);
    if (match !== null) return match;
    if (exited) break;
    await sleep(200);
  }
  throw new Error(`no ${what} in the agent's output:\n${running.output()}`);
}

export async function startMachineLogin(agentExec: string): Promise<Running & { code: string }> {
  const running = run(agentExec, ["agent-secrets", "machine", "login"]);
  const match = await waitForOutput(running, printed.loginCode, "machine login code");
  return { ...running, code: match[1] };
}

/** A session registered with the agent machine's helper, as an agent's session is, asking for
 *  DEMO_API_KEY to run ./check-demo-key.sh: resolves once it names the request's page on the
 *  broker, where a person decides it. The session stays open after the command runs, as an
 *  agent's does, so its grant stays live (the helper ends a session's enrollment, and with it the
 *  grant, when its process exits); `end()` closes it. */
export async function startSecretRequest(
  agentExec: string
): Promise<Running & { approveUrl: string; recordId: string; requestId: string; end: () => void }> {
  const running = run(
    agentExec,
    [
      "agent-secrets",
      "register",
      "--wait",
      "20",
      "--exec",
      "--",
      "sh",
      "-c",
      'agent-secrets DEMO_API_KEY --reason "$1" -- ./check-demo-key.sh || exit; read -r _ || true',
      "session",
      reason,
    ],
    "pipe"
  );
  const request = await waitForOutput(running, printed.requestWaiting, "pending request");
  const page = await waitForOutput(
    running,
    printed.approvePage,
    "the request's page on the broker"
  );
  return {
    ...running,
    approveUrl: page[1],
    end: () => running.child.stdin?.end(),
    recordId: page[2],
    requestId: request[1],
  };
}
