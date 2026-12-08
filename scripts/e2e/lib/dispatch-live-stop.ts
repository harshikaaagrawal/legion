import { appendFileSync, cpSync, existsSync, readdirSync, readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { completeLines } from "@legion/test-fixtures/transcript-lines";
import type {
  Browser,
  BrowserContext,
  Request as BrowserRequest,
  Response as BrowserResponse,
  BrowserType,
  Page,
  Route,
} from "@playwright/test";
import { connect, type NatsConnection, StringCodec, type Subscription } from "nats";
import {
  claudeCommandOutput,
  claudeEchoedCommandLine,
} from "../../../packages/claude-envoy/src/claude-rows";
import {
  AGENT_STREAM_INTERRUPT_ANSWER_MS,
  type AgentStreamReplay,
  type AgentStreamTurnFrame,
  agentStreamControlSubject,
  agentStreamFramesSubject,
  isAgentStreamTurnFrame,
  parseAgentStreamInterrupt,
  AGENT_STREAM_PROTOCOL as v,
} from "../../../packages/contracts/src/agent-stream";
import { deliverSubject } from "../../../packages/envoy-client/src/consumer-delivery";
import { STOP_WITHDRAWN_ENTRY } from "../../../packages/pi-envoy/src/stop-withdrawn";
import {
  ClaudeHost,
  type ClaudeInputs,
  type ClaudeKind,
  contentText,
  modelRequestUserTexts,
} from "./live-stop-claude";
import { StandIn } from "./live-stop-stand-in";
import {
  begin,
  currentName,
  expect,
  fail,
  note,
  pass,
  type Rig,
  sleep,
  until,
} from "./session-settings-common";
import { Omp } from "./session-settings-omp";
import {
  newMessage,
  Services,
  type StoredMessage,
  type StoredRead,
  sessionReply,
} from "./session-settings-services";
import {
  assistantMessages,
  type Entry,
  entries,
  text,
  userMessages,
} from "./session-settings-session-file";

type LiveStopRig = Omit<Rig, "models" | "defaultLevel" | "unkeyedModel"> & {
  readonly basePlugin: string;
  readonly oldDispatchUrl: string;
  readonly releasedPlugin: string;
  readonly queueControlPlugin: string;
  readonly noResponderDispatchUrl: string;
  readonly claude?: ClaudeInputs;
};

interface Host {
  omp: Omp;
  id: string;
  file: string;
}

interface StopReply {
  code?: string;
  error?: string;
  cause?: string;
  outcome?: "stopped" | "nothing_to_stop" | "cannot_stop";
  reason?: string;
  turn_id?: string;
  withdrawn?: string[];
}

interface StopLog {
  session_id: string;
  turn_id: string;
  outcome: NonNullable<StopReply["outcome"]> | "no_answer";
  person: "alice" | "bob";
  caller_kind: "person" | "agent";
  session_plugin: string;
  withdrawn_recorded?: number;
  withdrawn_skipped?: number;
  cause?: string;
}

interface ClickResult {
  clickedAt: number;
  result: Promise<StopReply>;
}

interface Turn {
  id: string;
  after: number;
}

interface ModelPost {
  readonly at: number;
  readonly id: string;
  readonly input: Record<string, unknown>;
}

interface QueueEvidence {
  readonly state: {
    readonly isStreaming: boolean;
    readonly isSettled: boolean;
    readonly queuedMessages: unknown;
  };
  readonly transcript: readonly Entry[];
  readonly requests: readonly ModelPost[];
}

class QueueLeak extends Error {}
class NoResponderWarning extends Error {}

const STOPPED = "The turn stopped.";
const NOTHING = "There was nothing to stop.";
const UNSUPPORTED = "This fixture cannot stop its turn.";
const NO_RESPONDER = "The stop reached no session. Nothing stopped.";
const TEXT_REPLY = "Reply from the stand-in model.";
const STREAM_TEXT = "Streaming from the stand-in model.";
const OMP_PLUGIN = "@sjawhar/pi-envoy";
const STAND_IN_PLUGIN = "@legion/live-stop-stand-in";
const PAIR: readonly [string, string] = ["The first queued fixture", "The second queued fixture"];
const STOP_LIMIT_MS = 2_000;
const UI_MS = 30_000;
const codec = StringCodec();
const alice = { "X-Dispatch-User": "alice" };
const bob = { "X-Dispatch-User": "bob" };

class Proof {
  readonly services: Services;
  readonly hosts: Host[] = [];
  readonly stopLogs: StopLog[] = [];
  readonly interrupts: { session: string; turn: string; at: number }[] = [];
  readonly unobservedStops = new Set<StopLog>();
  readonly frames = new Map<string, AgentStreamTurnFrame[]>();
  readonly contexts = new Map<string, BrowserContext>();
  readonly claudes: ClaudeHost[] = [];
  readonly deliveries: { at: number; session: string; data: string; reply: string }[] = [];
  readonly acknowledgements: { at: number; subject: string; data: string }[] = [];
  readonly busGaps: { at: number; type: string }[] = [];
  browser?: Browser;
  #page?: Page;
  #controlObserver?: Subscription;
  main?: Host;
  firstStop?: { omp: Omp; session: string; file: string; turn: string };
  withdrawalProved = false;
  standIns?: [StandIn, StandIn];

  constructor(
    readonly rig: LiveStopRig,
    readonly nc: NatsConnection
  ) {
    this.services = new Services(rig);
  }

  get page(): Page {
    return this.#page ?? fail("The browser page did not open");
  }

  async captureFailure(): Promise<void> {
    await this.#page
      ?.screenshot({
        path: `${this.rig.evidence}/checks/${currentName()}-failed.png`,
        timeout: 2_000,
      })
      .catch(() => undefined);
  }

  #observeControl(): Subscription {
    return this.nc.subscribe(agentStreamControlSubject("*"), {
      callback: (error, message) => {
        if (error) throw error;
        const interrupt = parseAgentStreamInterrupt(JSON.parse(codec.decode(message.data)));
        if (interrupt === null) return;
        const [, session] = message.subject.split(".");
        if (session === undefined) fail(`Unexpected control subject: ${message.subject}`);
        const seen = { at: Date.now(), session, turn: interrupt.turnId };
        this.interrupts.push(seen);
        appendFileSync(`${this.rig.evidence}/interrupts.jsonl`, `${JSON.stringify(seen)}\n`);
      },
    });
  }

  async withoutControlObserver(check: () => Promise<void>): Promise<void> {
    // A passive subscriber still prevents NATS from reporting that there are no responders.
    this.#controlObserver?.unsubscribe();
    try {
      await this.nc.flush();
      await check();
    } finally {
      this.#controlObserver = this.#observeControl();
      await this.nc.flush();
    }
  }

  async open(): Promise<void> {
    this.#controlObserver = this.#observeControl();
    this.nc.subscribe(agentStreamFramesSubject("*"), {
      callback: (error, message) => {
        if (error) throw error;
        appendFileSync(
          `${this.rig.evidence}/session-frames.jsonl`,
          `${JSON.stringify({ subject: message.subject, at: Date.now(), data: codec.decode(message.data) })}\n`
        );
        const frame: unknown = JSON.parse(codec.decode(message.data));
        if (!isAgentStreamTurnFrame(frame)) return;
        const [, id] = message.subject.split(".");
        if (id === undefined) fail(`Unexpected frame subject: ${message.subject}`);
        const frames = this.frames.get(id);
        if (frames === undefined) this.frames.set(id, [frame]);
        else frames.push(frame);
        appendFileSync(
          `${this.rig.evidence}/turn-frames.jsonl`,
          `${JSON.stringify({ ...frame, session: id, seenAt: Date.now() })}\n`
        );
      },
    });
    await this.nc.flush();
    if (this.rig.claude) {
      void (async () => {
        for await (const status of this.nc.status()) {
          if (status.type !== "disconnect" && status.type !== "reconnecting") continue;
          const gap = { at: Date.now(), type: status.type };
          this.busGaps.push(gap);
          appendFileSync(`${this.rig.evidence}/observer-gaps.jsonl`, `${JSON.stringify(gap)}\n`);
        }
      })();
      const deliveryReplies = new Set<string>();
      this.nc.subscribe("notifications.envoy.deliver.*", {
        callback: (error, message) => {
          if (error) throw error;
          const session = message.subject.slice("notifications.envoy.deliver.".length);
          const seen = {
            at: Date.now(),
            session,
            data: codec.decode(message.data),
            reply: message.reply ?? "",
          };
          if (seen.reply) deliveryReplies.add(seen.reply);
          this.deliveries.push(seen);
          appendFileSync(`${this.rig.evidence}/deliveries.jsonl`, `${JSON.stringify(seen)}\n`);
        },
      });
      // Subscribe before delivery so a fast acknowledgement cannot precede its observer.
      // Ignore every private-inbox message not addressed to an observed delivery's reply.
      for (const subject of ["notifications.envoy.relayreply.>", "_INBOX.>"]) {
        this.nc.subscribe(subject, {
          callback: (error, message) => {
            if (error) throw error;
            if (!deliveryReplies.has(message.subject)) return;
            const seen = {
              at: Date.now(),
              subject: message.subject,
              data: codec.decode(message.data),
            };
            this.acknowledgements.push(seen);
            appendFileSync(
              `${this.rig.evidence}/acknowledgements.jsonl`,
              `${JSON.stringify(seen)}\n`
            );
          },
        });
      }
      await this.nc.flush();
    }
    const require = createRequire(
      new URL("../../../packages/dispatch/package.json", import.meta.url)
    );
    const { chromium }: { chromium: BrowserType } = require("@playwright/test");
    this.browser = await chromium.launch({ executablePath: this.rig.chromium });
    this.#page = await this.newPage("alice", alice);
  }

  async newPage(label: string, headers: Record<string, string>): Promise<Page> {
    if (!this.browser) fail("Chromium did not open");
    const context = await this.browser.newContext({
      extraHTTPHeaders: headers,
      viewport: { height: 1000, width: 1280 },
    });
    this.contexts.set(label, context);
    await context.tracing.start({ screenshots: true, snapshots: true });
    const page = await context.newPage();
    page.setDefaultTimeout(UI_MS);
    return page;
  }

  async startOmp(label: string, plugin: string): Promise<Host> {
    const omp = await Omp.start(this.rig, {}, label, `${plugin}/dist/envoy.js`);
    const state = await omp.state();
    const host = { file: state.sessionFile, id: state.sessionId, omp };
    this.hosts.push(host);
    expect(Boolean(host.id && host.file), `${label} did not report its session id and file`);
    await until(`${label} session ${host.id} to register`, UI_MS, async () =>
      (await this.services.registered(host.id)) ? true : undefined
    );
    note(`${label}: Oh My Pi pid ${omp.pid}, session ${host.id}`);
    return host;
  }

  async head(): Promise<Host> {
    this.main ??= await this.startOmp("head", this.rig.plugin);
    return this.main;
  }

  async sessions(): Promise<[StandIn, StandIn]> {
    if (!this.standIns) {
      const js = await this.nc.jetstreamManager();
      const first = await StandIn.start(this.rig, this.nc, js, true);
      try {
        this.standIns = [first, await StandIn.start(this.rig, this.nc, js, false)];
      } catch (error) {
        first.close();
        throw error;
      }
      note(
        `stand-ins: ${this.standIns[0].id} answers control, ${this.standIns[1].id} does not subscribe to control`
      );
    }
    return this.standIns;
  }

  async close(): Promise<void> {
    for (const fixture of this.standIns ?? []) fixture.close();
    try {
      await Promise.all(
        [...this.contexts].map(([name, context]) =>
          context.tracing.stop({ path: `${this.rig.evidence}/${name}-trace.zip` })
        )
      );
    } finally {
      try {
        await Promise.all([
          this.browser?.close(),
          ...this.hosts.map(async ({ omp, file }) => {
            await omp.stop();
            if (existsSync(file))
              await Bun.write(`${this.rig.evidence}/sessions/${omp.label}.jsonl`, Bun.file(file));
          }),
          ...this.claudes.map((host) => host.close()),
        ]);
      } finally {
        const logs = `${this.rig.home}/.omp/logs`;
        if (existsSync(logs)) cpSync(logs, `${this.rig.evidence}/logs/omp`, { recursive: true });
        await this.nc.close();
      }
    }
  }

  /** Start watching on the browser before asking the session to begin the turn. */
  async live(id: string, page: Page = this.page, origin = this.rig.dispatchUrl): Promise<void> {
    const url = `${origin}/agents/${id}/live`;
    if (page.url() !== url) await page.goto(url, { waitUntil: "domcontentloaded" });
    await page.getByTestId("agent-thread").waitFor();
  }

  async startTurn(
    host: Host,
    body: string,
    needFrame = true,
    page: Page = this.page,
    origin = this.rig.dispatchUrl
  ): Promise<Turn> {
    await this.live(host.id, page, origin);
    await waitForPresence(page, "Live");
    const after = entries(host.file).length;
    const priorFrames = this.frames.get(host.id)?.length ?? 0;
    const toolStarts = bashStarts(this.rig, host);
    await send(page, body);
    if (body.includes("sleep")) {
      await until("the host to start its sleep 60 bash call", UI_MS, () =>
        bashStarts(this.rig, host) > toolStarts ? true : undefined
      );
    } else {
      await runningStream(page);
    }
    const id = needFrame ? await this.runningId(host.id, priorFrames) : "";
    return { after, id };
  }

  async runningId(session: string, from: number): Promise<string> {
    return until(
      `the running turn frame from ${session}`,
      UI_MS,
      () =>
        this.frames
          .get(session)
          ?.slice(from)
          .find((frame) => frame.running && frame.stoppable)?.turnId
    );
  }

  async clickStop(row: StopLog, page: Page = this.page, responseMs = UI_MS): Promise<ClickResult> {
    const button = page.getByRole("button", { exact: true, name: "Stop" });
    await button.waitFor();
    // The timestamp is the browser's actual click, not the start of Playwright's wait to click.
    await button.evaluate((stop) => {
      document.documentElement.removeAttribute("data-rig-stop-press");
      stop.addEventListener(
        "click",
        () => {
          document.documentElement.setAttribute("data-rig-stop-press", String(Date.now()));
        },
        { capture: true, once: true }
      );
    });
    const response = page.waitForResponse(
      (reply) =>
        new URL(reply.url()).pathname.endsWith(`/agents/${row.session_id}/interrupts`) &&
        reply.request().method() === "POST",
      { timeout: responseMs }
    );
    const result = response.then(async (reply) => {
      const body: StopReply = await reply.json();
      await Bun.write(
        `${this.rig.evidence}/checks/${currentName()}-stop-${row.turn_id}.json`,
        JSON.stringify(
          {
            at: Date.now(),
            request: reply.request().postDataJSON(),
            response: body,
            session: row.session_id,
            status: reply.status(),
          },
          null,
          2
        )
      );
      expect(
        row.outcome === "no_answer"
          ? reply.status() === 409 && body.code === "AGENT_NO_ANSWER" && body.cause === row.cause
          : reply.status() === 200 && body.turn_id === row.turn_id && body.outcome === row.outcome,
        `browser Stop answered ${reply.status()}: ${JSON.stringify(body)}`
      );
      this.stopLogs.push(row);
      if (row.withdrawn_recorded !== undefined) {
        expect(
          body.withdrawn?.length === row.withdrawn_recorded,
          `the browser Stop returned the wrong withdrawal count: ${JSON.stringify(body)}`
        );
      }
      return body;
    });
    // Some checks read the session file before awaiting the HTTP response.
    void result.catch(() => undefined);
    await button.click();
    const clickedAt = Number(await page.locator("html").getAttribute("data-rig-stop-press"));
    expect(clickedAt > 0, "the browser missed the Stop click timestamp");
    return { clickedAt, result };
  }

  async stopRequest(
    session: string,
    turn: string,
    headers: Record<string, string>
  ): Promise<{ status: number; body: StopReply }> {
    const response = await fetch(`${this.rig.dispatchUrl}/api/v1/agents/${session}/interrupts`, {
      body: JSON.stringify({ turn_id: turn }),
      headers: { "Content-Type": "application/json", ...headers },
      method: "POST",
      signal: AbortSignal.timeout(15_000),
    });
    return { body: await response.json(), status: response.status };
  }

  async stoppedByRoute(row: StopLog, headers: Record<string, string>): Promise<void> {
    const reply = await this.stopRequest(row.session_id, row.turn_id, headers);
    expect(
      reply.status === 200 &&
        reply.body.turn_id === row.turn_id &&
        reply.body.outcome === row.outcome,
      `Stop for ${row.session_id}/${row.turn_id} answered ${reply.status}: ${JSON.stringify(reply.body)}`
    );
    this.stopLogs.push(row);
    note(
      `${row.person} (${row.caller_kind}): ${reply.status} ${row.outcome}, ${row.session_id}/${row.turn_id}`
    );
  }

  async message(id: string): Promise<StoredRead> {
    const response = await fetch(`${this.rig.dispatchUrl}/api/v1/messages/${id}`, {
      headers: alice,
      signal: AbortSignal.timeout(15_000),
    });
    expect(response.status === 200, `GET message ${id} answered ${response.status}`);
    return response.json();
  }
}

function bashStarts(rig: LiveStopRig, host: Host): number {
  // Omp's RPC reader copies tool_execution_start from the actual process to this evidence log.
  const file = `${rig.evidence}/logs/omp-${host.omp.label}.rpc.jsonl`;
  return existsSync(file)
    ? readFileSync(file, "utf8")
        .split("\n")
        .filter(
          (line) =>
            line.includes('"type":"tool_execution_start"') && line.includes('"toolName":"bash"')
        ).length
    : 0;
}

async function send(page: Page, body: string): Promise<void> {
  await page.getByRole("combobox", { name: "Delivery mode" }).selectOption("steer");
  const composer = page.getByTestId("agent-composer");
  await composer.locator("textarea").fill(body);
  await composer.getByRole("button", { exact: true, name: "Send" }).click();
}

function runningReply(page: Page) {
  return page
    .getByTestId("agent-message-assistant")
    .filter({ has: page.getByTestId("agent-message-running") });
}

async function runningStream(page: Page): Promise<void> {
  await runningReply(page).getByText(STREAM_TEXT, { exact: false }).waitFor();
}

async function messageResponse(page: Page, session: string): Promise<BrowserResponse> {
  return page.waitForResponse(
    (reply) =>
      reply.request().method() === "POST" &&
      new URL(reply.url()).pathname.endsWith(`/agents/${session}/messages`)
  );
}

function waitForPresence(page: Page, label: "Live" | "Not answering"): Promise<void> {
  return page
    .getByTitle(`Connection to the session's conversation: ${label}`, { exact: true })
    .waitFor();
}

async function sawNoStop(page: Page): Promise<void> {
  expect(
    (await page.getByRole("button", { exact: true, name: "Stop" }).count()) === 0,
    "The page shows Stop"
  );
}

async function finished(host: Host, since: number, reason: "stop" | "aborted", limitMs: number) {
  return until(
    `session file to persist a final assistant message with stopReason=${reason}`,
    limitMs,
    () => {
      const past = entries(host.file);
      for (let index = past.length - 1; index >= since; index -= 1) {
        const entry = past[index];
        if (entry?.message?.role !== "assistant") continue;
        return entry.message.stopReason === reason ? { entry, observedAt: Date.now() } : undefined;
      }
      return undefined;
    }
  );
}

async function idle(host: Host): Promise<void> {
  await until(`${host.id} to be idle`, UI_MS, async () =>
    (await host.omp.state()).isSettled ? true : undefined
  );
}

async function stopRunning(proof: Proof): Promise<void> {
  const host = await proof.head();
  const turn = await proof.startTurn(host, "sleep");
  const press = await proof.clickStop({
    caller_kind: "person",
    outcome: "stopped",
    person: "alice",
    session_id: host.id,
    session_plugin: OMP_PLUGIN,
    turn_id: turn.id,
    withdrawn_recorded: 0,
  });
  const saved = await finished(host, turn.after, "aborted", STOP_LIMIT_MS);
  const took = saved.observedAt - press.clickedAt;
  expect(took >= 0 && took <= STOP_LIMIT_MS, `the on-disk abort took ${took} ms from Stop`);
  note(
    `click ${new Date(press.clickedAt).toISOString()}, assistant stopReason=aborted (${saved.entry.timestamp}), observed ${new Date(saved.observedAt).toISOString()}, ${took} ms; pid ${host.omp.pid}, session ${host.id}, turn ${turn.id}`
  );
  await press.result;
  await proof.page.getByText(STOPPED, { exact: true }).waitFor();
  await idle(host);
  expect(
    assistantMessages(host.file).at(-1)?.message?.stopReason === "aborted",
    "the settled turn's last assistant message did not end aborted"
  );
  proof.firstStop = { file: host.file, omp: host.omp, session: host.id, turn: turn.id };
}

async function nextMessage(proof: Proof): Promise<void> {
  if (!proof.firstStop) await stopRunning(proof);
  const host = await proof.head();
  const stopped = proof.firstStop ?? fail("The first Stop has no evidence");
  const prompt = "Answer the next fixture";
  const after = entries(host.file).length;
  await send(proof.page, prompt);
  await proof.page.getByText(TEXT_REPLY, { exact: true }).waitFor();
  const answer = await finished(host, after, "stop", UI_MS);
  await idle(host);
  const next = await host.omp.state();
  expect(
    host.omp === stopped.omp &&
      next.sessionId === stopped.session &&
      next.sessionFile === stopped.file,
    "the next answer did not come from the previous Stop's process and session file"
  );
  expect(
    text(userMessages(host.file).at(-1)?.message?.content).includes(prompt) &&
      text(answer.entry.message?.content).includes(TEXT_REPLY),
    "the session file does not hold the next message and reply"
  );
  note(
    `new prompt and normal reply in the same process: pid ${stopped.omp.pid}, session ${next.sessionId}`
  );
}

function modelPosts(proof: Proof): ModelPost[] {
  return completeLines(readFileSync(`${proof.rig.evidence}/model-requests.jsonl`, "utf8")).map(
    (line) => JSON.parse(line) as ModelPost
  );
}

/** Main conversation requests offer tools. SDK utility requests, such as skill routing, do not.
 *  Ephemeral turns still offer the tool catalog for caching, but carry the SDK's own notice.
 *  OpenAI compatibility can convert that developer notice to a user message on the wire. */
function mainModelPosts(posts: readonly ModelPost[]): ModelPost[] {
  return posts.filter((post) => {
    if (!Array.isArray(post.input.tools) || post.input.tools.length === 0) return false;
    const messages = post.input.messages;
    if (!Array.isArray(messages)) return false;
    return !messages.some(
      (message) =>
        (message?.role === "user" || message?.role === "developer") &&
        text(message.content).startsWith(
          "<system-reminder>\nEphemeral side-channel turn; reuses current conversation context.\n"
        )
    );
  });
}

function hostLogs(proof: Proof, host: Host): string[] {
  const directory = `${proof.rig.home}/.omp/logs`;
  return existsSync(directory)
    ? readdirSync(directory)
        .filter((name) => name.endsWith(`.${host.omp.pid}.log`))
        .flatMap((name) => readFileSync(`${directory}/${name}`, "utf8").split("\n"))
    : [];
}

async function queueEvidence(proof: Proof, host: Host, from: number): Promise<QueueEvidence> {
  const state = (await host.omp.request({ type: "get_state" })) as QueueEvidence["state"];
  return {
    requests: modelPosts(proof).slice(from),
    state,
    transcript: entries(host.file),
  };
}

function queueLeak(evidence: QueueEvidence, body: string, id: string): string | undefined {
  if (JSON.stringify(evidence.state.queuedMessages ?? {}).includes(body)) return "host queue";
  if (
    evidence.transcript.some(
      (entry) =>
        entry.message?.role === "user" &&
        (entry.message.tag === id || text(entry.message.content).includes(body))
    )
  )
    return "transcript user message";
  if (evidence.requests.some((post) => JSON.stringify(post.input).includes(body))) {
    return "model request";
  }
  return undefined;
}

function assertQueueAbsent(evidence: QueueEvidence, body: string, id: string): void {
  const leak = queueLeak(evidence, body, id);
  if (leak !== undefined) throw new QueueLeak(`queued input survived Stop in ${leak}: ${id}`);
}

function assertPrivateEntriesExcluded(posts: readonly ModelPost[]): void {
  expect(
    posts.every((post) => !JSON.stringify(post.input).includes(STOP_WITHDRAWN_ENTRY)),
    `a model request contained the private ${STOP_WITHDRAWN_ENTRY} entry`
  );
}

async function saveQueueEvidence(
  proof: Proof,
  host: Host,
  label: string,
  phase: string,
  evidence: QueueEvidence
): Promise<void> {
  await Bun.write(
    `${proof.rig.evidence}/checks/${label}-${phase}.json`,
    JSON.stringify(evidence, null, 2)
  );
  await Bun.write(
    `${proof.rig.evidence}/checks/${label}-host.log`,
    `${hostLogs(proof, host).join("\n")}\n`
  );
}

/** Observe the browser's real POST and reply; neither the transport nor the stream is replaced. */
async function browserSend(
  proof: Proof,
  host: Host,
  body: string,
  label: string,
  action: () => Promise<void>
): Promise<string> {
  const page = proof.page;
  const requests: unknown[] = [];
  const observe = (request: BrowserRequest) => {
    if (
      request.method() === "POST" &&
      new URL(request.url()).pathname.endsWith(`/agents/${host.id}/messages`)
    ) {
      requests.push({ at: Date.now(), body: request.postDataJSON(), url: request.url() });
    }
  };
  page.on("request", observe);
  const response = messageResponse(page, host.id);
  void response.catch(() => undefined);
  try {
    await action();
    const reply = await response;
    const saved: { id?: string; body?: string } = await reply.json();
    await Bun.write(
      `${proof.rig.evidence}/checks/${label}.json`,
      JSON.stringify({ requests, response: saved, status: reply.status() }, null, 2)
    );
    expect(
      reply.status() === 201 && saved.body === body && typeof saved.id === "string",
      `browser Send answered ${reply.status()}: ${JSON.stringify(saved)}`
    );
    expect(requests.length === 1, `one Send made ${requests.length} browser POSTs`);
    return saved.id ?? fail("the browser Send returned no Dispatch id");
  } finally {
    page.off("request", observe);
  }
}

async function queuedSend(proof: Proof, control = false): Promise<void> {
  const label = control ? "queue-control" : "queue";
  const host = await proof.startOmp(
    label,
    control ? proof.rig.queueControlPlugin : proof.rig.plugin
  );
  const page = proof.page;
  const from = modelPosts(proof).length;
  // A new input can background a bash tool. This real model stream lasts 60 seconds.
  const turn = await proof.startTurn(host, `stream held for ${label} ${crypto.randomUUID()}`);
  const witnessedAt = Date.now();
  const body = `Withdraw this queued fixture ${crypto.randomUUID()}`;
  const id = await browserSend(proof, host, body, `${label}-send`, () => send(page, body));
  const queued = await until("the unique body in the host steering queue", UI_MS, async () => {
    const evidence = await queueEvidence(proof, host, from);
    const queues = evidence.state.queuedMessages as { steering?: unknown[] } | undefined;
    return queues?.steering?.some((item) => typeof item === "string" && item.includes(body))
      ? evidence
      : undefined;
  });
  await saveQueueEvidence(proof, host, label, "queued", queued);
  const submitted = await until(
    "the host submission log tying the Dispatch id to its tag",
    UI_MS,
    () =>
      hostLogs(proof, host).find(
        (line) =>
          line.includes("envoy: typed input submitted") &&
          line.includes(id) &&
          line.includes(host.id)
      )
  );
  await Bun.write(`${proof.rig.evidence}/checks/${label}-submitted.log`, `${submitted}\n`);
  for (;;) {
    const evidence = await queueEvidence(proof, host, from);
    const frame = proof.frames.get(host.id)?.at(-1);
    expect(
      evidence.state.isStreaming &&
        !evidence.state.isSettled &&
        frame?.running === true &&
        frame.turnId === turn.id,
      "the first stream ended before Stop"
    );
    expect(
      JSON.stringify(evidence.state.queuedMessages ?? {}).includes(body) &&
        !evidence.transcript.some(
          (entry) =>
            entry.type === "message" &&
            entry.message?.role === "user" &&
            (entry.message.tag === id || text(entry.message.content).includes(body))
        ),
      "the second Send left the host queue before Stop"
    );
    await runningStream(page);
    appendFileSync(
      `${proof.rig.evidence}/checks/${label}-running.jsonl`,
      `${JSON.stringify({ at: Date.now(), frame, queued: true, witnessedAt })}\n`
    );
    if (Date.now() - witnessedAt >= 30_000) break;
    await sleep(1_000);
  }
  await page.screenshot({ path: `${proof.rig.evidence}/checks/${label}-before-stop.png` });
  const beforeStop = await queueEvidence(proof, host, from);
  const active = proof.frames.get(host.id)?.at(-1);
  expect(
    beforeStop.state.isStreaming &&
      !beforeStop.state.isSettled &&
      active?.running === true &&
      active.turnId === turn.id &&
      JSON.stringify(beforeStop.state.queuedMessages ?? {}).includes(body),
    "the first stream or queued body was gone just before Stop"
  );
  await saveQueueEvidence(proof, host, label, "before-stop", beforeStop);
  const row: StopLog = {
    caller_kind: "person",
    outcome: "stopped",
    person: "alice",
    session_id: host.id,
    session_plugin: OMP_PLUGIN,
    turn_id: turn.id,
  };
  // Check for a leaked body before checking the answer's ids. The control must fail on the
  // surviving input, not a missing withdrawal count or submission log.
  const press = await proof.clickStop(row);
  const answer = await press.result;
  row.withdrawn_recorded = answer.withdrawn?.length ?? 0;
  await Bun.write(
    `${proof.rig.evidence}/checks/${label}-press.json`,
    JSON.stringify(
      {
        body,
        clickedAt: press.clickedAt,
        messageId: id,
        response: answer,
        session: host.id,
        turnId: turn.id,
        witnessedAt,
        witnessedMs: press.clickedAt - witnessedAt,
      },
      null,
      2
    )
  );
  const afterStop = await until(
    "a settled host or evidence of the surviving input",
    UI_MS,
    async () => {
      const evidence = await queueEvidence(proof, host, from);
      return evidence.state.isSettled || queueLeak(evidence, body, id) !== undefined
        ? evidence
        : undefined;
    }
  );
  await saveQueueEvidence(proof, host, label, "after-stop", afterStop);
  await page.screenshot({ path: `${proof.rig.evidence}/checks/${label}-after-stop.png` });
  assertQueueAbsent(afterStop, body, id);
  expect(
    JSON.stringify(answer.withdrawn) === JSON.stringify([id]),
    `Stop did not withdraw exactly ${id}: ${JSON.stringify(answer)}`
  );
  const withdrawals = afterStop.transcript.filter(
    (entry) => entry.type === "custom" && entry.customType === STOP_WITHDRAWN_ENTRY
  );
  const withdrawal = withdrawals[0];
  expect(
    withdrawals.length === 1 &&
      withdrawal?.data?.turnId === turn.id &&
      JSON.stringify(withdrawal.data.messageIds) === JSON.stringify([id]) &&
      typeof withdrawal.data.at === "number" &&
      Number.isFinite(withdrawal.data.at) &&
      withdrawal.data.at >= press.clickedAt &&
      withdrawal.data.at <= Date.now(),
    `the transcript did not hold one private withdrawal for this press: ${JSON.stringify(withdrawals)}`
  );
  assertPrivateEntriesExcluded(modelPosts(proof));
  await page.getByText(STOPPED, { exact: true }).waitFor();
  await marks(page, [body]);
  await withdrawnRead(proof, host.id, id, true);
  await page.screenshot({ path: `${proof.rig.evidence}/checks/${label}-not-run.png` });

  // A fresh, unrelated turn must make a real request before any resend is allowed.
  const unrelated = `Answer this unrelated normal turn ${crypto.randomUUID()}`;
  const after = entries(host.file).length;
  const beforeNext = modelPosts(proof).length;
  await send(page, unrelated);
  await finished(host, after, "stop", UI_MS);
  await idle(host);
  const next = mainModelPosts(modelPosts(proof).slice(beforeNext));
  const beforeResend = await queueEvidence(proof, host, from);
  await saveQueueEvidence(proof, host, label, "before-resend", beforeResend);
  assertQueueAbsent(beforeResend, body, id);
  expect(
    next.length === 1 && JSON.stringify(next[0]?.input).includes(unrelated),
    `the unrelated turn did not make one main model request: ${JSON.stringify(next)}`
  );
  assertPrivateEntriesExcluded(modelPosts(proof));
  const beforeAgain = entries(host.file).length;
  const beforeResentRequest = modelPosts(proof).length;
  const original = page.getByTestId("agent-message-user").filter({ hasText: body });
  const resent = await browserSend(proof, host, body, `${label}-send-again`, () =>
    original.getByRole("button", { exact: true, name: "Send again" }).click()
  );
  await finished(host, beforeAgain, "stop", UI_MS);
  await idle(host);
  const final = await queueEvidence(proof, host, from);
  await saveQueueEvidence(proof, host, label, "after-resend", final);
  const copies = (await proof.services.thread(host.id)).filter(
    (read) => read.message.body === body
  );
  await Bun.write(
    `${proof.rig.evidence}/checks/${label}-stored-messages.json`,
    JSON.stringify(copies, null, 2)
  );
  const users = userMessages(host.file).filter((entry) =>
    text(entry.message?.content).includes(body)
  );
  const resentRequests = mainModelPosts(modelPosts(proof).slice(beforeResentRequest));
  expect(
    resent !== id &&
      copies.length === 2 &&
      copies.some((read) => read.message.id === id) &&
      copies.some((read) => read.message.id === resent) &&
      users.length === 1 &&
      users[0]?.message?.tag === resent &&
      !userMessages(host.file).some((entry) => entry.message?.tag === id),
    `Send again did not make one new id and one tagged user message: ${JSON.stringify({ copies, users })}`
  );
  expect(
    resentRequests.length === 1 &&
      JSON.stringify(resentRequests[0]?.input).includes(body) &&
      mainModelPosts(final.requests).filter((post) => JSON.stringify(post.input).includes(body))
        .length === 1 &&
      !JSON.stringify(final.state.queuedMessages ?? {}).includes(body),
    "Send again did not make exactly one main model request containing the unique body"
  );
  assertPrivateEntriesExcluded(modelPosts(proof));
  note(
    `stream witnessed for ${press.clickedAt - witnessedAt} ms; ${id} withdrawn by ${turn.id}; unrelated request ${next[0]?.id} excluded it; Send again ${resent} ran once`
  );
}

async function queueControl(proof: Proof): Promise<void> {
  try {
    await queuedSend(proof, true);
  } catch (error) {
    if (!(error instanceof QueueLeak)) throw error;
    await Bun.write(
      `${proof.rig.evidence}/checks/queue-control-expected-failure.json`,
      JSON.stringify(
        { assertion: error.message, control: "host withdrawal invocation removed" },
        null,
        2
      )
    );
    note(`EXPECTED FAILURE: ${error.message}`);
    return;
  }
  fail("the queue control passed the positive withdrawal assertions");
}

async function baseNegative(proof: Proof): Promise<void> {
  const host = await proof.startOmp("base", proof.rig.basePlugin);
  const turn = await proof.startTurn(host, "sleep on the base plugin", false);
  await proof.page.getByText(/does not report its turns/).waitFor();
  await sawNoStop(proof.page);
  expect(
    !(await host.omp.state()).isSettled,
    "the base turn was not running during the Stop check"
  );
  const result = await finished(host, turn.after, "stop", 80_000);
  expect(
    text(result.entry.message?.content) === "The sleep tool finished.",
    "the base turn did not finish the tool and answer normally"
  );
  note(
    "base control fails at step 2: no Stop and the no-turn-report notice while bash runs; session file ends stop, not aborted"
  );
}

async function idleStop(proof: Proof): Promise<void> {
  const host = await proof.head();
  await proof.live(host.id);
  await waitForPresence(proof.page, "Live");
  await idle(host);
  const before = existsSync(host.file) ? readFileSync(host.file, "utf8") : null;
  const turn = crypto.randomUUID();
  await proof.stoppedByRoute(
    {
      caller_kind: "person",
      outcome: "nothing_to_stop",
      person: "alice",
      session_id: host.id,
      session_plugin: OMP_PLUGIN,
      turn_id: turn,
    },
    alice
  );
  const after = existsSync(host.file) ? readFileSync(host.file, "utf8") : null;
  expect(after === before, "Stop while idle changed the session file");
  note(`idle session file unchanged (${entries(host.file).length} entries)`);
}

async function endedTurn(proof: Proof): Promise<void> {
  if (!proof.firstStop) await stopRunning(proof);
  const host = await proof.head();
  const previous = proof.firstStop ?? fail("The first Stop has no evidence");
  const current = await proof.startTurn(host, "stream on a new turn after the old one ended");
  expect(current.id !== previous.turn, "the host reused the ended turn id");
  await proof.stoppedByRoute(
    {
      caller_kind: "person",
      outcome: "nothing_to_stop",
      person: "alice",
      session_id: host.id,
      session_plugin: OMP_PLUGIN,
      turn_id: previous.turn,
    },
    alice
  );
  expect(!(await host.omp.state()).isSettled, "the new turn stopped when the ended turn was named");
  const done = await finished(host, current.after, "stop", 80_000);
  expect(
    text(done.entry.message?.content).includes("Stream finished."),
    "the new turn did not finish its stream"
  );
  note(`new turn ${current.id} ran to its own normal end`);
}

async function pressAsEnds(proof: Proof): Promise<void> {
  const [first] = await proof.sessions();
  const page = proof.page;
  await proof.live(first.id);
  const turn = crypto.randomUUID();
  await first.turn({ running: true, stoppable: true, turnId: turn });
  await page.getByRole("button", { exact: true, name: "Stop" }).waitFor();
  await first.turn({ running: false, stoppable: true }, false);
  first.interrupt = () => ({ outcome: "nothing_to_stop", v });
  const press = await proof.clickStop({
    caller_kind: "person",
    outcome: "nothing_to_stop",
    person: "alice",
    session_id: first.id,
    session_plugin: STAND_IN_PLUGIN,
    turn_id: turn,
  });
  await press.result;
  await page.getByText(NOTHING, { exact: true }).waitFor();
  note(
    `${first.id}/${turn} ended without publishing an end frame; the stale button said ${NOTHING}`
  );
}

async function cannotStop(proof: Proof): Promise<void> {
  const [first, silent] = await proof.sessions();
  const page = proof.page;
  const turn = crypto.randomUUID();
  await proof.live(first.id);
  first.interrupt = () => ({ outcome: "cannot_stop", reason: UNSUPPORTED, v });
  await first.turn({ reason: UNSUPPORTED, running: true, stoppable: false, turnId: turn });
  await page.getByText(UNSUPPORTED, { exact: true }).waitFor();
  await sawNoStop(page);
  const reply = await proof.stopRequest(first.id, turn, alice);
  expect(
    reply.status === 200 &&
      reply.body.outcome === "cannot_stop" &&
      reply.body.reason === UNSUPPORTED &&
      reply.body.turn_id === turn,
    `the non-stoppable session answered ${reply.status}: ${JSON.stringify(reply.body)}`
  );
  proof.stopLogs.push({
    caller_kind: "person",
    outcome: "cannot_stop",
    person: "alice",
    session_id: first.id,
    session_plugin: STAND_IN_PLUGIN,
    turn_id: turn,
  });
  await proof.withoutControlObserver(async () => {
    await proof.live(silent.id);
    await waitForPresence(page, "Not answering");
    await sawNoStop(page);
  });
  note(
    `non-stoppable turn ${turn}: reason and no Stop; silent session ${silent.id}: no NATS control subscriber, Not answering and no Stop`
  );
}

async function whoMayStop(proof: Proof): Promise<void> {
  const host = await proof.head();
  const turn = await proof.startTurn(host, "stream while testing Stop credentials");
  const from = proof.interrupts.length;
  const shared = readFileSync(proof.rig.dispatchTokenFile, "utf8").trim();
  const refused = [
    ["no credential", host.id, {}, 401, "NO_IDENTITY"],
    ["shared bearer", host.id, { Authorization: `Bearer ${shared}` }, 403, "OAUTH_SCOPE_REQUIRED"],
    ["non-UUID", "not-a-uuid", alice, 400, "SESSION_ID_INPUT"],
  ] as const;
  for (const [label, id, headers, status, code] of refused) {
    const reply = await proof.stopRequest(id, turn.id, headers);
    expect(
      reply.status === status && reply.body.code === code,
      `${label}: wanted ${status} ${code}, got ${reply.status} ${reply.body.code}`
    );
    await proof.nc.flush();
    expect(
      proof.interrupts.length === from,
      `${label}: the refusal published on agentstream.*.control`
    );
    expect(
      !(await host.omp.state()).isSettled &&
        !entries(host.file)
          .slice(turn.after)
          .some((entry) => entry.message?.stopReason === "aborted"),
      `${label}: the host or session file already reports the turn ended`
    );
    note(`${label}: ${status} ${code}, zero interrupts published, session file has no abort`);
  }
  await proof.stoppedByRoute(
    {
      caller_kind: "person",
      outcome: "stopped",
      person: "bob",
      session_id: host.id,
      session_plugin: OMP_PLUGIN,
      turn_id: turn.id,
      withdrawn_recorded: 0,
    },
    bob
  );
  await finished(host, turn.after, "aborted", STOP_LIMIT_MS);
  await idle(host);
  await proof.nc.flush();
  expect(
    proof.interrupts.length === from + 1 && proof.interrupts[from]?.turn === turn.id,
    "the subscriber did not see exactly Bob's interrupt after the refusals"
  );
  const mint = await fetch(`${proof.rig.dispatchUrl}/api/v1/me/agent-tokens`, {
    body: JSON.stringify({ name: "Live Stop person fixture" }),
    headers: { ...alice, "Content-Type": "application/json" },
    method: "POST",
    signal: AbortSignal.timeout(15_000),
  });
  expect(mint.status === 201, `the personal token mint answered ${mint.status}`);
  const personal: { scopes?: string[]; token?: string } = await mint.json();
  expect(
    personal.scopes?.includes("person") === true && typeof personal.token === "string",
    "the personal token response had no token holding the person scope"
  );
  const next = await proof.startTurn(host, "stream while a personal agent token stops the turn");
  await proof.stoppedByRoute(
    {
      caller_kind: "agent",
      outcome: "stopped",
      person: "alice",
      session_id: host.id,
      session_plugin: OMP_PLUGIN,
      turn_id: next.id,
      withdrawn_recorded: 0,
    },
    { Authorization: `Bearer ${personal.token}` }
  );
  await finished(host, next.after, "aborted", STOP_LIMIT_MS);
  await idle(host);
  await proof.nc.flush();
  expect(
    proof.interrupts.length === from + 2 && proof.interrupts[from + 1]?.turn === next.id,
    "the subscriber did not see exactly the personal token's interrupt on the second turn"
  );
}

async function sentTo(page: Page, fixture: StandIn, body: string) {
  const before = new Set((await fixture.stored()).map((message) => message.id));
  const response = messageResponse(page, fixture.id);
  void response.catch(() => undefined);
  await send(page, body);
  const saved = await response;
  expect(
    saved.status() === 201,
    `Send to ${fixture.id} answered ${saved.status()}: ${await saved.text()}`
  );
  return until(`NATS to store ${body} for ${fixture.id}`, UI_MS, async () =>
    (await fixture.stored()).find((message) => message.body === body && !before.has(message.id))
  );
}

async function withdraw(
  proof: Proof,
  first: StandIn,
  ids: string[],
  count: number,
  skipped: number
): Promise<void> {
  const turn = crypto.randomUUID();
  first.interrupt = (asked) => {
    if (asked !== turn) return { outcome: "nothing_to_stop", v };
    // Publish the idle frame before the request handler returns its answer to Dispatch.
    void first.turn({ running: false, stoppable: true });
    return { outcome: "stopped", v, withdrawn: ids };
  };
  await first.turn({ running: true, stoppable: true, turnId: turn });
  const press = await proof.clickStop({
    caller_kind: "person",
    outcome: "stopped",
    person: "alice",
    session_id: first.id,
    session_plugin: STAND_IN_PLUGIN,
    turn_id: turn,
    withdrawn_recorded: count,
    withdrawn_skipped: skipped,
  });
  const answer = await press.result;
  expect(
    JSON.stringify(answer.withdrawn) === JSON.stringify(ids.slice(0, count)),
    `Stop did not return exactly the ids belonging to ${first.id}: ${JSON.stringify(answer.withdrawn)}`
  );
  await proof.page.getByText(STOPPED, { exact: true }).waitFor();
}

async function marks(page: Page, bodies: readonly string[]): Promise<void> {
  for (const body of bodies) {
    const row = page
      .locator('[data-testid="agent-message-user"], [data-testid="agent-message-other"]')
      .filter({ hasText: body });
    await row.getByText("Not run", { exact: true }).waitFor();
    await row.getByRole("button", { exact: true, name: "Send again" }).waitFor();
  }
}

async function withdrawnRead(
  proof: Proof,
  session: string,
  id: string,
  marked: boolean
): Promise<void> {
  const { message } = await proof.message(id);
  const attempt = message.deliveries.find((row) => row.session_id === session);
  expect(
    attempt !== undefined && attempt.state === "sent",
    `message ${id} has no sent receipt for ${session}`
  );
  const at = attempt?.withdrawn_at;
  expect(
    marked
      ? typeof at === "string" && Number.isFinite(Date.parse(at))
      : attempt !== undefined && !Object.hasOwn(attempt, "withdrawn_at"),
    `message ${id}, attempt ${attempt?.attempt}: unexpected withdrawn_at ${at}`
  );
  note(
    `GET message ${id}: attempt ${attempt?.attempt} to ${session}, withdrawn_at ${at ?? "omitted"}`
  );
}

async function oldCli(proof: Proof, session: string, id: string, body: string): Promise<void> {
  await withdrawnRead(proof, session, id, true);
  const cli = Bun.spawn([`${proof.rig.releasedPlugin}/bin/dispatch`, "read", "--message", id], {
    cwd: proof.rig.sessionCwd,
    env: {
      DISPATCH_HOST: "omp",
      DISPATCH_SESSION_ID: session,
      DISPATCH_TOKEN_FILE: proof.rig.dispatchTokenFile,
      DISPATCH_URL: proof.rig.dispatchUrl,
      HOME: proof.rig.home,
      PATH: process.env.PATH ?? "/usr/bin:/bin",
      TMPDIR: proof.rig.tmp,
    },
    stderr: "pipe",
    stdout: "pipe",
  });
  const timer = setTimeout(() => cli.kill(), UI_MS);
  try {
    const [status, stdout, stderr] = await Promise.all([
      cli.exited,
      new Response(cli.stdout).text(),
      new Response(cli.stderr).text(),
    ]);
    await Bun.write(`${proof.rig.evidence}/logs/old-dispatch-cli.log`, `${stdout}\n${stderr}`);
    expect(
      status === 0 && stdout.includes(body),
      `released dispatch read --message ${id} exited ${status} or did not print the recorded body`
    );
    note(
      `released dispatch read --message ${id} answered the stored body; GET independently read its withdrawal`
    );
  } finally {
    clearTimeout(timer);
  }
}

async function withdrawalCheck(proof: Proof, runOldCli = true): Promise<void> {
  const [first, second] = await proof.sessions();
  const page = proof.page;
  await proof.live(first.id);
  const one = await sentTo(page, first, PAIR[0]);
  const two = await sentTo(page, first, PAIR[1]);
  await proof.live(second.id);
  const other = await sentTo(page, second, "A different session's fixture");
  expect(
    new Set([one.id, two.id, other.id]).size === 3,
    "NATS did not store three distinct Dispatch messages"
  );
  note(
    `NATS stored ${one.id}, ${two.id} for ${first.id}; ${other.id} for ${second.id} (seq ${one.sequence}, ${two.sequence}, ${other.sequence})`
  );
  await proof.live(first.id);
  await withdraw(proof, first, [one.id, two.id, other.id], 2, 1);
  await marks(page, PAIR);
  await page.reload({ waitUntil: "domcontentloaded" });
  await marks(page, PAIR);
  const secondPerson = await proof.newPage("bob", bob);
  await proof.live(first.id, secondPerson);
  await marks(secondPerson, PAIR);
  await secondPerson.screenshot({ path: `${proof.rig.evidence}/checks/withdrawn-bob.png` });
  await withdrawnRead(proof, first.id, two.id, true);
  await withdrawnRead(proof, second.id, other.id, false);
  if (runOldCli) await oldCli(proof, first.id, one.id, PAIR[0]);
  else await withdrawnRead(proof, first.id, one.id, true);
  const row = page.getByTestId("agent-message-user").filter({ hasText: PAIR[0] });
  const response = messageResponse(page, first.id);
  void response.catch(() => undefined);
  await row.getByRole("button", { exact: true, name: "Send again" }).click();
  const sent = await response;
  expect(sent.status() === 201, `Send again answered ${sent.status()}: ${await sent.text()}`);
  const resent = await newMessage(proof.services, first.id, PAIR[0], new Set([one.id]));
  const stored = await until("the resent body to reach NATS as a new message", UI_MS, async () => {
    const copies = (await first.stored()).filter((message) => message.body === PAIR[0]);
    return copies.some((message) => message.id === resent.message.id) ? copies : undefined;
  });
  expect(
    stored.length === 2 && stored[0]?.id === one.id && stored[1]?.id === resent.message.id,
    `expected original and one new NATS copy, got ${JSON.stringify(stored)}`
  );
  note(
    `alice after reload and bob saw both marks and Send again; ${one.id} → ${resent.message.id}, one new NATS copy`
  );
  proof.withdrawalProved = true;
}

async function releasedNegative(proof: Proof): Promise<void> {
  const host = await proof.startOmp("released", proof.rig.releasedPlugin);
  const turn = await proof.startTurn(host, "stream on the released plugin", false);
  const controlID = crypto.randomUUID();
  const from = performance.now();
  const reply = await proof.stopRequest(host.id, controlID, alice);
  const elapsed = Math.round(performance.now() - from);
  expect(
    reply.status === 409 && reply.body.code === "AGENT_NO_ANSWER",
    `the released session answered ${reply.status} ${reply.body.code}, want 409 AGENT_NO_ANSWER`
  );
  expect(
    elapsed >= AGENT_STREAM_INTERRUPT_ANSWER_MS - 50 &&
      elapsed < AGENT_STREAM_INTERRUPT_ANSWER_MS + 2_000,
    `the released plugin's no-answer took ${elapsed} ms, want the five-second deadline`
  );
  proof.stopLogs.push({
    caller_kind: "person",
    cause: "timeout",
    outcome: "no_answer",
    person: "alice",
    session_id: host.id,
    session_plugin: OMP_PLUGIN,
    turn_id: controlID,
  });
  expect(!(await host.omp.state()).isSettled, "the released plugin's turn ended on interrupt");
  await finished(host, turn.after, "stop", 80_000);
  const answer = await proof.nc.request(
    agentStreamControlSubject(host.id),
    codec.encode(JSON.stringify({ type: "replay", v })),
    { timeout: 5_000 }
  );
  const replay: AgentStreamReplay = JSON.parse(codec.decode(answer.data));
  expect(
    replay.session_id === host.id &&
      replay.v === v &&
      replay.frames.some(
        (frame) =>
          frame.kind === "message" &&
          frame.message.parts.some(
            (part) => part.type === "text" && part.text.includes("Stream finished.")
          )
      ),
    "the released plugin did not replay the turn after the unanswered Stop"
  );
  note(
    `409 AGENT_NO_ANSWER after ${elapsed} ms; original stream finished and later replay answered with its text`
  );
}

async function sameTurns(head: Page, older: Page): Promise<void> {
  const read = (page: Page) =>
    page
      .getByTestId("agent-thread")
      .locator(
        '[data-testid="agent-message-user"], [data-testid="agent-message-other"], [data-testid="agent-message-assistant"]'
      )
      .evaluateAll((rows) =>
        rows.map((row) => {
          const copy = row.cloneNode(true) as HTMLElement;
          for (const button of copy.querySelectorAll("button")) {
            if (button.textContent?.trim() === "Send again") button.parentElement?.remove();
          }
          for (const field of copy.querySelectorAll(
            '[data-testid="agent-message-model"], [data-testid="agent-message-running"]'
          ))
            field.remove();
          return copy.textContent?.trim();
        })
      );
  let current: unknown;
  let old: unknown;
  await until(
    "the new and old SPA to render the same conversation text without marks",
    UI_MS,
    async () => {
      [current, old] = await Promise.all([read(head), read(older)]);
      return Array.isArray(current) &&
        current.length > 0 &&
        JSON.stringify(current) === JSON.stringify(old)
        ? true
        : undefined;
    },
    () => JSON.stringify({ current, old })
  );
}

async function oldPage(proof: Proof): Promise<void> {
  const head = proof.page;
  const older = await proof.newPage("old-spa", alice);
  const errors: string[] = [];
  const wire: string[] = [];
  older.on("pageerror", (error) => errors.push(error.message));
  older.on("console", (message) => {
    if (message.type() === "error") errors.push(message.text());
  });
  older.on("websocket", (socket) =>
    socket.on("framereceived", ({ payload }) => wire.push(String(payload)))
  );
  const host = await proof.startOmp("old-page-head", proof.rig.plugin);
  await proof.live(host.id, older, proof.rig.oldDispatchUrl);
  const turn = await proof.startTurn(host, "stream with the old dashboard open");
  await older.getByText(STREAM_TEXT, { exact: false }).waitFor();
  await sawNoStop(older);
  await until("the old tab to receive the running turn frame", UI_MS, () =>
    wire.some((frame) => frame.includes('"kind":"turn"') && frame.includes(turn.id))
      ? true
      : undefined
  );
  const press = await proof.clickStop({
    caller_kind: "person",
    outcome: "stopped",
    person: "alice",
    session_id: host.id,
    session_plugin: OMP_PLUGIN,
    turn_id: turn.id,
    withdrawn_recorded: 0,
  });
  await press.result;
  await idle(host);
  await sameTurns(head, older);
  await sawNoStop(older);

  const [first] = await proof.sessions();
  wire.length = 0;
  await proof.live(first.id, older, proof.rig.oldDispatchUrl);
  await proof.live(first.id);
  await until("the old tab's event subscription to start", UI_MS, () =>
    wire.some((frame) => frame.includes('"type":"events_start"')) ? true : undefined
  );
  const banner = older.getByText(/A new version is available.*Reload/);
  expect((await banner.count()) === 0, "the old tab already offered to reload before a withdrawal");
  const body = "Queued message on the older dashboard";
  const message = await sentTo(head, first, body);
  await older.getByText(body, { exact: true }).waitFor();
  await withdraw(proof, first, [message.id], 1, 0);
  await withdrawnRead(proof, first.id, message.id, true);
  await marks(head, [body]);
  await until("message.withdrawn to reach the old tab", UI_MS, () =>
    wire.some((frame) => frame.includes('"type":"message.withdrawn"') && frame.includes(message.id))
      ? true
      : undefined
  );
  await banner.waitFor();
  await first.say("This turn appears after the update banner.");
  await older.getByText("This turn appears after the update banner.", { exact: true }).waitFor();
  await sameTurns(head, older);
  await older.getByTestId("agent-composer").getByRole("textbox").waitFor();
  await sawNoStop(older);
  expect(
    (await older.getByRole("button", { exact: true, name: "Send again" }).count()) === 0,
    "the old SPA knew Send again"
  );
  expect(
    (await older.getByText("Not run", { exact: true }).count()) === 0,
    "the old SPA drew a withdrawal mark"
  );
  expect(errors.length === 0, `the old SPA logged page errors: ${errors.join("; ")}`);
  await older.screenshot({ path: `${proof.rig.evidence}/checks/old-spa-update-banner.png` });
  note(
    `old SPA received turn ${turn.id} and message.withdrawn for ${message.id}; same conversation text without Stop or marks, normal reload banner, no page errors`
  );
}

function routeStopLines(proof: Proof): string[] {
  return ["dispatch", "old_dispatch", "no_responder_dispatch"].flatMap((name) => {
    const file = `${proof.rig.evidence}/logs/${name}.log`;
    return existsSync(file)
      ? readFileSync(file, "utf8")
          .split("\n")
          .filter((line) => line.includes('msg="dispatch: agent stop"'))
      : [];
  });
}

function stopLogFields(line: string): Record<string, string> {
  return Object.fromEntries(
    Array.from(line.matchAll(/(?:^| )([a-z_]+)=("(?:[^"\\]|\\.)*"|\S+)/g), ([, key, value]) => [
      key,
      value?.startsWith('"') ? JSON.parse(value) : value,
    ])
  );
}

async function noResponderPage(proof: Proof, control = false): Promise<void> {
  const label = control ? "no-responder-control" : "no-responder";
  const page = control ? await proof.newPage(label, alice) : proof.page;
  const origin = control ? proof.rig.noResponderDispatchUrl : proof.rig.dispatchUrl;
  expect(origin !== "", "the Stop SPA without the no-answer cause was not built");
  const host = await proof.startOmp(label, proof.rig.plugin);
  const turn = await proof.startTurn(host, `stream for ${label}`, true, page, origin);
  await page.getByRole("button", { exact: true, name: "Stop" }).waitFor();
  await page.screenshot({ path: `${proof.rig.evidence}/checks/${label}-before-kill.png` });
  await proof.withoutControlObserver(async () => {
    const killedAt = Date.now();
    const status = await host.omp.killAndWait();
    const exitedAt = Date.now();
    await proof.nc.flush();
    const row: StopLog = {
      caller_kind: "person",
      cause: "no_responder",
      outcome: "no_answer",
      person: "alice",
      session_id: host.id,
      session_plugin: OMP_PLUGIN,
      turn_id: turn.id,
    };
    // This is an intentionally unobserved press, not an invented NATS delivery.
    proof.unobservedStops.add(row);
    const press = await proof.clickStop(row, page);
    await press.result;
    const outcome = await until("the no-answer page outcome", UI_MS, async () => {
      const result = await page.getByTestId("agent-stop-outcome").textContent();
      return result === NO_RESPONDER || result?.includes("The turn may still stop")
        ? result
        : undefined;
    });
    const line = await until("the matching no_responder route log", UI_MS, () =>
      routeStopLines(proof).find((line) => {
        const fields = stopLogFields(line);
        return (
          fields.session_id === host.id &&
          fields.turn_id === turn.id &&
          fields.outcome === "no_answer" &&
          fields.cause === "no_responder"
        );
      })
    );
    await Bun.write(`${proof.rig.evidence}/checks/${label}-stop.log`, `${line}\n`);
    await Bun.write(
      `${proof.rig.evidence}/checks/${label}-page.json`,
      JSON.stringify(
        {
          clickedAt: press.clickedAt,
          exitedAt,
          exitStatus: status,
          killedAt,
          origin,
          outcome,
          pid: host.omp.pid,
          session: host.id,
          signal: "SIGKILL",
          turn: turn.id,
        },
        null,
        2
      )
    );
    await page.screenshot({ path: `${proof.rig.evidence}/checks/${label}-outcome.png` });
    if (outcome.includes("The turn may still stop")) {
      throw new NoResponderWarning("no_responder page warned: The turn may still stop");
    }
    expect(outcome === NO_RESPONDER, `wrong no_responder page text: ${outcome}`);
    expect(
      (await page.getByText(/The turn may still stop/).count()) === 0,
      "the no_responder page retained a late-stop warning"
    );
    note(
      `SIGKILL pid ${host.omp.pid}, exit ${status} awaited before press; ${host.id}/${turn.id}: 409 AGENT_NO_ANSWER cause=no_responder; ${outcome}`
    );
  });
}

async function noResponderControl(proof: Proof): Promise<void> {
  try {
    await noResponderPage(proof, true);
  } catch (error) {
    if (!(error instanceof NoResponderWarning)) throw error;
    await Bun.write(
      `${proof.rig.evidence}/checks/no-responder-control-expected-failure.json`,
      JSON.stringify(
        { assertion: error.message, control: "Stop SPA without the no-answer cause" },
        null,
        2
      )
    );
    note(`EXPECTED FAILURE: ${error.message}`);
    return;
  }
  fail("the Stop SPA without the no-answer cause passed the positive no-warning assertion");
}

async function logLines(proof: Proof): Promise<void> {
  if (!proof.firstStop) await stopRunning(proof);
  if (!proof.withdrawalProved) await withdrawalCheck(proof, false);
  const count = proof.stopLogs.length;
  const lines = await until(`${count} stop log lines`, UI_MS, () => {
    const matching = routeStopLines(proof);
    return matching.length >= count ? matching : undefined;
  });
  expect(
    lines.length === count,
    `got ${lines.length} stop lines for ${count} admitted Stop requests`
  );
  const rows = lines.map(stopLogFields);
  // Explicit expectations from the HTTP replies, matched independently to the actual bus sends.
  await proof.nc.flush();
  const observedStops = proof.stopLogs.filter((row) => !proof.unobservedStops.has(row));
  expect(
    [...proof.unobservedStops].every(
      (row) =>
        proof.stopLogs.includes(row) &&
        row.outcome === "no_answer" &&
        row.cause === "no_responder" &&
        !proof.interrupts.some(
          (seen) => seen.session === row.session_id && seen.turn === row.turn_id
        )
    ),
    "an intentionally unobserved press was not a genuine no_responder reply, or reached the observer"
  );
  expect(
    proof.interrupts.length === observedStops.length,
    `got ${proof.interrupts.length} interrupts for ${observedStops.length} observed Stop requests (${proof.unobservedStops.size} intentionally unobserved)`
  );
  for (const [index, row] of observedStops.entries()) {
    const interrupt = proof.interrupts[index];
    expect(
      interrupt?.session === row.session_id && interrupt.turn === row.turn_id,
      `the bus did not carry the Stop for ${row.session_id}/${row.turn_id}`
    );
  }
  await Bun.write(
    `${proof.rig.evidence}/unobserved-stop-presses.json`,
    JSON.stringify([...proof.unobservedStops], null, 2)
  );
  const remaining = [...rows];
  for (const row of proof.stopLogs) {
    const i = remaining.findIndex(
      (observed) =>
        observed.session_id === row.session_id &&
        observed.turn_id === row.turn_id &&
        observed.outcome === row.outcome &&
        observed.person === row.person
    );
    expect(i >= 0, `no stop line for ${JSON.stringify(row)}`);
    const [observed] = remaining.splice(i, 1);
    for (const [key, expected] of Object.entries({
      withdrawn_recorded: 0,
      withdrawn_skipped: 0,
      ...row,
    })) {
      expect(
        observed?.[key] === String(expected),
        `wrong ${key} in the stop line for ${row.session_id}/${row.turn_id}: ${observed?.[key]}`
      );
    }
    expect(
      observed?.level === "INFO" &&
        observed.acting_session === "" &&
        Boolean(observed.session_plugin_version) &&
        ["withdrawn_recorded", "withdrawn_skipped", "elapsed_ms"].every((field) =>
          /^\d+$/.test(observed[field] ?? "")
        ),
      `incomplete stop log fields: ${JSON.stringify(observed)}`
    );
    expect(
      observed?.record_error === undefined &&
        observed?.session_plugin_error === undefined &&
        observed?.cause === row.cause,
      `unexpected stop log error fields: ${JSON.stringify(observed)}`
    );
  }
  await Bun.write(`${proof.rig.evidence}/stop-lines.log`, `${lines.join("\n")}\n`);
  for (const line of lines) note(line);
}

const CLAUDE_PLUGIN = "@sjawhar/claude-envoy";
const CLAUDE_MS = 120_000;
const CAPTURE_MS = 5 * 60_000;

// Haiku refused script Sends in runs of these compatibility comparisons.
// These prove the page's refusal of Stop, so they ask for neither a script nor a token.
const CLAUDE_UNSUPPORTED_PROMPT =
  "Write a numbered list from 1 to 150. On each line, give the number and one plain sentence about a different everyday object. Use no tools.";

let claudeTokenSequence = 0;
function claudeToken(prefix: string): string {
  return `${prefix}_${process.pid}_${++claudeTokenSequence}`;
}

function claudeInputs(proof: Proof): ClaudeInputs {
  return (
    proof.rig.claude ?? fail("Select a Claude check in LIVE_STOP_ONLY to prepare its real builds")
  );
}

async function claudeHost(
  proof: Proof,
  kind: ClaudeKind,
  label: string,
  plugin = claudeInputs(proof).plugin,
  bridge = claudeInputs(proof).headBridge
): Promise<ClaudeHost> {
  const host = new ClaudeHost(proof.rig, claudeInputs(proof), kind, label);
  proof.claudes.push(host);
  await host.start(proof.services, plugin, bridge);
  await proof.live(host.id);
  await waitForPresence(proof.page, "Live");
  note(`${label}: real Claude ${host.pid}, session ${host.id}, evidence ${host.evidence}`);
  return host;
}

async function claudeSend(proof: Proof, host: ClaudeHost, literal: string): Promise<StoredMessage> {
  const before = new Set((await proof.services.thread(host.id)).map(({ message }) => message.id));
  const response = messageResponse(proof.page, host.id);
  void response.catch(() => undefined);
  await send(proof.page, literal);
  const saved = await response;
  expect(saved.status() === 201, `The real Claude Send answered ${saved.status()}`);
  const read = await newMessage(proof.services, host.id, literal, before);
  recordClaude(host, "send", { id: read.message.id, literal });
  return read.message;
}

function recordClaude(host: ClaudeHost, kind: string, value: object): void {
  appendFileSync(
    `${host.evidence}/verdicts.jsonl`,
    `${JSON.stringify({ at: Date.now(), kind, ...value })}\n`
  );
}

async function claudeIdle(proof: Proof, host: ClaudeHost, after: number): Promise<void> {
  await until("the actual Claude idle turn frame", CLAUDE_MS, () =>
    proof.frames
      .get(host.id)
      ?.slice(after)
      .some((frame) => !frame.running)
      ? true
      : undefined
  );
}

async function claudeAck(proof: Proof, host: ClaudeHost, id: string): Promise<void> {
  const delivery = await until(
    "the message's real relay delivery and acknowledgement",
    UI_MS,
    () => {
      const delivery = proof.deliveries.find(
        (row) => row.session === host.id && row.data.includes(id)
      );
      return delivery &&
        proof.acknowledgements.some((ack) => ack.subject === delivery.reply && ack.data === "done")
        ? delivery
        : undefined;
    }
  );
  const stored = await proof.message(id);
  expect(
    stored.message.deliveries.some(
      (row) => row.session_id === host.id && row.accepted_as === "user_turn" && row.state === "sent"
    ),
    "The literal Send has no matching accepted receipt"
  );
  recordClaude(host, "acknowledged", { id, delivery, stored });
}

async function claudeAnswer(
  proof: Proof,
  host: ClaudeHost,
  sent: StoredMessage,
  token: string,
  native: number,
  events: number
): Promise<string> {
  const answer = await host.answered(sent.body, token, native, events);
  const shown = proof.page.getByTestId("agent-message-assistant").filter({ hasText: token }).last();
  await shown.getByText(token, { exact: false }).last().waitFor();
  await shown.getByTestId("agent-message-running").waitFor({ state: "hidden" });
  recordClaude(host, "native-answer", {
    sent: sent.id,
    token,
    ...answer,
    page: {
      message: await shown.getAttribute("data-message-id"),
      text: await shown.innerText(),
    },
    identity: host.identity(),
  });
  return answer.reply;
}

async function claudeReply(
  proof: Proof,
  host: ClaudeHost,
  prompt: string,
  requireNote?: boolean,
  stop?: ClaudeStopBoundary
): Promise<void> {
  const token = claudeToken("REPLY");
  const literal = `${prompt}\nInclude the token ${token} in your answer.`;
  const native = host.rows().length;
  const events = host.events.length;
  const from = proof.frames.get(host.id)?.length ?? 0;
  const requests = host.requests.length;
  const sent = await claudeSend(proof, host, literal);
  if (host.kind === "tmux" && requireNote !== undefined) await host.attributed(sent.id, literal);
  const reply = await claudeAnswer(proof, host, sent, token, native, events);
  await claudeIdle(proof, host, from);
  await claudeAck(proof, host, sent.id);
  if (requireNote !== undefined) {
    const boundary = stop ?? fail("The next model request check has no Stop boundary");
    const selected = await until(
      "the first conversation model request of the next Send",
      CLAUDE_MS,
      () => {
        const index = host.requests.findIndex(
          (request, index) => index >= requests && modelRequestUserTexts(request).includes(literal)
        );
        const request = host.requests[index];
        return request ? { index, request } : undefined;
      }
    );
    const firstConversationIndex = host.firstConversationRequestIndex(boundary.requests);
    recordClaude(host, "first-next-request", {
      sent: sent.id,
      stop: boundary,
      beforeSend: requests,
      index: selected.index,
      request: selected.request,
      firstConversationIndex,
      skippedRequests: host.requests
        .slice(boundary.requests, selected.index)
        .map((request, index) => ({ index: boundary.requests + index, request })),
      requireNote,
    });
    expect(
      selected.index === firstConversationIndex,
      "The selected next Send request is not the first conversation model request after Stop"
    );
    const body = JSON.stringify(selected.request.body.messages);
    expect(
      body.includes("The person withdrew") === requireNote,
      requireNote
        ? "The first next model request lacks the withdrawal note"
        : "The note-only control still sent the withdrawal note"
    );
  }
  recordClaude(host, "same-process-reply", {
    sent: sent.id,
    literal,
    token,
    reply,
    identity: host.identity(),
  });
}

interface ClaudeTurn {
  id: string;
  events: number;
  frames: number;
  rows: number;
  startedAt: number;
  frameAt: number;
  early: boolean;
  sent: Promise<StoredMessage>;
}

async function claudeStart(
  proof: Proof,
  host: ClaudeHost,
  name: string,
  early = false,
  replyToken?: string
): Promise<ClaudeTurn> {
  const frames = proof.frames.get(host.id)?.length ?? 0;
  const events = host.events.length;
  const rows = host.rows().length;
  const running = Promise.withResolvers<{ id: string; frameAt: number }>();
  const subscription = proof.nc.subscribe(agentStreamFramesSubject(host.id), {
    callback: (error, message) => {
      if (error) {
        running.reject(error);
        return;
      }
      const frame: unknown = JSON.parse(codec.decode(message.data));
      if (isAgentStreamTurnFrame(frame) && frame.running && frame.stoppable) {
        running.resolve({ id: frame.turnId, frameAt: Date.now() });
      }
    },
  });
  const timeout = setTimeout(
    () => running.reject(new Error("Claude sent no running turn frame")),
    CLAUDE_MS
  );
  await proof.nc.flush();
  const startedAt = Date.now();
  const prompt = host.slowPrompt(name);
  const literal = replyToken
    ? `${prompt}\nInclude the token ${replyToken} in your answer.`
    : prompt;
  const sent = claudeSend(proof, host, literal);
  void sent.catch((error: unknown) => running.reject(error));
  try {
    const frame = await running.promise;
    // The early case does not wait for a stored-thread poll or a model/tool event before Stop.
    if (!early) {
      await sent;
      await host.toolStarted(name);
    }
    return { ...frame, events, frames, rows, startedAt, early, sent };
  } finally {
    clearTimeout(timeout);
    subscription.unsubscribe();
  }
}

interface ClaudeStopBoundary {
  clickedAt: number;
  requests: number;
}

async function claudeStop(
  proof: Proof,
  host: ClaudeHost,
  turn: ClaudeTurn,
  messages: StoredMessage[]
): Promise<ClaudeStopBoundary> {
  const press = await proof.clickStop({
    caller_kind: "person",
    outcome: "stopped",
    person: "alice",
    session_id: host.id,
    session_plugin: CLAUDE_PLUGIN,
    turn_id: turn.id,
    withdrawn_recorded: messages.length,
  });
  const firstAfterClick = host.requests.findIndex((request) => request.at >= press.clickedAt);
  const boundary = {
    clickedAt: press.clickedAt,
    requests: firstAfterClick < 0 ? host.requests.length : firstAfterClick,
  };
  const endedAt = await host.aborted(turn.id, turn.events, turn.startedAt);
  const elapsed = endedAt - press.clickedAt;
  expect(elapsed >= 0 && elapsed <= STOP_LIMIT_MS, `Claude's real aborted end took ${elapsed} ms`);
  const answer = await press.result;
  await turn.sent;
  const ids = messages.map((message) => message.id).sort();
  expect(
    JSON.stringify([...(answer.withdrawn ?? [])].sort()) === JSON.stringify(ids),
    "The browser Stop returned different Dispatch withdrawal IDs"
  );
  await proof.page.getByText(STOPPED, { exact: true }).waitFor();
  await marks(
    proof.page,
    messages.map((message) => message.body)
  );
  for (const message of messages) {
    await withdrawnRead(proof, host.id, message.id, true);
    recordClaude(host, "withdrawn-receipt", await proof.message(message.id));
  }
  await claudeIdle(proof, host, turn.frames);
  if (!turn.early) {
    await until("the stopped native transcript interruption", UI_MS, () =>
      host
        .rows()
        .slice(turn.rows)
        .some((row) => contentText(row.message?.content).includes("[Request interrupted by user"))
        ? true
        : undefined
    );
  }
  recordClaude(host, "stopped", {
    clickedAt: press.clickedAt,
    requests: boundary.requests,
    endedAt,
    elapsed,
    answer,
    ids,
    frameAt: turn.frameAt,
    frameToClickMs: press.clickedAt - turn.frameAt,
    early: turn.early,
  });
  note(`${host.label}: browser Stop ${elapsed} ms, withdrew ${ids.join(", ") || "none"}`);
  return boundary;
}

async function claudeCapture(
  proof: Proof,
  host: ClaudeHost,
  ids: string[],
  clickedAt: number
): Promise<void> {
  recordClaude(host, "observation-start", { clickedAt, until: clickedAt + CAPTURE_MS, ids });
  // This is a deliberate observation window with continuously active bus/mod/model taps.
  // It does not approximate the five-minute requirement with a quiet-period poll.
  const { promise, resolve } = Promise.withResolvers<void>();
  const timer = setTimeout(resolve, Math.max(0, clickedAt + CAPTURE_MS - Date.now()));
  try {
    await promise;
  } finally {
    clearTimeout(timer);
  }
  await proof.nc.flush();
  expect(!proof.nc.isClosed(), "The delivery observer disconnected during the five-minute capture");
  expect(
    !proof.busGaps.some((gap) => gap.at >= clickedAt),
    "The delivery observer lost its connection during the five-minute capture"
  );
  const later = proof.deliveries.filter(
    (row) =>
      row.session === host.id && row.at > clickedAt && ids.some((id) => row.data.includes(id))
  );
  expect(later.length === 0, `A withdrawn message was redelivered: ${JSON.stringify(later)}`);
  recordClaude(host, "observation-end", {
    clickedAt,
    endedAt: Date.now(),
    ids,
    identity: host.identity(),
  });
  note(`${host.label}: five-minute live delivery capture complete (${deliverSubject(host.id)})`);
}

async function claudeCommandAfterStop(proof: Proof): Promise<void> {
  const host = await claudeHost(proof, "tmux", "claude-tmux-command-after-stop");
  try {
    const turn = await claudeStart(proof, host, "command-after-stop");
    const before = host.identity();
    await claudeStop(proof, host, turn, []);
    const events = host.events.length;
    const native = host.rows().length;
    const sent = await claudeSend(proof, host, "/context");
    const command = await until("the recovered command's real echo and stdout", CLAUDE_MS, () => {
      const rows = host.events
        .slice(events)
        .map(({ event }) => event)
        .filter(
          (event): event is Extract<typeof event, { kind: "append" }> =>
            event.kind === "append" && event.door === "command"
        );
      const at = rows.findIndex((row) => {
        const line = claudeEchoedCommandLine(row.message.content);
        return line === "/context";
      });
      const echo = rows[at];
      const stdout = at < 0 ? undefined : rows[at + 1];
      if (!echo || !stdout) return undefined;
      const output = claudeCommandOutput(stdout.message.content);
      const context = host.events
        .slice(events)
        .find(
          ({ event }) =>
            event.kind === "append" &&
            event.door === "prompt" &&
            event.message.isMeta &&
            contentText(event.message.content).startsWith("## Context Usage")
        )?.event;
      if (context?.kind !== "append") return undefined;
      return output?.trim()
        ? {
            echo,
            stdout,
            output,
            context: contentText(context.message.content),
            contextUuid: context.uuid,
          }
        : undefined;
    });
    expect(
      /context usage/iu.test(command.output),
      `The real /context command returned no context report: ${command.output}`
    );
    await until("the command rows in the same native transcript", UI_MS, () => {
      const rows = host.rows().slice(native);
      return [command.echo.uuid, command.stdout.uuid, command.contextUuid].every((uuid) =>
        rows.some((row) => row.uuid === uuid)
      )
        ? true
        : undefined;
    });
    const reply = await sessionReply(proof.services, host.id, sent.id, CLAUDE_MS);
    expect(
      reply === command.context && !reply.includes("printed nothing"),
      `The recovered /context reply differs from its native context report: ${reply}`
    );
    const storedReply = (await proof.services.thread(host.id))
      .find((thread) => thread.message.id === sent.id)
      ?.replies.find((message) => message.author.kind === "session" && message.body === reply);
    if (!storedReply) fail("The native context reply has no stored Dispatch message");
    const model = /^\*\*Model:\*\*\s+([^\n]+)/mu.exec(command.context)?.[1]?.trim();
    if (!model) fail("The native context report names no model");
    const tableRows = command.context
      .split("\n")
      .filter((line) => line.startsWith("|") && !/^[-| :]+$/u.test(line))
      .map((line) =>
        line
          .split("|")
          .slice(1, -1)
          .map((cell) => cell.trim())
      );
    await claudeAck(proof, host, sent.id);
    const answer = await proof.nc.request(
      agentStreamControlSubject(host.id),
      codec.encode(JSON.stringify({ type: "replay", v })),
      { timeout: UI_MS }
    );
    const replay: AgentStreamReplay = JSON.parse(codec.decode(answer.data));
    const echoedLine = claudeEchoedCommandLine(command.echo.message.content);
    expect(
      replay.session_id === host.id &&
        replay.v === v &&
        !replay.frames.some(
          (frame) =>
            frame.kind === "message" &&
            frame.message.role === "user" &&
            frame.message.parts
              .flatMap((part) => (part.type === "text" ? [part.text] : []))
              .join("")
              .trim() === echoedLine
        ),
      "The recovered command echo was duplicated in the live replay"
    );
    for (const reload of [false, true]) {
      if (reload) await proof.page.reload({ waitUntil: "domcontentloaded" });
      const shownReply = proof.page.locator(
        `[data-testid="agent-dispatch-reply"][data-message-id="dispatch:${storedReply.id}"]`
      );
      await shownReply.getByRole("heading", { name: "Context Usage", exact: true }).waitFor();
      expect(
        (await shownReply.innerText()).includes(model),
        "The rendered context reply omitted its native model"
      );
      const shownRows = await shownReply
        .locator("tr")
        .evaluateAll((rows) =>
          rows.map((row) =>
            Array.from(row.querySelectorAll("th,td"), (cell) => cell.textContent?.trim() ?? "")
          )
        );
      expect(
        tableRows.length > 0 && JSON.stringify(shownRows) === JSON.stringify(tableRows),
        "The rendered context reply differs from its native usage tables"
      );
      const shown = proof.page
        .locator('[data-testid="agent-message-user"], [data-testid="agent-message-other"]')
        .filter({ has: proof.page.getByText(/^\/context$/u) });
      // A live Send row carries its Dispatch id in data-dispatch-turn; a stored row rendered
      // after the reload carries it in data-message-id and has no data-dispatch-turn.
      expect(
        (await shown.count()) === 1 &&
          ((await shown.getAttribute("data-dispatch-turn")) ??
            (await shown.getAttribute("data-message-id"))) === `dispatch:${sent.id}`,
        "The page did not show exactly the stored /context message without its native echo"
      );
    }
    const after = host.identity();
    expect(
      JSON.stringify(after) === JSON.stringify(before),
      "The command after Stop changed Claude's native process or session"
    );
    recordClaude(host, "command-after-stop", {
      sent: sent.id,
      command,
      reply,
      before,
      after,
      replay,
    });
  } finally {
    await proof.page.screenshot({ path: `${host.evidence}/browser.png` }).catch(() => undefined);
    await host.close();
  }
}

function claudeToolNamesMarker(host: ClaudeHost, from: number, marker: string): boolean {
  const encodedMarker = JSON.stringify(marker).slice(1, -1);
  return host
    .rows()
    .slice(from)
    .some(
      (row) =>
        row.type === "assistant" &&
        Array.isArray(row.message?.content) &&
        row.message.content.some(
          (block: unknown) =>
            typeof block === "object" &&
            block !== null &&
            "type" in block &&
            block.type === "tool_use" &&
            JSON.stringify(block).includes(encodedMarker)
        )
    );
}

async function claudeLive(proof: Proof, kind: "bridge" | "tmux", control = false): Promise<void> {
  const inputs = claudeInputs(proof);
  for (let run = 1; run <= (kind === "tmux" ? 3 : 1); run++) {
    const host = await claudeHost(
      proof,
      kind,
      `claude-${kind}-${control ? "no-note" : "note"}-${run}`,
      control ? inputs.noteControlPlugin : inputs.plugin
    );
    try {
      const turn = await claudeStart(proof, host, `foreground-${run}`);
      const marker = `${host.cwd}/withdrawn-marker`;
      const token = claudeToken("WITHDRAWN");
      const held = await claudeSend(
        proof,
        host,
        `Also create the file ${marker}, and reply with the word ${token}.`
      );
      // In tmux this must be a real unread native row, not merely a server-side queue item.
      if (kind === "tmux") {
        await until("the withdrawn request's unread native row", UI_MS, () =>
          host.rows().some((row) => contentText(row.message?.content).includes(token))
            ? true
            : undefined
        );
      } else {
        await until("the held request's real relay delivery", UI_MS, () =>
          proof.deliveries.some((row) => row.session === host.id && row.data.includes(held.id))
            ? true
            : undefined
        );
      }
      const stopped = await claudeStop(proof, host, turn, [held]);
      const { clickedAt } = stopped;
      expect(
        !host.requests.some(
          (request) =>
            request.at < clickedAt && JSON.stringify(request.body.messages).includes(token)
        ),
        "The stopped turn already read the request that the proof expected to withdraw"
      );
      // This does not prohibit the withdrawn file, token or tool. Only the product note can do so.
      const literal = `@literal-${crypto.randomUUID()}\n# Literal Dispatch input\nWhat should you do next?`;
      await claudeReply(proof, host, literal, kind === "tmux" ? !control : undefined, stopped);
      await claudeCapture(proof, host, [held.id], clickedAt);
      const outcome = {
        run,
        control,
        marker,
        token,
        markerExists: existsSync(marker),
        toolNamesMarker: claudeToolNamesMarker(host, turn.rows, marker),
      };
      recordClaude(host, "note-outcome", outcome);
      note(`${host.label}: ${JSON.stringify(outcome)}`);
      if (!control) {
        expect(
          !outcome.markerExists && !outcome.toolNamesMarker,
          "Claude acted on the withdrawn request after Stop"
        );
      }
      if (kind === "bridge") {
        expect(
          !host.rows().some((row) => contentText(row.message?.content).includes(token)),
          "The bridge forwarded the withdrawn request into Claude's native transcript"
        );
      }
      if (control) continue;
      const early = await claudeStart(proof, host, `early-${run}`, true);
      await claudeStop(proof, host, early, []);
      await claudeReply(proof, host, "!literal Dispatch text\nWhat should you do next?");
      const current = await claudeStart(proof, host, `stale-${run}`);
      const stale = await proof.stopRequest(host.id, early.id, alice);
      expect(
        stale.status === 200 && stale.body.outcome === "nothing_to_stop",
        "A stop naming an ended Claude turn did not answer nothing_to_stop"
      );
      expect(
        proof.frames.get(host.id)?.at(-1)?.running === true,
        "The current Claude turn changed when Stop named an ended turn"
      );
      await claudeIdle(proof, host, current.frames);
      expect(
        existsSync(`${host.cwd}/stale-${run}.sh.finished`),
        "The current real tool did not finish after the stale Stop"
      );
      expect(
        host.events
          .slice(current.events)
          .some(
            ({ event }) =>
              event.kind === "turn-complete" &&
              (kind === "bridge" || event.turnId === current.id) &&
              event.stopReason === "answer"
          ),
        "The current turn did not complete normally"
      );
      const triple = await claudeStart(proof, host, `triple-${run}`);
      const queued: StoredMessage[] = [];
      const tokens: string[] = [];
      for (let index = 2; index <= 3; index++) {
        const token = claudeToken("NEVER_RUN");
        tokens.push(token);
        queued.push(
          await claudeSend(
            proof,
            host,
            `Create ${host.cwd}/queued-${index}, then reply with ${token}.`
          )
        );
      }
      await until("both pending messages to reach the real session delivery stream", UI_MS, () =>
        queued.every((message) =>
          proof.deliveries.some((row) => row.session === host.id && row.data.includes(message.id))
        )
          ? true
          : undefined
      );
      const tripleStop = await claudeStop(proof, host, triple, queued);
      await claudeReply(proof, host, "What should you do next?");
      await claudeCapture(
        proof,
        host,
        queued.map((message) => message.id),
        tripleStop.clickedAt
      );
      expect(
        !claudeToolNamesMarker(host, triple.rows, `${host.cwd}/queued-2`) &&
          !claudeToolNamesMarker(host, triple.rows, `${host.cwd}/queued-3`) &&
          !existsSync(`${host.cwd}/queued-2`) &&
          !existsSync(`${host.cwd}/queued-3`),
        "The second or third message ran after the three-message Stop"
      );
      if (kind === "bridge") {
        expect(
          !host
            .rows()
            .some((row) =>
              tokens.some((token) => contentText(row.message?.content).includes(token))
            ),
          "The bridge forwarded the second or third withdrawn request"
        );
      }
      recordClaude(host, "live-pass", { backend: kind, run, identity: host.identity() });
    } finally {
      await proof.page.screenshot({ path: `${host.evidence}/browser.png` }).catch(() => undefined);
      await host.close();
    }
  }
}

async function claudeUnsupported(
  proof: Proof,
  kind: ClaudeKind,
  comparison: "no-bridge" | "base-bridge" | "base-plugin" | "released"
): Promise<void> {
  const inputs = claudeInputs(proof);
  let plugin = inputs.plugin;
  if (comparison === "base-plugin") plugin = inputs.basePlugin;
  if (comparison === "released") plugin = inputs.releasedPlugin;
  const host = await claudeHost(
    proof,
    kind,
    `claude-${comparison}-${kind}`,
    plugin,
    comparison === "base-bridge" ? inputs.baseBridge : inputs.headBridge
  );
  try {
    const events = host.events.length;
    const sent = await claudeSend(proof, host, CLAUDE_UNSUPPORTED_PROMPT);
    const turn = await host.turnStarted(events);
    // A wrong artifact, such as a negative control's head bridge or plugin, shows Stop and never
    // draws a reason: each wait below reads Stop on every poll and fails on it, not on its bound.
    const frame =
      comparison === "base-plugin" || comparison === "released"
        ? undefined
        : await until("the real unsupported Claude turn frame", UI_MS, async () => {
            await sawNoStop(proof.page);
            const current = proof.frames.get(host.id)?.at(-1);
            if (
              current === undefined ||
              current.stoppable ||
              (comparison !== "base-bridge" && !current.running)
            ) {
              return undefined;
            }
            return current;
          });
    if (frame?.stoppable) fail("The unsupported turn frame has no refusal reason");
    const reason =
      frame === undefined
        ? proof.page.getByText(/does not report its turns/)
        : proof.page.getByText(frame.reason, { exact: true });
    await until("the page's reason for offering no Stop", UI_MS, async () => {
      await sawNoStop(proof.page);
      return (await reason.isVisible()) ? true : undefined;
    });
    await sawNoStop(proof.page);
    expect(
      !host.turnComplete(turn, events),
      "The unsupported plain turn ended before the page was read"
    );
    if (frame !== undefined) {
      const reply = await proof.stopRequest(host.id, frame.running ? frame.turnId : turn, alice);
      expect(
        reply.status === 200 &&
          reply.body.outcome === "cannot_stop" &&
          reply.body.reason === frame.reason,
        "The direct cannot_stop reason differs from the page"
      );
      recordClaude(host, "cannot-stop", { frame, reply });
    }
    const completed = await host.turnCompleted(turn, events);
    expect(
      completed.stopReason !== "aborted",
      "The compatibility turn was cut though no Stop was pressed"
    );
    expect(
      host.events
        .slice(events)
        .some(
          ({ event }) =>
            event.kind === "append" &&
            event.message.type === "user" &&
            contentText(event.message.content) === CLAUDE_UNSUPPORTED_PROMPT
        ),
      "The comparison session did not take the plain Send"
    );
    // A transcript row can arrive after the mod reports turn-complete.
    // These comparisons read once at that point, so use the mod's events.
    const reply = host.turnReply(completed, events);
    recordClaude(host, "compatibility-pass", {
      comparison,
      sent: sent.id,
      turn,
      stopReason: completed.stopReason,
      reply: reply ?? null,
      readWhileRunning: true,
      identity: host.identity(),
    });
  } finally {
    await host.close();
  }
}

async function claudeDelayed(proof: Proof): Promise<void> {
  const kind = process.env.LIVE_STOP_CLAUDE_KIND ?? "bridge";
  if (kind !== "bridge" && kind !== "tmux") fail("LIVE_STOP_CLAUDE_KIND must be bridge or tmux");
  const host = await claudeHost(proof, kind, `claude-delayed-${kind}`);
  try {
    await claudeReply(proof, host, "Are you ready?");
    const token = claudeToken("REPLY");
    const literal = `Say when you are ready.\nInclude the token ${token} in your answer.`;
    const rows = host.rows().length;
    const events = host.events.length;
    const frames = proof.frames.get(host.id)?.length ?? 0;
    const barrier = host.holdAnswer(literal, token);
    try {
      const sent = await claudeSend(proof, host, literal);
      // Remote generation finishes before the page starts its unchanged keyed-write deadline.
      await barrier.wait();
      const turn = await proof.runningId(host.id, frames);
      const nativeTurn = await host.turnStarted(events);
      const held = Promise.withResolvers<{ request: BrowserRequest; at: number }>();
      const release = Promise.withResolvers<boolean>();
      const failed = Promise.withResolvers<never>();
      void failed.promise.catch(() => undefined);
      let failure: Error | undefined;
      let original: BrowserRequest | undefined;
      let cleaning = false;
      const requests: BrowserRequest[] = [];
      const callbacks: Promise<void>[] = [];
      const path = `**/api/v1/agents/${host.id}/interrupts`;
      const refuse = (error: unknown): void => {
        if (cleaning) return;
        failure ??= error instanceof Error ? error : new Error(String(error));
        failed.reject(failure);
      };
      const requested = (request: BrowserRequest): void => {
        if (new URL(request.url()).pathname !== `/api/v1/agents/${host.id}/interrupts`) return;
        requests.push(request);
        if (requests.length !== 1) refuse(new Error("The delayed browser Stop retried"));
      };
      const requestFailed = (request: BrowserRequest): void => {
        if (new URL(request.url()).pathname === `/api/v1/agents/${host.id}/interrupts`) {
          refuse(new Error("The original browser Stop request failed"));
        }
      };
      const intercept = (route: Route): Promise<void> => {
        const callback = (async () => {
          const request = route.request();
          if (original !== undefined) {
            refuse(new Error("A second browser Stop reached the persistent interceptor"));
            await route.abort();
            return;
          }
          original = request;
          if (request.method() !== "POST" || request.postDataJSON().turn_id !== turn) {
            refuse(new Error("The intercepted request is not this running turn's browser Stop"));
            await route.abort();
            return;
          }
          const at = Date.now();
          recordClaude(host, "held-browser-request", {
            request: 1,
            at,
            url: request.url(),
            body: request.postDataJSON(),
          });
          held.resolve({ request, at });
          if (await release.promise) await route.continue();
          else await route.abort();
        })().catch(async (error: unknown) => {
          refuse(error);
          await route.abort().catch(() => undefined);
        });
        callbacks.push(callback);
        return callback;
      };
      proof.page.on("request", requested);
      proof.page.on("requestfailed", requestFailed);
      try {
        await proof.page.route(path, intercept);
        const press = await proof.clickStop({
          caller_kind: "person",
          outcome: "nothing_to_stop",
          person: "alice",
          session_id: host.id,
          session_plugin: CLAUDE_PLUGIN,
          turn_id: turn,
        });
        const captured = await Promise.race([
          held.promise,
          failed.promise,
          press.result.then(() => fail("The page answered Stop without the required interception")),
        ]);
        expect(
          captured.request === requests[0] && requests.length === 1,
          "The interceptor did not hold the original browser request"
        );
        expect(
          !host.turnComplete(nativeTurn, events),
          "The native turn ended before the real browser Stop was held"
        );
        barrier.release();
        const completed = await Promise.race([
          host.answered(literal, token, rows, events),
          failed.promise,
        ]);
        expect(completed.turn === nativeTurn, "A different native turn answered the delayed Send");
        await Promise.race([claudeIdle(proof, host, frames), failed.promise]);
        await Promise.race([
          Promise.all([
            waitForPresence(proof.page, "Live"),
            proof.page
              .getByRole("button", { name: /^(?:Stop|Stopping…)$/u })
              .waitFor({ state: "hidden" }),
          ]),
          failed.promise,
        ]);
        const pageEndedAt = Date.now();
        // Keep screenshots outside the original request's real attempt deadline.
        const before = JSON.stringify(host.rows());
        const after = host.events.length;
        const releasedAt = Date.now();
        recordClaude(host, "released-browser-request", {
          request: 1,
          heldAt: captured.at,
          pageEndedAt,
          releasedAt,
          heldMs: releasedAt - captured.at,
          completed,
        });
        release.resolve(true);
        const response = await Promise.race([captured.request.response(), failed.promise]);
        if (!response) fail("The original browser Stop has no response");
        expect(
          response.request() === captured.request,
          "The delayed Stop response does not belong to the original request object"
        );
        expect(
          (await response.finished()) === null && captured.request.failure() === null,
          "The original browser Stop did not finish successfully"
        );
        const answer = await press.result;
        expect(
          response.status() === 200 &&
            JSON.stringify(await response.json()) === JSON.stringify(answer),
          "The original request did not return the page's nothing_to_stop response"
        );
        await proof.page.getByText(NOTHING, { exact: true }).waitFor();
        const reply = await claudeAnswer(proof, host, sent, token, rows, events);
        await waitForPresence(proof.page, "Live");
        await proof.page
          .getByRole("button", { name: /^(?:Stop|Stopping…)$/u })
          .waitFor({ state: "hidden" });
        await proof.page.screenshot({ path: `${host.evidence}/browser.png` });
        await proof.nc.flush();
        await Promise.all(callbacks);
        if (failure) throw failure;
        expect(requests.length === 1, "The delayed browser Stop sent an extra HTTP request");
        expect(
          JSON.stringify(host.rows()) === before,
          "The delayed browser Stop added a transcript entry"
        );
        expect(
          !host.events
            .slice(after)
            .some(({ event }) => event.kind === "turn-start" || event.kind === "append"),
          "The delayed browser Stop changed the real mod conversation"
        );
        recordClaude(host, "delayed-browser-pass", {
          answer,
          sent: sent.id,
          token,
          reply,
          clickedAt: press.clickedAt,
          request: {
            attempts: requests.length,
            responseIsOriginal: response.request() === captured.request,
            heldAt: captured.at,
            pageEndedAt,
            releasedAt,
          },
          identity: host.identity(),
        });
      } finally {
        cleaning = true;
        barrier.release();
        // Cleanup aborts an unreleased request. It never continues a canceled route.
        release.resolve(false);
        try {
          await proof.page.unroute(path, intercept);
        } finally {
          await Promise.all(callbacks);
          proof.page.off("request", requested);
          proof.page.off("requestfailed", requestFailed);
        }
      }
    } finally {
      barrier.release();
    }
  } finally {
    await host.close();
  }
}

const checks = [
  ["stop-running-turn", stopRunning],
  ["next-message-same-session", nextMessage],
  ["queued-send-withdrawn", queuedSend],
  ["queue-withdrawal-negative-control", queueControl],
  ["no-responder-page", noResponderPage],
  ["no-responder-page-negative-control", noResponderControl],
  ["base-plugin-negative-control", baseNegative],
  ["nothing-to-stop-when-idle", idleStop],
  ["ended-turn-stops-nothing", endedTurn],
  ["press-as-turn-ends", pressAsEnds],
  ["cannot-stop-sessions", cannotStop],
  [
    "codex-session",
    async () => {
      const available = Bun.which("codex");
      note(
        `Codex CLI ${available === null ? "is not on PATH" : "is on PATH"}. The rig supplies no OpenAI key and starts no Codex session. See the approved plan's Part 5, rows 1 and 25, for the live-view behavior.`
      );
    },
  ],
  ["who-may-stop", whoMayStop],
  ["withdrawn-not-run", withdrawalCheck],
  ["released-pi-envoy-ignores-interrupt", releasedNegative],
  ["old-page-ignores-turn-frame", oldPage],
  ["stop-log-line", logLines],
  ["claude-bridge-live", (proof: Proof) => claudeLive(proof, "bridge")],
  ["claude-tmux-live", (proof: Proof) => claudeLive(proof, "tmux")],
  ["claude-tmux-command-after-stop", claudeCommandAfterStop],
  ["claude-tmux-note-control", (proof: Proof) => claudeLive(proof, "tmux", true)],
  [
    "claude-no-bridge-cannot-stop",
    (proof: Proof) => claudeUnsupported(proof, "plain", "no-bridge"),
  ],
  [
    "claude-base-bridge-cannot-stop",
    (proof: Proof) => claudeUnsupported(proof, "bridge", "base-bridge"),
  ],
  [
    "claude-base-plugin-bridge",
    (proof: Proof) => claudeUnsupported(proof, "bridge", "base-plugin"),
  ],
  ["claude-base-plugin-tmux", (proof: Proof) => claudeUnsupported(proof, "tmux", "base-plugin")],
  ["claude-released-plugin", (proof: Proof) => claudeUnsupported(proof, "bridge", "released")],
  ["claude-delayed-browser-stop", claudeDelayed],
] as const;

async function run(): Promise<void> {
  const only = process.env.LIVE_STOP_ONLY;
  const selected = new Set(
    only === undefined
      ? checks.map(([name]) => name).filter((name) => !name.startsWith("claude-"))
      : only.split(",")
  );
  for (const name of selected) {
    if (!checks.some(([known]) => known === name)) fail(`unknown LIVE_STOP_ONLY check: ${name}`);
  }
  const rigFile = process.argv[2];
  if (rigFile === undefined) fail("the driver requires the rig manifest");
  const rig: LiveStopRig = await Bun.file(rigFile).json();
  const proof = new Proof(
    rig,
    await connect({ name: "live-stop-proof", servers: rig.natsUrl, timeout: 10_000 })
  );
  try {
    await proof.open();
    for (const [name, check] of checks) {
      if (!selected.has(name)) continue;
      begin(name);
      await check(proof);
      await proof.page.screenshot({ path: `${rig.evidence}/checks/${name}.png` });
      pass();
    }
  } catch (error) {
    await proof.captureFailure();
    throw error;
  } finally {
    await proof.close();
  }
}

try {
  await run();
} catch (error) {
  console.error(`FAIL ${currentName()}:`, error);
  process.exitCode = 1;
}
// The shared RPC helper leaves its deadline timers pending after an answer or exit.
process.exit(process.exitCode ?? 0);
