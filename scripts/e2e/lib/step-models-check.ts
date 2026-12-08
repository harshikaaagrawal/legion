import { readFileSync } from "node:fs";
import { dirname, isAbsolute, resolve } from "node:path";

// The comparison that scripts/e2e/step-models-check.sh runs once it has read each issue's step
// records with `dispatch steps`. It joins each record to the daemon's log lines of the reads the
// record used. Between those reads it counts the responses of the record's agent in the agent's
// own transcript, with the response that holds the step's completion call. The section
// "step-models-check.sh" of scripts/e2e/docs/step-models-check.md says what it prints.
//
//   bun scripts/e2e/lib/step-models-check.ts --steps <KEY> <file> [--steps <KEY> <file> …] \
//     --daemon-log <file> --agents <file> [--lower-one]
//
// Each `--steps` file is what `dispatch steps --issue <KEY>` printed, in `--issue` order.

/** The two harnesses an agents file names: Oh My Pi and Claude Code. */
export type Harness = "omp" | "claude";

/** One response of the agent's own conversation, as its transcript holds it. */
export interface Response {
  /** The model's name as a step record writes it, `<provider>/<model>`. */
  model: string;
  /** When the response ended, as the transcript wrote it. */
  time: string;
  /** The same moment, in nanoseconds since the epoch. */
  at: bigint;
  /** False for a response that ended in an error, and for one that no model wrote. */
  counts: boolean;
  /** True where the response holds a completion call: the call with which an agent ends a step. */
  completes: boolean;
}

/**
 * The ops of a completion call. The daemon's end line says `endedBy` `agent` only for the facts
 * these two make (`endedBy` in packages/daemon/internal/workflow/step_models.go).
 */
const COMPLETION_OPS: readonly unknown[] = ["handoff_complete", "sign_off"];

function holdsCompletion(content: unknown, type: string, tool: string, field: string): boolean {
  if (!Array.isArray(content)) return false;
  return content.some((value) => {
    const block = object(value);
    return (
      block !== null &&
      block.type === type &&
      block.name === tool &&
      COMPLETION_OPS.includes(object(block[field])?.op)
    );
  });
}

/** The message of the daemon's log line for each read that a step's start or end used. */
const READ_LINE = "workflow: a step used a read of its agent's calls";

/** Evidence the comparison cannot read. Each reason prints as `UNKNOWN: <reason>`, exit 2. */
class Unknown extends Error {
  constructor(readonly reasons: string[]) {
    super(reasons.join("\n"));
  }
}

type Json = Record<string, unknown>;

function object(value: unknown): Json | null {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Json)
    : null;
}

function jsonObject(text: string): Json | null {
  try {
    return object(JSON.parse(text));
  } catch {
    return null;
  }
}

function readText(path: string, what: string): string {
  try {
    return readFileSync(path, "utf8");
  } catch (error) {
    throw new Unknown([`cannot read ${what} ${path}: ${(error as Error).message}`]);
  }
}

const INSTANT = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})$/;

function instant(value: unknown): bigint | null {
  if (typeof value !== "string") return null;
  const match = INSTANT.exec(value);
  if (match === null) return null;
  const milliseconds = Date.parse(`${match[1]}${match[3]}`);
  if (Number.isNaN(milliseconds)) return null;
  return BigInt(milliseconds) * 1_000_000n + BigInt((match[2] ?? "").padEnd(9, "0"));
}

interface Transcript {
  responses: Response[];
  held: Set<string>;
}

function transcriptLines(path: string, what: string): Array<[number, Json]> {
  const lines: Array<[number, Json]> = [];
  const texts = readText(path, what).split("\n");
  for (let index = 0; index < texts.length; index++) {
    if (texts[index].trim() === "") continue;
    const entry = jsonObject(texts[index]);
    if (entry === null) {
      throw new Unknown([`line ${index + 1} of ${what} ${path} is no JSON object`]);
    }
    lines.push([index + 1, entry]);
  }
  return lines;
}

/**
 * An Oh My Pi session file. Each `message` entry of the role `assistant` is a response, named
 * `<provider>/<model>`, at the entry's `timestamp`. It counts unless its stop reason is `error`.
 * It holds a completion call where a `toolCall` block of its content calls `legion`, as the
 * session names the tool of packages/pi-legion, with a completion op in its `arguments`.
 * A `model_change` entry holds its model too. A `model_usage` entry is an upkeep call and holds none.
 */
function ompTranscript(path: string): Transcript {
  const what = "the Oh My Pi session";
  const responses: Response[] = [];
  const held = new Set<string>();
  for (const [line, entry] of transcriptLines(path, what)) {
    if (entry.type === "model_change") {
      if (typeof entry.model !== "string") {
        throw new Unknown([
          `line ${line} of ${what} ${path} is a model change that names no model`,
        ]);
      }
      held.add(entry.model);
      continue;
    }
    const message = object(entry.message);
    if (entry.type !== "message" || message === null || message.role !== "assistant") continue;
    const at = instant(entry.timestamp);
    if (typeof message.provider !== "string" || typeof message.model !== "string" || at === null) {
      throw new Unknown([
        `line ${line} of ${what} ${path} is an assistant message with no provider, model or time`,
      ]);
    }
    const model = `${message.provider}/${message.model}`;
    responses.push({
      model,
      time: String(entry.timestamp),
      at,
      counts: message.stopReason !== "error",
      completes: holdsCompletion(message.content, "toolCall", "legion", "arguments"),
    });
    held.add(model);
  }
  return { responses, held };
}

/**
 * A Claude Code transcript or `stream-json` output. Each assistant line belongs to one response,
 * once by its `message.id`, named `anthropic/<model>`, at the time of its last line. It counts
 * unless its model is `<synthetic>`. It holds a completion call where a `tool_use` block of any of
 * its lines calls `mcp__legion__legion` with a completion op in its `input`: the `legion` tool of
 * packages/claude-envoy under its MCP server `legion`. A `system` `init` line holds its model too.
 * So does an assistant line's `requestedModel`, the model Claude Code asked for, which a session
 * transcript writes in place of an `init` line. A line whose `parent_tool_use_id` is a string, or
 * whose `isSidechain` is true, is a subagent's and holds none.
 */
function claudeTranscript(path: string): Transcript {
  const what = "the Claude Code transcript";
  const responses = new Map<string, Response>();
  const held = new Set<string>();
  for (const [line, entry] of transcriptLines(path, what)) {
    if (typeof entry.parent_tool_use_id === "string" || entry.isSidechain === true) continue;
    if (entry.type === "system" && entry.subtype === "init") {
      if (typeof entry.model !== "string") {
        throw new Unknown([`line ${line} of ${what} ${path} is an init line that names no model`]);
      }
      held.add(`anthropic/${entry.model}`);
      continue;
    }
    if (entry.type !== "assistant") continue;
    const message = object(entry.message);
    const at = instant(entry.timestamp);
    if (
      message === null ||
      typeof message.id !== "string" ||
      typeof message.model !== "string" ||
      at === null
    ) {
      throw new Unknown([
        `line ${line} of ${what} ${path} is an assistant line with no id, model or time`,
      ]);
    }
    const model = `anthropic/${message.model}`;
    const seen = responses.get(message.id);
    if (seen !== undefined && seen.model !== model) {
      throw new Unknown([
        `line ${line} of ${what} ${path} gives response ${message.id} the model ${model}, and an earlier line gives it ${seen.model}`,
      ]);
    }
    const completes = holdsCompletion(message.content, "tool_use", "mcp__legion__legion", "input");
    responses.set(message.id, {
      model,
      time: String(entry.timestamp),
      at,
      counts: message.model !== "<synthetic>",
      completes: completes || seen?.completes === true,
    });
    held.add(model);
    if (typeof entry.requestedModel === "string") held.add(`anthropic/${entry.requestedModel}`);
  }
  return { responses: [...responses.values()], held };
}

function transcriptOf(path: string, harness: Harness): Transcript {
  const { responses, held } = harness === "omp" ? ompTranscript(path) : claudeTranscript(path);
  responses.sort((a, b) => (a.at < b.at ? -1 : a.at > b.at ? 1 : 0));
  return { responses, held };
}

export function transcriptResponses(path: string, harness: Harness): Response[] {
  return transcriptOf(path, harness).responses;
}

export function heldModels(path: string, harness: Harness): Set<string> {
  return transcriptOf(path, harness).held;
}

interface Answer {
  model: string;
  calls: number;
}

/** One run line of `dispatch steps`, with the issue that was read. */
interface StepLine {
  issue: string;
  task: string;
  place: number;
  kind: string;
  attempt: string;
  agent: string;
  /** The model that answered last, or null for `-`. */
  lastModel: string | null;
  startedAt: bigint | null;
  setModel: string | null;
  answered: string;
  answers: Answer[] | null;
}

function stepName(step: StepLine): string {
  return `${step.issue} ${step.task} ${step.place} ${step.kind} attempt ${step.attempt}`;
}

const ANSWER = /^(.+?)=([0-9]+)\([0-9]+%\)(,|$)/;

function answersOf(text: string): Answer[] | null | undefined {
  if (text === "unknown" || text === "running") return null;
  if (text === "none") return [];
  const answers: Answer[] = [];
  let rest = text;
  while (rest !== "") {
    const match = ANSWER.exec(rest);
    if (match === null || (match[3] === "," && match[0].length === rest.length)) return undefined;
    answers.push({ model: match[1], calls: Number(match[2]) });
    rest = rest.slice(match[0].length);
  }
  return answers;
}

/**
 * One run line of `dispatch steps` (packages/envoy-client/src/dispatch-commands/steps.ts): 16
 * words, `<task> <step> <kind> <role> <type> attempt <a> <agent> <model> <started> <ended>
 * <result> set <set model> answered <answers>`, its first group; then ` at <start>..<end>` where
 * its record holds a commit, each the commit's first 10 hex digits or `-` for one not recorded
 * yet; then ` fix of <check>` for a fix of a failed CI check, the rest of the line: a plain word,
 * with no space, quotation mark, backslash or control character, or one JSON string. The daemon's
 * drivers read a run by the same pattern, `runLine` in
 * packages/daemon/internal/daemon/step_line_test.go, which `runFields` matches. Go's `\s` is
 * `[\t\n\f\r ]` alone, and this one's also holds the vertical tab, U+FEFF and each Unicode space
 * and line separator, so a line holding one of those reads otherwise there.
 */
const RUN_LINE =
  /^(\S+(?: \S+){15})(?: at (?:-|[0-9a-f]{10})\.\.(?:-|[0-9a-f]{10}))?(?: fix of (?:[^\s"\\\p{Cc}]+|"(?:[^"\\\p{Cc}]|\\["\\/bfnrt]|\\u[0-9a-fA-F]{4})*"))?$/u;

function stepLine(issue: string, line: string): StepLine {
  const text = line.trim();
  const run = RUN_LINE.exec(text);
  if (run === null) {
    const count = text.split(/\s+/).length;
    throw new Unknown([
      count < 16
        ? `a line of ${issue} has ${count} words, not the 16 that name a step's models: ${line}`
        : `a line of ${issue} has words after the 16 that name a step's models that are neither a run's commits nor the check of a fix: ${line}`,
    ]);
  }
  const words = run[1].split(" ");
  const answers = answersOf(words[15]);
  const startedAt = words[9] === "-" ? null : instant(words[9]);
  if (
    words[5] !== "attempt" ||
    words[12] !== "set" ||
    words[14] !== "answered" ||
    !/^[0-9]+$/.test(words[1]) ||
    answers === undefined ||
    (words[9] !== "-" && startedAt === null)
  ) {
    throw new Unknown([`a line of ${issue} is no run of dispatch steps: ${line}`]);
  }
  return {
    issue,
    task: words[0],
    place: Number(words[1]),
    kind: words[2],
    attempt: words[6],
    agent: words[7],
    lastModel: words[8] === "-" ? null : words[8],
    startedAt,
    setModel: words[13] === "-" ? null : words[13],
    answered: words[15],
    answers,
  };
}

/** The line `dispatch steps` prints right after its header where the records of the issue's newest
 *  run name an experiment (steps.ts). step-records-read.sh reads it by the same pattern. */
const variantLine = /^Experiment [a-z0-9-]+: variant [a-z0-9-]+\.$/;

/** The line `dispatch steps` prints of a task of the issue's plan, before that task's runs
 *  (steps.ts): its first word `task` and its third `needs`. step-records-read.sh reads it by the
 *  same words. */
const taskLine = /^task \S+ needs /;

/** The run lines of one `dispatch steps --issue <issue>` answer, after its header. The Experiment
 *  line is read only at line 2, right after the header, as step-records-read.sh reads it. Anywhere
 *  else it is no run. The line of a task of the issue's plan, `task <task> needs <needs>: …`,
 *  which steps.ts prints before that task's runs, is no run and is passed over, as
 *  step-records-read.sh passes over it. */
function stepLines(issue: string, path: string): StepLine[] {
  const lines = readText(path, `the steps answer of ${issue}`).split("\n");
  const header = /^(.+): ([0-9]+) steps in [0-9]+ tasks$/.exec(lines[0]);
  if (header === null || header[1] !== issue) {
    throw new Unknown([`the first line of the steps answer is no header of ${issue}: ${lines[0]}`]);
  }
  const steps = lines
    .slice(variantLine.test(lines[1] ?? "") ? 2 : 1)
    .filter((line) => line.trim() !== "" && !taskLine.test(line))
    .map((line) => stepLine(issue, line));
  if (steps.length !== Number(header[2])) {
    throw new Unknown([
      `the header of ${issue} says ${header[2]} records, and ${steps.length} lines of runs follow it`,
    ]);
  }
  return steps;
}

/** One claim of the agents file: its harness, its transcript and the model its settings give. */
interface Agent {
  harness: Harness;
  transcript: string;
  setModel: string;
}

/** The agents file. A relative transcript path is read from the file's own directory. */
function agentsOf(path: string): Map<string, Agent> {
  const text = readText(path, "the agents file");
  const file = jsonObject(text);
  if (file === null) throw new Unknown([`the agents file ${path} is no JSON object`]);
  const agents = new Map<string, Agent>();
  for (const [claim, value] of Object.entries(file)) {
    const agent = object(value);
    if (
      agent === null ||
      (agent.harness !== "omp" && agent.harness !== "claude") ||
      typeof agent.transcript !== "string" ||
      agent.transcript === "" ||
      typeof agent.setModel !== "string" ||
      agent.setModel === ""
    ) {
      throw new Unknown([
        `the agents file ${path} does not give ${claim} a harness of omp or claude, a transcript and a setModel`,
      ]);
    }
    agents.set(claim, {
      harness: agent.harness,
      transcript: isAbsolute(agent.transcript)
        ? agent.transcript
        : resolve(dirname(path), agent.transcript),
      setModel: agent.setModel,
    });
  }
  if (agents.size === 0) throw new Unknown([`the agents file ${path} names no claim`]);
  return agents;
}

/** One daemon log line of a read that a step's start or end used. */
interface ReadLine {
  issue: string;
  task: string;
  kind: string;
  place: number;
  startedAt: bigint;
  side: "start" | "end";
  claim: string;
  generation: number;
  final: boolean;
  readAt: bigint;
  readTime: string;
  /** On an end line only: `agent` where the run's own agent ended the step. */
  endedBy: string | null;
}

function readLines(path: string): ReadLine[] {
  const reads: ReadLine[] = [];
  const texts = readText(path, "the daemon log").split("\n");
  for (let index = 0; index < texts.length; index++) {
    const entry = jsonObject(texts[index]);
    if (entry === null && texts[index].includes(READ_LINE)) {
      throw new Unknown([
        `line ${index + 1} of the daemon log ${path} holds "${READ_LINE}" and is no JSON object`,
      ]);
    }
    if (entry === null || entry.msg !== READ_LINE) continue;
    const startedAt = instant(entry.startedAt);
    const readAt = instant(entry.readAt);
    const side = entry.side;
    if (
      typeof entry.issue !== "string" ||
      typeof entry.task !== "string" ||
      typeof entry.kind !== "string" ||
      typeof entry.place !== "number" ||
      startedAt === null ||
      (side !== "start" && side !== "end") ||
      typeof entry.claim !== "string" ||
      typeof entry.generation !== "number" ||
      typeof entry.final !== "boolean" ||
      readAt === null ||
      (side === "end" && typeof entry.endedBy !== "string")
    ) {
      throw new Unknown([
        `line ${index + 1} of the daemon log ${path} is a read line without the keys this check reads`,
      ]);
    }
    reads.push({
      issue: entry.issue,
      task: entry.task,
      kind: entry.kind,
      place: entry.place,
      startedAt,
      side,
      claim: entry.claim,
      generation: entry.generation,
      final: entry.final,
      readAt,
      readTime: String(entry.readAt),
      endedBy: side === "end" ? String(entry.endedBy) : null,
    });
  }
  if (reads.length === 0) {
    throw new Unknown([`the daemon log ${path} holds no line "${READ_LINE}"`]);
  }
  return reads;
}

/** `dispatch steps` prints a start with six fraction digits at most, and the log keeps nanoseconds. */
const SAME_START = 1_000n;

function joinedReads(step: StepLine, reads: ReadLine[]): { starts: ReadLine[]; ends: ReadLine[] } {
  const { startedAt } = step;
  const joined =
    startedAt === null
      ? []
      : reads.filter(
          (read) =>
            read.issue === step.issue &&
            read.task === step.task &&
            read.place === step.place &&
            read.kind === step.kind &&
            read.startedAt - startedAt > -SAME_START &&
            read.startedAt - startedAt < SAME_START
        );
  return {
    starts: joined.filter((read) => read.side === "start"),
    ends: joined.filter((read) => read.side === "end"),
  };
}

const NEAR = 2_000_000_000n;

function gapsOf(
  at: bigint,
  responses: Response[],
  leftOut: Response | null
): { before: bigint | null; after: bigint | null } {
  let before: bigint | null = null;
  let after: bigint | null = null;
  for (const response of responses) {
    if (response === leftOut) continue;
    if (response.at <= at) before = at - response.at;
    else if (after === null) after = response.at - at;
  }
  return { before, after };
}

function seconds(nanoseconds: bigint): string {
  return (Number(nanoseconds) / 1e9).toFixed(3);
}

interface Window {
  start: ReadLine;
  end: ReadLine;
  completion: Response | null;
}

interface Judged {
  step: StepLine;
  agent: Agent;
  transcript: Transcript;
  ends: ReadLine[];
  window: Window | null;
  gaps: string;
  why: string;
}

function readGaps(
  side: string,
  reads: ReadLine[],
  responses: Response[],
  leftOut: Response | null
): string {
  if (reads.length === 0) return `no ${side} read`;
  if (reads.length > 1) return `${reads.length} ${side} reads`;
  const [read] = reads;
  if (read.final) return `${side} read ${read.readTime}: final totals`;
  const { before, after } = gapsOf(read.readAt, responses, leftOut);
  const last =
    before === null
      ? "no response ended before it"
      : `the last response ended ${seconds(before)} s before it`;
  const next = after === null ? "none after it" : `the next ${seconds(after)} s after it`;
  return `${side} read ${read.readTime}: ${last}, ${next}`;
}

/**
 * The response that holds the step's completion call. It is found by that call, never by how near
 * its time lies to a read: the last such response after the start read and up to the end read.
 * Where there is none, it is the next response after the end read, where that one holds the call,
 * since the clock of the agent's machine may run ahead of the daemon's. That response must come
 * before the claim's next read, so a later step's call is never this step's. Null where none holds
 * it.
 */
function completionOf(
  responses: Response[],
  start: ReadLine,
  end: ReadLine,
  reads: ReadLine[]
): Response | null {
  let found: Response | null = null;
  for (const response of responses) {
    if (response.at <= start.readAt) continue;
    if (response.at > end.readAt) {
      if (found !== null || !response.completes) return found;
      const later = reads.some(
        (read) => read.claim === end.claim && read.readAt > end.readAt && read.readAt < response.at
      );
      return later ? null : response;
    }
    if (response.completes) found = response;
  }
  return found;
}

function whyNot(
  starts: ReadLine[],
  ends: ReadLine[],
  responses: Response[],
  reads: ReadLine[]
): { why: string; completion?: Response | null } {
  if (starts.length !== 1) return { why: `it has ${starts.length} start reads, not one` };
  if (ends.length !== 1) return { why: `it has ${ends.length} end reads, not one` };
  const [start] = starts;
  const [end] = ends;
  if (start.final) return { why: "its start read is final totals" };
  if (end.final) return { why: "its end read is final totals" };
  if (start.claim !== end.claim || start.generation !== end.generation) {
    return { why: "its two reads name two launches" };
  }
  const completion =
    end.endedBy === "agent" ? completionOf(responses, start, end, reads) : undefined;
  const leftOut = completion ?? null;
  for (const [read, without] of [
    [start, null],
    [end, leftOut],
  ] as const) {
    const { before, after } = gapsOf(read.readAt, responses, without);
    if ((before !== null && before < NEAR) || (after !== null && after < NEAR)) {
      return { why: `a response ended within 2 s of its ${read.side} read`, completion };
    }
  }
  return { why: "", completion };
}

function leftOutText(completion: Response | null | undefined, ends: ReadLine[]): string {
  if (completion === undefined) return "";
  if (completion === null) {
    return " No response holds the completion call, so the end read leaves out none.";
  }
  const [end] = ends;
  const [gap, side] =
    completion.at <= end.readAt
      ? [end.readAt - completion.at, "before"]
      : [completion.at - end.readAt, "after"];
  return ` The end read leaves out the response of ${completion.time}, which holds the completion call and ended ${seconds(gap)} s ${side} it.`;
}

function countsText(answers: Answer[]): string {
  return answers.length === 0
    ? "none"
    : answers.map((answer) => `${answer.model}=${answer.calls}`).join(",");
}

function totals(answers: Answer[]): Map<string, number> {
  const by = new Map<string, number>();
  for (const answer of answers) by.set(answer.model, (by.get(answer.model) ?? 0) + answer.calls);
  return by;
}

function countedBetween(responses: Response[], window: Window): Answer[] {
  const counted: Answer[] = [];
  for (const response of responses) {
    const between = response.at > window.start.readAt && response.at <= window.end.readAt;
    if (!response.counts || !(between || response === window.completion)) continue;
    const answer = counted.find((entry) => entry.model === response.model);
    if (answer === undefined) counted.push({ model: response.model, calls: 1 });
    else answer.calls++;
  }
  return counted;
}

function sameCounts(a: Answer[], b: Answer[]): boolean {
  const left = totals(a);
  const right = totals(b);
  return (
    left.size === right.size && [...left].every(([model, calls]) => right.get(model) === calls)
  );
}

type Verdict = "PASS" | "FAIL" | "UNKNOWN";

/** The four things a taken step must show, on the counts `--lower-one` may have lowered. */
function judge(comparison: string, taken: Judged, window: Window, lowerOne: boolean): string[] {
  const { step, agent } = taken;
  const faults: string[] = [];
  if (step.setModel !== agent.setModel) {
    faults.push(
      `its set model is ${step.setModel ?? "-"}, and the settings give its role ${agent.setModel}`
    );
  }
  let answers = step.answers;
  if (answers !== null && lowerOne && answers.length > 0) {
    answers = [{ ...answers[0], calls: answers[0].calls - 1 }, ...answers.slice(1)];
  }
  if (answers === null) {
    faults.push(`its counts are ${step.answered}, not known`);
  } else {
    const total = answers.reduce((sum, answer) => sum + answer.calls, 0);
    if (total < 1) faults.push(`its counts total ${total}`);
    const counted = countedBetween(taken.transcript.responses, window);
    if (!sameCounts(answers, counted)) {
      faults.push(
        `its counts are ${countsText(answers)}, and its transcript holds ${countsText(counted)} between the two reads`
      );
    }
  }
  // Each line of a taken step names its harness, so a pass shows each harness it covered.
  const head = `${comparison}: harness ${agent.harness}: ${stepName(step)}`;
  if (faults.length > 0) return faults.map((fault) => `FAIL: ${head}: ${fault}`);
  return [`PASS: ${head}: ${countsText(answers ?? [])}`];
}

/**
 * One comparison. For each harness, it takes the first step that `takes` accepts on its end read,
 * in `--issue` order and then in printed order. It holds that step to the four things. A harness
 * with no such step is UNKNOWN.
 */
function compare(
  comparison: string,
  harnesses: Harness[],
  judged: Judged[],
  takes: (end: ReadLine) => boolean,
  lowerOne: boolean
): { lines: string[]; verdict: Verdict } {
  const lines: string[] = [];
  let unknown = false;
  for (const harness of harnesses) {
    const taken = judged.find(
      (entry) => entry.agent.harness === harness && entry.window !== null && takes(entry.window.end)
    );
    if (taken === undefined || taken.window === null) {
      lines.push(`${comparison}: UNKNOWN: took no step of harness ${harness}`);
      unknown = true;
      continue;
    }
    lines.push(...judge(comparison, taken, taken.window, lowerOne));
  }
  const failed = lines.some((line) => line.startsWith("FAIL: "));
  return { lines, verdict: failed ? "FAIL" : unknown ? "UNKNOWN" : "PASS" };
}

/** Each model a record names, with which it is: its set model, each answering model, its last. */
function namedModels(step: StepLine): Array<[string, string]> {
  const named: Array<[string, string | null]> = [
    ["set", step.setModel],
    ...(step.answers ?? []).map((answer): [string, string] => ["answering", answer.model]),
    ["last", step.lastModel],
  ];
  return named.filter((entry): entry is [string, string] => entry[1] !== null);
}

function unheldModels(judged: Judged[]): string[] {
  const lines: string[] = [];
  for (const { step, transcript } of judged) {
    for (const [which, model] of namedModels(step)) {
      if (transcript.held.has(model)) continue;
      lines.push(
        `FAIL: c-real: ${stepName(step)}: its ${which} model ${model} is held by no entry of the transcript of ${step.agent}`
      );
    }
  }
  return lines;
}

interface Inputs {
  steps: Array<[string, string]>;
  daemonLog: string;
  agents: string;
  lowerOne: boolean;
}

function inputsOf(argv: string[]): Inputs {
  const inputs: Inputs = { steps: [], daemonLog: "", agents: "", lowerOne: false };
  for (let index = 0; index < argv.length; index++) {
    const flag = argv[index];
    if (flag === "--steps" && index + 2 < argv.length) {
      inputs.steps.push([argv[index + 1], argv[index + 2]]);
      index += 2;
    } else if (flag === "--daemon-log" && index + 1 < argv.length) {
      inputs.daemonLog = argv[++index];
    } else if (flag === "--agents" && index + 1 < argv.length) {
      inputs.agents = argv[++index];
    } else if (flag === "--lower-one") {
      inputs.lowerOne = true;
    } else {
      throw new Unknown([`lib/step-models-check.ts takes no argument ${flag}`]);
    }
  }
  if (inputs.steps.length === 0 || inputs.daemonLog === "" || inputs.agents === "") {
    throw new Unknown(["lib/step-models-check.ts needs a --steps, a --daemon-log and an --agents"]);
  }
  return inputs;
}

/** The lines the comparison prints, the two verdicts last, and its exit: the `c-real` verdict's. */
function stepModelsCheck(argv: string[]): { lines: string[]; code: number } {
  const inputs = inputsOf(argv);
  const steps = inputs.steps.flatMap(([issue, path]) => stepLines(issue, path));
  const reads = readLines(inputs.daemonLog);
  const agents = agentsOf(inputs.agents);
  const missing = [
    ...new Set(
      steps
        .filter((step) => namedModels(step).length > 0)
        .flatMap((step) => (agents.has(step.agent) ? [] : [step.agent]))
    ),
  ];
  if (missing.length > 0) throw new Unknown(missing.map((claim) => `no transcript of ${claim}`));

  const transcripts = new Map<string, Transcript>();
  const judged: Judged[] = [];
  for (const step of steps) {
    const agent = agents.get(step.agent);
    if (agent === undefined) continue;
    let transcript = transcripts.get(step.agent);
    if (transcript === undefined) {
      transcript = transcriptOf(agent.transcript, agent.harness);
      transcripts.set(step.agent, transcript);
    }
    const { starts, ends } = joinedReads(step, reads);
    const { responses } = transcript;
    const { why, completion } = whyNot(starts, ends, responses, reads);
    const leftOut = completion ?? null;
    const startGaps = readGaps("start", starts, responses, null);
    const endGaps = readGaps("end", ends, responses, leftOut);
    judged.push({
      step,
      agent,
      transcript,
      ends,
      window: why === "" ? { start: starts[0], end: ends[0], completion: leftOut } : null,
      gaps: `${startGaps}. ${endGaps}.${leftOutText(completion, ends)}`,
      why,
    });
  }

  const harnesses = [...new Set([...agents.values()].map((agent) => agent.harness))];
  const lines: string[] = [];
  for (const harness of harnesses) {
    const ended = judged.filter(
      (entry) =>
        entry.agent.harness === harness && entry.ends.some((end) => end.endedBy === "agent")
    );
    for (const entry of ended) {
      const taken = entry.why === "" ? "" : ` Not taken: ${entry.why}.`;
      lines.push(`GAP: ${stepName(entry.step)} (${harness}): ${entry.gaps}${taken}`);
    }
    if (ended.length === 0) lines.push(`GAP: harness ${harness}: saw no step that its agent ended`);
  }
  const real = compare(
    "c-real",
    harnesses,
    judged,
    (end) => end.endedBy === "agent",
    inputs.lowerOne
  );
  const unheld = unheldModels(judged);
  const live = compare(
    "live-at-both-reads",
    harnesses,
    judged,
    (end) => end.endedBy !== "agent",
    inputs.lowerOne
  );
  const realVerdict: Verdict = unheld.length > 0 ? "FAIL" : real.verdict;
  lines.push(...real.lines, ...unheld, ...live.lines);
  lines.push(`c-real: ${realVerdict}`, `live-at-both-reads: ${live.verdict}`);
  return { lines, code: realVerdict === "PASS" ? 0 : realVerdict === "FAIL" ? 1 : 2 };
}

if (import.meta.main) {
  let result: { lines: string[]; code: number };
  try {
    result = stepModelsCheck(process.argv.slice(2));
  } catch (error) {
    const reasons =
      error instanceof Unknown ? error.reasons : [`the comparison stopped: ${String(error)}`];
    result = {
      lines: [
        ...reasons.map((reason) => `UNKNOWN: ${reason}`),
        "c-real: UNKNOWN",
        "live-at-both-reads: UNKNOWN",
      ],
      code: 2,
    };
  }
  process.stdout.write(`${result.lines.join("\n")}\n`);
  process.exitCode = result.code;
}
