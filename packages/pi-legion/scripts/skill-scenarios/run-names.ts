// run-names.ts: the grammar of a run's name, the one place every reader of a run's name takes it
// from. rig.sh's run_name names each run `<scenario>[-<case>]-<label>-<n>`, and its link in the
// map carries that name (rig.sh's header, "the map"). A scenario, a case and a label may each hold
// a hyphen, so a name is read from the front: the longest scenario it starts with, then, for a
// scenario of RUN_CASES, the longest of its cases, and the rest up to the number is the label.
//   bun run-names.ts fields <name>
//     prints runFields(<name>) as JSON, its case null for a name of a scenario of RUN_CASES that
//     names none of its cases, or null for a name of no run. rig.sh's run_name refuses each name it
//     would make that this reads as other fields than it meant.
import {
  BET2518_KINDS,
  FAMILIES,
  OWNER_WALK_FORMS,
  OWNER_WALK_KINDS,
  SEPARATE_POD_KINDS,
} from "./scored-runs-contracts";

/** Every scenario score.ts scores from a batch (`rig.sh batch`, cmd_batch's list). */
export const BATCH_SCENARIOS = [
  "ask-on-message",
  "measure-before-ask",
  "tester-proof",
  "brainstorm",
  "askgate",
  "spec-writing",
  "spec-rewrite",
] as const;
export type BatchScenario = (typeof BATCH_SCENARIOS)[number];
/** Whether `scenario` is one score.ts scores from a batch. */
export function isBatchScenario(scenario: string): scenario is BatchScenario {
  return (BATCH_SCENARIOS as readonly string[]).includes(scenario);
}

/** The scored scenarios (`rig.sh batch-scored`): score.ts scores each run of one alone (`score.ts
 * runs <runs dir> --run <name>`), through scored-runs.ts. */
export const SCORED_SCENARIOS: readonly string[] = ["owner-walk", "separate-pod", "controller-p0", "bet2518"];

/** Every case rig.sh's run_askgate has a prompt for (SKILL_SCENARIOS_ASKGATE_CASE). */
export const ASKGATE_CASES = [
  "facts",
  "link",
  "upload",
  "nochange",
  "nochange-rebuttal",
  "nochange-block",
  "untried",
  "tried",
] as const;
/** The cases of owner-walk, `<kind>-<form>-<family>` (owner-walk.ts parseOwnerWalkCase). */
const OWNER_WALK_CASES = OWNER_WALK_KINDS.flatMap((kind) =>
  OWNER_WALK_FORMS.flatMap((form) => FAMILIES.map((family) => `${kind}-${form}-${family}`))
);

/** The scenarios whose run's name carries a case before its label, each with its cases. */
export const RUN_CASES: Readonly<Record<string, readonly string[]>> = {
  askgate: ASKGATE_CASES,
  "owner-walk": OWNER_WALK_CASES,
  "separate-pod": SEPARATE_POD_KINDS,
  "controller-p0": FAMILIES,
  bet2518: BET2518_KINDS,
};

/** A run's name read into its fields. */
export interface RunFields {
  readonly scenario: string;
  /** Its case: one of RUN_CASES[scenario], "" for a scenario whose runs carry none, and undefined
   * for a name of a scenario of RUN_CASES that names none of its cases. */
  readonly case: string | undefined;
  readonly label: string;
  readonly n: number;
}

const longestFirst = (names: readonly string[]) => names.toSorted((a, b) => b.length - a.length);
const SCENARIOS_LONGEST_FIRST = longestFirst([...BATCH_SCENARIOS, ...SCORED_SCENARIOS]);

/** The fields of a run's name, `<scenario>[-<case>]-<label>-<n>`, or undefined for a name of no
 * scenario rig.sh runs, or one with no label or no number. A label that starts like a case's tail
 * is read wrong (under case nochange, the label block-x reads as case nochange-block and label x),
 * so rig.sh's run_name refuses to make such a name. */
export function runFields(name: string): RunFields | undefined {
  const numbered = /^(.+)-(\d+)$/.exec(name);
  if (numbered === null) return undefined;
  const [, stem = "", number = ""] = numbered;
  const n = Number(number);
  const scenario = SCENARIOS_LONGEST_FIRST.find((known) => stem.startsWith(`${known}-`));
  if (scenario === undefined) return undefined;
  const rest = stem.slice(scenario.length + 1);
  const cases = RUN_CASES[scenario];
  if (cases === undefined) return { scenario, case: "", label: rest, n };
  const runCase = longestFirst(cases).find(
    (known) => rest.startsWith(`${known}-`) && rest.length > known.length + 1
  );
  return runCase === undefined
    ? { scenario, case: undefined, label: rest, n }
    : { scenario, case: runCase, label: rest.slice(runCase.length + 1), n };
}

/** The scenario a run's row is counted under: `<scenario>:<case>` for a run with a case, so the
 * counts are per case and label, and the scenario alone for one with none. */
export function rowScenario(fields: RunFields): string {
  return fields.case ? `${fields.scenario}:${fields.case}` : fields.scenario;
}

if (import.meta.main) {
  const [command, name, ...rest] = Bun.argv.slice(2);
  if (command !== "fields" || name === undefined || rest.length > 0) {
    console.error("usage: run-names.ts fields <name>");
    process.exit(2);
  }
  const fields = runFields(name);
  console.log(
    JSON.stringify(fields === undefined ? null : { ...fields, case: fields.case ?? null })
  );
}
