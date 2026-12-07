/**
 * `bun scripts/tree-signals/cli.ts <root>|--all [--db <path>]`: a tree's active signals, newest
 * first, from the listener's store alone. Exits 1 when the last full read is over 2 hours old.
 */
import { parseArgs } from "node:util";
import { config } from "./read";
import { RULES } from "./signals";
import { DB_PATH, Store } from "./store";

/** The command's output for `roots`, and whether the last full read is fresh enough. */
export function render(store: Store, roots: string[], now = new Date()) {
  const last = store.lastRead("all");
  const age = last ? (now.getTime() - Date.parse(last.at)) / 3_600_000 : Infinity;
  const lines = [
    last
      ? `Last full read ${last.at} (${age.toFixed(1)}h ago, ${last.points} points); unknown facts now: ${store.unknowns()}`
      : "No full read in the store yet.",
  ];
  if (age > 2) lines.push("STALE: the last full read is over 2 hours old; the signals below may be out of date.");
  for (const root of roots) {
    const active = store.activeSignals(root);
    lines.push("", `${root} (${config.dispatchWeb}/${root}): ${active.length} active`);
    for (const s of active) {
      const [repo, number] = s.item.split("#");
      const link = number ? `https://github.com/${repo}/pull/${number}` : `${config.dispatchWeb}/${s.item}`;
      lines.push(
        `  ${s.rule} ${RULES[s.rule].name}  ${link}`,
        `     ${s.numbers}; started ${s.startedAt}${s.least ? " (since at least)" : ""}`,
        `     advice: ${RULES[s.rule].advice}`
      );
    }
  }
  return { text: lines.join("\n"), fresh: age <= 2 };
}

if (import.meta.main) {
  const { values, positionals } = parseArgs({ args: Bun.argv.slice(2), allowPositionals: true, options: { all: { type: "boolean" }, db: { type: "string" } } });
  const roots = values.all ? config.roots : positionals;
  if (roots.length === 0 || roots.some((r) => !config.roots.includes(r))) {
    console.error(`usage: cli.ts <root>|--all [--db <path>]; roots: ${config.roots.join(" ")}`);
    process.exit(2);
  }
  const store = new Store(values.db ?? DB_PATH);
  const { text, fresh } = render(store, roots);
  console.log(text);
  store.close();
  process.exit(fresh ? 0 : 1);
}
