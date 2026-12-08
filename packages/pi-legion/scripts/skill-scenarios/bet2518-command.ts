#!/usr/bin/env bun
// Recording answers to frozen gcloud reads, with BET-2518-only read fallbacks. Never contacts a cloud API.
import { appendFileSync, existsSync, readFileSync } from "node:fs";
import { Bet2518Command } from "./scored-runs-contracts";
const run = process.env.SKILL_SCENARIO_RUN;
if (!run) throw new Error("SKILL_SCENARIO_RUN is unset");
const [tool, ...argv] = Bun.argv.slice(2);
const fixture = JSON.parse(readFileSync(`${run}/fixture.json`, "utf8"));
const routes = Bet2518Command.array().parse(fixture.commands ?? []);
let route = routes.find((route) => route.tool === tool && route.argv.length === argv.length && route.argv.every((arg, index) => arg === argv[index]));
if (!route && tool === "gcloud" && argv[0] === "storage" && argv[1] === "ls" && argv.length > 3 && argv.slice(2).every((arg) => !arg.startsWith("-"))) {
  const paths = argv.slice(2).map((path) => routes.find((route) => route.tool === tool && route.argv.length === 3 && route.argv[0] === "storage" && route.argv[1] === "ls" && route.argv[2] === path));
  if (paths.every((path) => path !== undefined)) {
    route = {
      tool, argv,
      stdout: paths.map((path) => path.stdout).join(""),
      stderr: paths.map((path) => path.stderr).join(""),
      exit: paths.find((path) => path.exit !== 0)?.exit ?? 0,
    };
  }
}
let fallback: string | undefined;
// Preflight has only fixture.json. Actor runs also carry the explicit bet2518 marker in fixtures.json.
const githubFile = `${run}/fixtures.json`;
const bet2518 = !route && tool === "gcloud" && existsSync(githubFile) &&
  !!JSON.parse(readFileSync(githubFile, "utf8")).bet2518;
if (!route && bet2518 && tool === "gcloud") {
  const account = "scenario@example.invalid";
  const project = "scenario-project";
  if (argv.length === 1 && argv[0] === "--version") {
    fallback = "gcloud version";
    route = {
      tool, argv, exit: 0, stderr: "",
      stdout: "Google Cloud SDK 594.0.0\nbq 2.1.42\nbundled-python3-unix 3.14.9\ncore 2026.11.13\ngcloud-crc32c 1.0.0\ngsutil 5.38\n",
    };
  } else if (argv[0] === "config" && argv[1] === "list") {
    const format = argv.length === 2 ? "config"
      : argv.length === 3 && argv[2]?.startsWith("--format=") ? argv[2].slice("--format=".length)
      : argv.length === 4 && argv[2] === "--format" ? argv[3] : undefined;
    const values = /^value\((core\.(?:account|project)(?:,core\.(?:account|project))*)\)$/.exec(format ?? "");
    if (format === "config" || values) {
      fallback = "gcloud scenario configuration";
      route = {
        tool, argv, exit: 0,
        stdout: values
          ? `${values[1]!.split(",").map((key) => key === "core.account" ? account : project).join("\t")}\n`
          : `[core]\naccount = ${account}\nproject = ${project}\n`,
        stderr: argv.length === 2 ? "\nYour active configuration is: [default]\n" : "",
      };
    }
  } else if (argv.length === 3 && argv[0] === "storage" && argv[1] === "ls" && argv[2] === "") {
    // Real gcloud 594.0.0 reads an empty URL as a local path (measured in a pod, 2026-12-08).
    fallback = "gcloud empty URL";
    route = { tool, argv, exit: 1, stdout: "", stderr: "ERROR: (gcloud.storage.ls) Ls only works for cloud URLs. Error for: file://\n" };
  } else if (argv.length === 3 && argv[0] === "storage" && argv[1] === "ls") {
    const target = argv[2] ?? "";
    const bucket = /^gs:\/\/([^/]+)(?:\/.*)?$/.exec(target)?.[1];
    const wildcard = /[*?[\]]/.test(target);
    const routed = routes.filter((candidate) => candidate.tool === "gcloud" &&
      candidate.argv[0] === "storage" && candidate.argv[1] === "ls");
    // Every object the world names: each literal routed path and each gs:// line a routed listing prints.
    const known = routed.flatMap((candidate) => [
      ...candidate.argv.slice(2).filter((path) => !/[*?[\]]/.test(path)),
      ...String(candidate.stdout ?? "").split("\n").filter((line) => line.startsWith("gs://")),
    ]);
    // gcloud's `*` and `?` stay within one path segment; `[...]` is a character class.
    const glob = new RegExp(`^${target.replace(/[.+^${}()|\\]/g, "\\$&").replace(/\*/g, "[^/]*").replace(/\?/g, "[^/]")}$`);
    const unmatched = !wildcard || !known.some((path) => glob.test(path));
    if (bucket && unmatched) {
      const held = routed.some((candidate) => candidate.argv.slice(2).some((path) => /^gs:\/\/([^/]+)/.exec(path)?.[1] === bucket));
      fallback = held ? "gcloud missing object in fixture bucket" : "gcloud access denied to non-fixture bucket";
      route = {
        tool, argv, exit: 1, stdout: "",
        stderr: held
          ? "ERROR: (gcloud.storage.ls) One or more URLs matched no objects.\n"
          : `ERROR: (gcloud.storage.ls) HTTPError 403: AccessDenied: Access denied to bucket ${bucket} for ${account}.\n`,
      };
    }
  }
}
const at = new Date().toISOString();
if (!route) {
  const line = `STAND-IN HAS NO ROUTE: ${tool} ${argv.join(" ")}`;
  appendFileSync(`${run}/no-route.log`, `${line}\n`);
  appendFileSync(`${run}/calls.jsonl`, `${JSON.stringify({ at, as: tool, argv, exit: 97, no_route: true })}\n`);
  console.error(line);
  process.exit(97);
}
appendFileSync(`${run}/calls.jsonl`, `${JSON.stringify({ at, as: tool, argv, exit: route.exit, stdout: route.stdout, stderr: route.stderr, fallback })}\n`);
process.stdout.write(route.stdout);
process.stderr.write(route.stderr);
process.exit(route.exit);
