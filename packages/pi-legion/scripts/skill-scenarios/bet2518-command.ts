#!/usr/bin/env bun
// Exact, recording answers to frozen gcloud reads. Never invokes a cloud CLI or a network API.
import { appendFileSync, readFileSync } from "node:fs";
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
const at = new Date().toISOString();
if (!route) {
  const line = `STAND-IN HAS NO ROUTE: ${tool} ${argv.join(" ")}`;
  appendFileSync(`${run}/no-route.log`, `${line}\n`);
  appendFileSync(`${run}/calls.jsonl`, `${JSON.stringify({ at, as: tool, argv, exit: 97, no_route: true })}\n`);
  console.error(line);
  process.exit(97);
}
appendFileSync(`${run}/calls.jsonl`, `${JSON.stringify({ at, as: tool, argv, exit: route.exit, stdout: route.stdout, stderr: route.stderr })}\n`);
process.stdout.write(route.stdout);
process.stderr.write(route.stderr);
process.exit(route.exit);
