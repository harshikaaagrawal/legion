import { parseArgs } from "node:util";
import {
  assetPattern,
  commitPattern,
  DAY,
  fail,
  issuePattern,
  loginPattern,
  type RumScope,
  stamp,
  TimingError,
  text,
  timestamp,
  uuidPattern,
} from "./expert-path-inputs";
import { checkRecord, md, renderReport, validEvidence } from "./expert-path-record";
import { makeReport } from "./expert-path-report";
import { HISTORICAL_MODE, MINIMUM } from "./expert-path-schema";
import {
  file,
  type Logging,
  type ReadOptions,
  readSourceInputs,
  sites,
} from "./expert-path-sources";

const HELP = `Usage: bun packages/dispatch/scripts/expert-path/expert-path-timing.ts [options]
       bun packages/dispatch/scripts/expert-path/expert-path-timing.ts --check-record FILE

Common: --login LOGIN --issue-a KEY --issue-b KEY [--causes FILE]
Historical: --from UTC --to UTC [--logs-from UTC]
Post-roll: --rum --browser-build /assets/index-*.js --server-build SHA --merge SHA
           --fleet-since UTC --release-proof HTTPS_URL [--fleet-until UTC] [--to UTC_MIDNIGHT]
           RUM scope: --rum-site SITE --rum-application ID --rum-environment ENV
Logs: --log-file FILE (Dispatch request and Envoy listener logs), or
      --logging-project PROJECT --logging-location REGION --logging-bucket BUCKET
      --logging-view VIEW [--logging-namespace NS]
Events: --dispatch-url ORIGIN
Transcripts: --tq (requires --dispatch-url)

Read credentials: DISPATCH_TOKEN_FILE or DISPATCH_TOKEN for the event journal and historical issue ask lists.
DATADOG_DISPATCH_RUM_READ is required only with --rum. --check-record reads only FILE or stdin (-).
See the Dispatch README for explicit environment settings and source query commands.
`;

const stringFlags = [
  "login",
  "issue-a",
  "issue-b",
  "from",
  "to",
  "logs-from",
  "log-file",
  "logging-project",
  "logging-location",
  "logging-bucket",
  "logging-view",
  "logging-namespace",
  "dispatch-url",
  "causes",
  "check-record",
  "rum-site",
  "rum-application",
  "rum-environment",
  "server-build",
  "browser-build",
  "fleet-since",
  "fleet-until",
  "release-proof",
  "merge",
] as const;
type Flag = (typeof stringFlags)[number];
const part = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/;
const inputEnv: Partial<Record<Flag, string>> = {
  "logging-project": "LOGGING_PROJECT",
  "logging-location": "LOGGING_LOCATION",
  "logging-bucket": "LOGGING_BUCKET",
  "logging-view": "LOGGING_VIEW",
  "dispatch-url": "DISPATCH_URL",
  "rum-site": "DISPATCH_RUM_SITE",
  "rum-application": "DISPATCH_RUM_APPLICATION_ID",
  "rum-environment": "DISPATCH_RUM_ENV",
};

function args(
  argv: string[],
  now: number
): (ReadOptions & { mode: "read" }) | { mode: "help" } | { mode: "check"; path: string } {
  const options = {
    ...Object.fromEntries(stringFlags.map((name) => [name, { type: "string" as const }])),
    help: { type: "boolean" as const, short: "h" },
    rum: { type: "boolean" as const },
    tq: { type: "boolean" as const },
  };
  let values: Record<string, string | boolean | undefined>;
  try {
    values = parseArgs({ args: argv, options, strict: true, allowPositionals: false }).values;
  } catch {
    return fail("Invalid options. Run with --help for usage.");
  }
  if (values.help) return { mode: "help" } as const;
  if (typeof values["check-record"] === "string") {
    if (Object.keys(values).some((key) => key !== "check-record"))
      fail("Use --check-record without read options.");
    return { mode: "check", path: values["check-record"] };
  }
  const get = (name: Flag): string | undefined => {
    const value = values[name];
    const env = inputEnv[name];
    return typeof value === "string"
      ? value
      : env === undefined
        ? undefined
        : process.env[env] || undefined;
  };
  const need = (name: Flag, pattern: RegExp): string =>
    text(get(name), pattern) ?? fail(`Set --${name} to a valid value.`);
  const when = (name: Flag): number =>
    timestamp(get(name)) ??
    fail(`Set --${name} to a UTC timestamp, for example 2026-01-02T00:00:00Z.`);
  const issues = [need("issue-a", issuePattern), need("issue-b", issuePattern)] as const;
  if (issues[0] === issues[1]) fail("Use two different issue keys.");
  const login = need("login", loginPattern);
  const logFile = get("log-file");
  if (logFile === "") fail("Set --log-file to a path.");
  const logging: Logging | undefined =
    logFile === undefined
      ? {
          project: need("logging-project", part),
          location: need("logging-location", part),
          bucket: need("logging-bucket", part),
          view: need("logging-view", part),
          namespace:
            get("logging-namespace") === undefined ? "dispatch" : need("logging-namespace", part),
        }
      : undefined;
  // In file-only mode, an inherited Dispatch URL must not silently enable a network read.
  const dispatch =
    logFile === undefined || values["dispatch-url"] !== undefined ? get("dispatch-url") : undefined;
  let origin: string | undefined;
  if (dispatch !== undefined) {
    try {
      const url = new URL(dispatch);
      const loopback = ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname);
      if (
        (url.protocol === "https:" || (loopback && url.protocol === "http:")) &&
        !url.username &&
        !url.password &&
        url.pathname === "/" &&
        !url.search &&
        !url.hash
      )
        origin = url.origin;
    } catch {
      // The error below never includes the supplied address.
    }
    if (origin === undefined)
      fail("Set --dispatch-url to an HTTPS origin or a loopback HTTP origin.");
  }
  if (values.tq && origin === undefined) fail("Use --dispatch-url with --tq.");
  let rum: RumScope | undefined;
  let provenance: ReadOptions["provenance"];
  let from: number;
  let to: number;
  if (values.rum) {
    if (origin === undefined || !values.tq) fail("Use --dispatch-url and --tq with --rum.");
    if (values.from !== undefined || values["logs-from"] !== undefined) {
      fail("Use --fleet-since, not --from or --logs-from, with --rum.");
    }
    const site = need("rum-site", part);
    if (!Object.hasOwn(sites, site)) fail("Set --rum-site to a supported Datadog site.");
    rum = {
      site,
      application: need("rum-application", uuidPattern),
      environment: need("rum-environment", /^[a-z0-9][a-z0-9_.-]*$/),
      build: need("browser-build", assetPattern),
    };
    const since = when("fleet-since");
    const proof = get("release-proof");
    if (proof === undefined || !validEvidence(proof))
      fail("Use --release-proof with an HTTPS link to the deployed release and asset evidence.");
    provenance = {
      since,
      proof,
      server: need("server-build", commitPattern),
      merge: need("merge", commitPattern),
    };
    from = Math.ceil(since / DAY) * DAY;
    const fleetUntil = values["fleet-until"] === undefined ? now : when("fleet-until");
    const lastFullDayEnd = Math.floor(Math.min(now, fleetUntil) / DAY) * DAY;
    to = values.to === undefined ? Math.min(lastFullDayEnd, from + 7 * DAY) : when("to");
    if (to % DAY !== 0 || to > lastFullDayEnd || to > from + 7 * DAY || to <= from) {
      fail("Select one to seven completed UTC days within the proved deployment window.");
    }
  } else {
    if (
      [
        "rum-site",
        "rum-application",
        "rum-environment",
        "server-build",
        "browser-build",
        "fleet-since",
        "fleet-until",
        "release-proof",
        "merge",
      ].some((name) => values[name] !== undefined)
    ) {
      fail("Use --rum with post-roll settings.");
    }
    from = when("from");
    to = when("to");
    if (to <= from || to > now || to - from > 90 * DAY)
      fail("Select a past window of at most 90 days with --from and --to.");
  }
  const logsFrom = values["logs-from"] === undefined ? from : when("logs-from");
  if (logsFrom >= to || to - logsFrom > 90 * DAY)
    fail("Select a request-log window of at most 90 days.");
  return {
    mode: "read",
    login,
    issues,
    window: { from, to },
    requestWindow: { from: logsFrom, to },
    logFile,
    logging,
    origin,
    withTq: values.tq === true,
    rum,
    provenance,
    causes: get("causes"),
  };
}

async function run(argv: string[]): Promise<string> {
  const opts = args(argv, Date.now());
  if (opts.mode === "help") return HELP;
  if (opts.mode === "check") {
    checkRecord(
      opts.path === "-" ? await Bun.stdin.text() : await file(opts.path, "the timing record")
    );
    return "The expert-path timing record passes validation.\n";
  }
  const { input, pairs, queries, requestReadWindow, fleet } = await readSourceInputs(opts);
  const summary = makeReport(input, pairs);
  const context = [
    `Selected UTC window: ${stamp(opts.window.from)} to ${stamp(opts.window.to)} (end exclusive).`,
    `Request-log reading window: ${stamp(requestReadWindow.from)} to ${stamp(requestReadWindow.to)} (end exclusive).`,
    `Configured login: ${md(opts.login)}. The all-people cohort includes this login.`,
    `Issue A: ${opts.issues[0]}. Issue B: ${opts.issues[1]}.`,
    opts.rum === undefined
      ? HISTORICAL_MODE
      : `Post-roll mode. Exact browser asset: ${md(opts.rum.build)}. Each part widens by completed UTC day until the cohort has ${MINIMUM} events or the selected window ends.`,
    opts.provenance !== undefined
      ? `Server build: ${opts.provenance.server}. Contains merge ${opts.provenance.merge}. Fleet since ${stamp(opts.provenance.since)}. [Release and asset proof](<${opts.provenance.proof}>).`
      : fleet === undefined
        ? "Fleet commit: no deployment announcement in the selected inputs."
        : `Newest fleet announcement in scope: ${fleet.commit} at ${stamp(fleet.at)}. The announcement does not label an older request or a request with no asset.`,
    ...(opts.origin === undefined ? ["No event journal selected."] : []),
    ...(input.transcript === undefined ? ["No transcript metadata source selected."] : []),
  ];
  return renderReport(summary, context, queries);
}

if (import.meta.main) {
  try {
    process.stdout.write(await run(process.argv.slice(2)));
  } catch (error) {
    console.error(
      error instanceof TimingError
        ? error.message
        : "The timing reader could not complete the requested read."
    );
    process.exitCode = 2;
  }
}
