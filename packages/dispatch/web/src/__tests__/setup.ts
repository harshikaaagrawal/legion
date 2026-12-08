// The DOM this file's imports read is registered by `register-dom.ts`, the preload before this
// one: Bun's preload list is the one order that holds, and an import written first inside a file
// is not (`register-dom.ts` and package.json's `test:web` script say why).
import { afterAll, afterEach, beforeEach, expect, jest } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { timeLeft } from "@legion/test-fixtures/wait";
import { configure, getConfig } from "@testing-library/react";
// happy-dom has no IndexedDB; the store of a document's unsent edits (`@legion/proof-editor`'s
// `pending-edits.ts`) runs on this in-memory one, which keeps IndexedDB's transaction ordering.
import "fake-indexeddb/auto";
import { notifyManager } from "@tanstack/react-query";
import { resetPageGoing } from "../api/client";
import { setDispatchOrigins } from "../api/origins";
import { resetReachability } from "../api/reachability";
import { resetFormRefusals } from "../features/doc/form-refusals";
import { resetWhereThePageLeftIt } from "../features/doc/readers-place";
import { resetAnswerDrafts } from "../features/inbox/answer-drafts";
import { resetDraftStorage } from "../features/inbox/draft-store";
import { resetReplyDrafts } from "../features/inbox/reply-drafts";
import { resetPinState } from "../features/issue/pin-write";
import { resetRowReferenceReadings } from "../features/issue-page/row-references";
import { resetTimestampTick } from "../features/refs/Timestamp";
import { resetOpenedHits } from "../features/search/opened-hits";
import { resetQuotes } from "../features/threads/quote-reply";
import { resetWriteStorage } from "../features/writes/write-storage";
import { type Writes, watchWriteStores } from "../features/writes/write-store";
import { themeTokenDeclarations } from "../theme/built-css-tokens";
import {
  failOnActMessages,
  installActMessageRecorder,
  restoreQuietConsoleError,
} from "./act-warnings";
import { reportableJestDomMatchers } from "./jest-dom-matchers";
import { forgetTestAnswers, requestsThatReachedNetwork } from "./network";
import { resetRouteAnswers } from "./send-answers";

// The DOM assertions (`toBeInTheDocument`, `toHaveAttribute`, `toHaveFocus`, …): one matcher that
// says what it asks for and prints the element it read when it fails, in place of a hand-written
// read of an attribute compared with `toBe`. `jest-dom.d.ts` declares them for `bun:test`, and
// `jest-dom-matchers.ts` gives them the matcher context they build that message with, which
// `expect.extend` does not hand them in a form they can read.
expect.extend(reportableJestDomMatchers());

// Testing Library reads a global `jest` to tell whether fake timers are installed:
// `jestFakeTimersAreEnabled` (@testing-library/dom@10.4.1, dist/@testing-library/dom.esm.js:171)
// begins `if (typeof jest !== 'undefined' && jest !== null)`. Bun's `jest` is a module binding
// from `bun:test` and no global, so without this line every `waitFor` and `findBy*` under
// `jest.useFakeTimers()` takes the real-clock path and polls timers the test is holding still:
// a wait whose node is already there passes by its first synchronous check, and a wait that
// needs the clock to move can never end. That is what dispatch://INFRA-983 measured on a 2-core
// pod, where four of its files fail 16 tests without this line; on the pod this line was written
// in, nothing discriminates it, so `testing-library-fake-timers.test.tsx` holds it in place by
// asserting the global rather than by timing a wait, and says so.
(globalThis as unknown as { jest: typeof jest }).jest = jest;

// Two budgets, because a 2-core pod with its cores busy is slower than either default and a suite
// that waits on the machine reports as a defect of the change under test. One of the two is a
// flag of `package.json`'s test scripts rather than a line of this file, and both are explained
// here, since this file is what every `web/src` test loads.
//
// The per-test deadline is the `--timeout` of the command line that runs the file: 60000 on the
// `test:web` script, which runs `web/src` and which `test:web:cold` and `test:web:late-reads` run
// with one more preload, read under load and written in `package.json`'s `"//"` note, but for
// `web/src/app-sign-out.test.tsx`, which `test`'s third command runs alone through `test:web`
// with `--timeout 410000` after the script's own (Bun takes the last `--timeout` of a command
// line); and 60000 on `test:harness`, which runs `e2e/__tests__`. Bun's own default is 5000 ms,
// which a lane test failed on a 2-core pod, where it read 4.45 s idle and 6.55 s loaded: "the
// Playwright config refuses a --workers that is not the lane count", of
// `e2e/__tests__/harness-lanes.test.ts`, a file pull request #3435 later deleted. The flag
// carries it rather than a `jest.setTimeout` here,
// for two measured reasons: a preload's deadline is not dependable, since a 6 s probe in a
// directory run started by hand ended "this test timed out after 5000ms" three times of three
// with two scratch files beside it and passed with one, and what file of a run kept it and what
// file lost it did not reproduce the same way twice; and the `e2e/__tests__` lane loads no
// preload at all, so there the flag is the only deadline a row gets unless it sets its own.
// `test:web` also preloads `@legion/test-fixtures/row-deadline`, which keeps the deadline each
// row's waits end by. The flag neither cuts nor raises a deadline a row sets for itself, measured
// in both directions rather than assumed: a row carrying `}, 500)` that slept 1.2 s failed at
// 500 ms under `bun test --timeout 60000`, and a row carrying `}, 5_000)` that slept 1.2 s passed
// under `bun test --timeout 200`. So a row's own deadline takes the flag's place whether it is
// larger or smaller, and the waits below, which read the flag, would then end by a deadline the
// row does not have. That is why no row or hook under `web/src` sets one, nor calls
// `setDefaultTimeout`, but the eight rows of `useIssueDrafts.exploration.test.ts`: they share one
// exploration that takes minutes, and wait on nothing else (that file and the note say why). In
// `e2e/__tests__` a row's or a hook's own limit is a call of `rowLimit` of
// `e2e/__tests__/bounded-subprocess.ts`, read from the bounds of the children and the polls it
// waits for, or a number with its reason on the line directly above it: `e2e/row-limits.ts`
// holds every test file of that directory to that rule, and `e2e/__tests__/row-limits.test.ts`
// runs it on that lane. What lowering a flag would cut is every row of its command that sets
// none.
//
// The wait budget is set as each wait starts, from the row's own deadline. Every `waitFor` and
// `findBy*` runs inside Testing Library's `asyncWrapper` and reads `asyncUtilTimeout` as the wait
// inside it starts (@testing-library/dom@10.4.1, dist/wait-for.js: `waitForWrapper` and the
// default of `timeout`), so the wrapper below sets it from `timeLeft()`
// (`@legion/test-fixtures/wait`): the time left before the deadline the row-deadline preload
// keeps, which ends a margin before the row's `--timeout`. Every wait of a row, the second
// included, then ends before the row's guard and fails naming what it waited for, rather than as
// a bare test timeout. It chains the wrapper React Testing Library installs, which runs the wait
// outside React's act environment and drains the microtasks the wait left. It replaces one
// number for every wait whatever its row had left: Testing Library's own 1000 ms, which a loaded
// run of this suite passes while a page is still rendering (it failed `settings.test.tsx`'s own
// heading wait and `mermaid-diagrams.test.tsx`'s draw in 13 of 30 loaded runs, each time a
// different row), and then this file's 10 s, which a row's later waits could add up past its
// guard. The row-deadline preload is the last of `test:web`'s list because Bun runs the preloads'
// `afterEach` hooks in that order (measured on Bun 1.4.4): its mark after a row then follows this
// file's `jest.useRealTimers()` below, so a row that left the fake clock held still gets one.
//
// So a real-clock wait that never succeeds takes the rest of its row's deadline: about 57 s of
// `test:web`'s 60 s guard (less the margin of `guard / 20`), where this file's 10 s took 10 s. No
// cap is set, because a cap is the fixed bound this budget removes. What a run then shows was
// read on Bun 1.4.4 with `test:web`'s flags over two probe files, one whose row's `waitFor` never
// succeeded and one whose row failed at once beside a 20 s row that passed. Under `--parallel`
// each failed row prints its error and its `(fail)` line as it ends, before the summary: the row
// that failed at once was in the log at 1.8 s while its file ran on, and the waiting row printed
// at 58.8 s, its wait 57,019 ms. The same run ended at 30 s by a SIGTERM (`timeout 30`, standing
// in for a job's own limit) printed the row that had failed, then `Interrupted while still
// running:` naming the file still running and its 30 s, and no summary. So when many rows fail
// this way and the job's limit ends the run first, the log holds each row that had failed by
// then, with its error, and names each file still running, not its rows.
//
// A row's guard does not stop its body. Bun's timeout fails the row and goes on to its hooks and
// the rows after it, but nothing ends an async function the runner no longer awaits: a body its
// guard ended runs on beside them, renders into their page, unmounts theirs with its own
// `cleanup()`, holds their clock with its `jest.useFakeTimers()`, and each wait it starts reads
// the newest mark, the next row's, and takes that row's whole deadline as its own. Read on Bun
// 1.4.4, `test:web web/src` with 8 busy loops on 2 CPUs (dispatch://INFRA-3149):
// `IssueComposer.test.tsx`'s "every string the box draws, in each of its states, …" ran to its
// guard, 60,295 ms, and 13 rows after it in the file failed in 7 to 6,598 ms. A body gets to its
// guard when it is slow everywhere rather than in one wait: a wait that starts past the deadline
// has no time left, asks once and passes if its fact is already drawn, so a body whose facts hold
// at once runs on through the margin into its guard. So the wrapper refuses a wait or a user
// action that starts with no time left before its row's deadline (user-event@14.6.8 runs each
// action through the same `asyncWrapper`, dist/esm/setup/wrapAsync.js): the body stops at its
// first wait or action past the deadline, and the row fails there, at that line, inside its guard.
// What runs after the deadline is the rest of the step the body was in, which the margin holds.
// With each of that row's 54 reads of its box held 1.2 s, it ran to its guard (60,319 ms) and its
// body ran on into the 12 rows after it without the refusal; with it, it failed at its next wait
// at 57,140 ms, and at 58,099 ms under 8 busy loops, and every other row of the file passed. A
// single step that lasts past the guard is not stopped: its body still runs on after it.
//
// Under `jest.useFakeTimers()` the budget stays 10 s of *fake* time, not of the machine's, and
// does not read `timeLeft()`, which refuses a held clock: Testing Library advances the held clock
// by its polling interval until the wait succeeds or the budget passes, which spends a few
// milliseconds of real time a step, so no load moves it and it ends long before the row's real
// guard. The 10 s replaced Testing Library's 1 s here, and no row of this suite changed verdict
// for it: the files that install a clock and wait - 21 of them when dispatch://INFRA-1405
// measured this on its own tree, about twice that in the merged one - were green before it and
// after it, and a wait that used to succeed cannot start failing because it is given longer.
// What the longer advance can do is let a wait succeed that used to give up - a product timer it
// now reaches - so what the suite gave up with it is the old second as a bound: a held-clock
// `waitFor` does not catch a slowdown that stays under 10 s of fake time, and a failing one
// reports ten times slower than it did.
const FAKE_CLOCK_WAIT_BUDGET_MS = 10_000;
const reactAsyncWrapper = getConfig().asyncWrapper;
configure({
  asyncWrapper: (wait) => {
    if (jest.isFakeTimers()) {
      configure({ asyncUtilTimeout: FAKE_CLOCK_WAIT_BUDGET_MS });
      return reactAsyncWrapper(wait);
    }
    const left = timeLeft();
    if (left === 0) {
      return Promise.reject(
        new Error(
          "a wait or user action began with no time left before its row's deadline, a margin " +
            "before the row's --timeout: refused, so the row ends here, at this line, inside its guard"
        )
      );
    }
    configure({ asyncUtilTimeout: left });
    return reactAsyncWrapper(wait);
  },
});

// A route a test answers - `answerRoute` above this seam, `answerRequests` at it - is that test's:
// the next test answers its own.
afterEach(resetRouteAnswers);
afterEach(forgetTestAnswers);

class WebSocketStub {
  binaryType = "arraybuffer";
  identifier = 0;
  readyState = 0;

  addEventListener(..._args: unknown[]): void {}

  close(): void {
    this.readyState = 3;
  }

  removeEventListener(..._args: unknown[]): void {}

  send(..._args: unknown[]): void {}
}

globalThis.WebSocket = WebSocketStub as unknown as typeof WebSocket;

// happy-dom loads no style sheet, so a script that reads a colour token's value off the root
// element (`theme/color-tokens.ts`: a collaborator's presence colour, the delivery charts) would
// read "" in every unit test. The tokens such a script reads are those of `styles.css`'s
// `@theme static` block, so each of them is set on the root element's own style, with the light
// scheme's value as that block declares it: read from the style sheet itself, so no test keeps a
// copy of a value. They are set as this file loads, for what a test file's module scope reads,
// and again before each row, since a row may set one of its own or remove one. Only a token
// whose value differs is written: each write rewrites the root element's `style` attribute.
const STATIC_COLOR_TOKENS: readonly (readonly [property: string, value: string])[] =
  themeTokenDeclarations(readFileSync(join(import.meta.dir, "..", "styles.css"), "utf8"))
    .filter(({ block }) => block === "@theme static")
    .map(({ property, value }) => [property, value] as const);
function setStaticColorTokens(): void {
  const style = document.documentElement.style;
  for (const [property, value] of STATIC_COLOR_TOKENS) {
    if (style.getPropertyValue(property) !== value) style.setProperty(property, value);
  }
}
setStaticColorTokens();
beforeEach(setStaticColorTokens);

// A failing assertion prints the values it compared, and happy-dom's DOM nodes print as their
// whole object graph - megabytes for one element, which buries or replaces the failure. Nodes
// print as their own markup instead. Bun asks a value for this only when a single-value matcher
// reports (`toBe`, `toBeNull`, `toBeUndefined`, `toContain`); the diff matchers
// (`toEqual`, `toStrictEqual`, `toMatchObject`, `toHaveBeenCalledWith`) and snapshots walk the
// object themselves and ignore it, so compare a node with `toBe` or map it to a string first.
Object.defineProperty(Node.prototype, Bun.inspect.custom, {
  configurable: true,
  value(this: Node): string {
    // A document has no markup and an empty `textContent`, so the node name is what is left to
    // print for one.
    return this instanceof Element
      ? this.outerHTML
      : `${this.nodeName} ${JSON.stringify(this.textContent)}`;
  },
  writable: true,
});

// TanStack batches observer notifications through a scheduler that happy-dom does not
// drive promptly; flushing synchronously keeps query updates inside React's act() scope
// so assertions after setQueryData do not wait on a stalled timer.
notifyManager.setScheduler((callback) => callback());

// Ask-reply and ask-answer drafts live in module-level stores that outlive every render, so a
// draft one test leaves behind would pre-fill the next test's composer or answer box for the
// same ask id. A refusal of Approve for the form of The Spec is kept in one too
// (`form-refusals.ts`), which would show on the next test's card of that ask id.
// What every draft store kept in the tab's storage goes too, the composers' own with it: their
// stores go with the test's query client, and the next test's sign-in would take it up.
afterEach(resetReplyDrafts);
afterEach(resetAnswerDrafts);
afterEach(resetDraftStorage);
afterEach(resetFormRefusals);

// A write a test leaves out keeps writing what it keeps, and the next test's signed-in app would
// take it up again (`Writes.resume`): each test's are let go, their trying stopped first, since a
// store outlives its test and would go on retrying into the tests and files after it
// (`watchWriteStores`). Without this, one process running every file leaves writes retrying into
// later files - sends to an agent session (`POST /api/v1/agents/<session>/messages`) and asks'
// answers (`POST /api/v1/asks/<id>/answer`), in numbers that vary from run to run - and each is
// a request no handler answers (`network.ts`), which fails whichever test is running then. So is
// the issue state the last pin answered let go, which the next pin would otherwise write over.
const madeStores = new Set<Writes>();
watchWriteStores((store) => madeStores.add(store));
afterEach(() => {
  for (const store of madeStores) store.clear();
  madeStores.clear();
});
afterEach(resetWriteStorage);
afterEach(resetPinState);
// Whether Dispatch could be reached is the page's to learn afresh: a request one test failed would
// otherwise make the next test's first answer start every waiting write's backoff over.
afterEach(resetReachability);
// So is whether the page went: a row that tells the page it goes (`pagehide`) ends no page, and
// the next row's writes would else all be sent as the page goes (`api/client.ts`'s `pageGoing`).
afterEach(resetPageGoing);
// So is an opened hit's retry (`features/search/opened-hits.ts`), which outlives the bar on purpose
// and so outlives the row that opened the hit: a retry still waiting would be sent in the next row,
// where nothing answers it.
afterEach(resetOpenedHits);
// The origins a whoami answer named are the page's for every later read (`origins.ts`): a test
// whose fake whoami named a second origin would otherwise have the next test read its links
// against it.
afterEach(() => setDispatchOrigins([]));
// Every `<Timestamp>` shares one tick (`Timestamp.tsx`) that outlives the row that armed it, and a
// tick a row did not start must not land in another row as an update outside act. One armed on a
// fake clock the row put back never fires and would leave the tick marked as armed, so no later
// `<Timestamp>` would tick. `clearTimeout` clears a timer of either clock (measured on Bun 1.4.4),
// so this reset needs no place relative to the clock restore below.
afterEach(resetTimestampTick);
// What a page records about itself outlives the test that drew the page, and is that test's
// alone: where the page's own place-keeping last left the window (`readers-place.ts`), which a
// row whose own scroll puts the window there would read as the page's. Each record that a part of
// the page holds only while it is mounted - the reader's scroll and press - is let go by that part
// as it unmounts, and needs nothing here.
afterEach(resetWhereThePageLeftIt);
// A quote no reply box has taken yet (`quote-reply.ts`) is kept by the name of the box's send,
// which a thread's id names. Rows draw their threads under the same ids, so a quote one row handed
// to a box that never mounted would land in the next row's box of that name.
afterEach(resetQuotes);
// Each text a row reads is kept in one module-level cache (`row-references.ts`), and so is the id of
// each list of keys it was read against. A rerun of the file keeps both with the module: a row that
// counts the readings it makes found its texts read by the run before and counted fewer reads than
// it made (19 of 20 reruns of one seed failed). Each row starts with neither. The reset runs before
// each row as well as after it, because a file's own `afterEach` that throws skips every later
// `afterEach` of that row, this preload's included (the hook order below).
beforeEach(resetRowReferenceReadings);
afterEach(resetRowReferenceReadings);

// A fake clock a test installed is put back here as well as in that test's own `finally` or its
// file's `afterEach`, because Bun keeps it across files: a test that installs it and then fails
// before its `try` - an awaited helper of its own, say - would otherwise leave every later test
// in the process, and every later file, with timers that never fire, so one regression reads as
// timeouts everywhere and the real failure is buried. This runs after the resets above it and
// before the checks at the end of this file, which stand last for the reason given there, and
// `useRealTimers` on a test that installed nothing does nothing.
afterEach(() => {
  jest.useRealTimers();
});

// A spy of `quietConsoleError` a row did not restore itself is put back here, as a fake clock is
// just above: one left in place would keep `console.error` quiet for the hooks that run before
// the next row. It runs before the network report and the act check below, either of whose throws
// would otherwise skip it.
afterEach(restoreQuietConsoleError);

// A row in which React printed an act message fails with what React printed (`act-warnings.ts`).
// The hook order this rests on, measured on Bun 1.4.4: after a row, its file's `afterEach` hooks
// run and then this preload's, in the order they were registered, and an `afterEach` that throws
// skips every later `afterEach` of that row. A file's `afterAll` runs before this preload's, and a
// preload `afterAll` that throws is reported as `(fail) (unnamed)` under the file and skips every
// preload `afterAll` after it.
//
// So the `afterEach` below, the preload's last, runs the network report and then the act check,
// and throws what failed, as one error when both did: as two `afterEach` hooks, the first to throw
// would skip the other. Placed earlier, a check that throws would leave the next row what every
// reset above clears, the fake clock and the quiet spy. That hook charges an act message to the
// row that printed it, that row's earlier `afterEach` hooks included. A message printed between
// two rows, or in a row whose check was skipped because one of the file's own `afterEach` hooks
// threw first, is charged to the next row, hence "in or before this row"; the failure's test
// frames still point at the code that printed it. A message printed after the last row's check,
// or in a last row whose check was skipped, fails the file through the `afterAll` below, hence
// "in or after this file's last row".
//
// That `afterAll` runs the same checks, once per file under `--parallel`, which `test:web` passes;
// a plain `bun test` over several files runs it once, at the end of the run. Keep this block the
// last of the file, so its checks run after every other hook of this file and its throws skip
// none of them: a hook added later goes above it. One `afterEach` still runs after the one below:
// the row-deadline preload's mark of the row's end, since that preload is the last of
// `test:web`'s list (the wait budget above says why). A throw here skips that mark, as a
// preload's `afterEach` that throws skips the next preload's (measured on Bun 1.4.4; the mark
// that preload's `beforeEach` registers for the end of the row's body still ran, before the
// file's hooks). After a row these checks failed, a hook that runs before the next row's start
// mark - a `describe`'s `beforeAll` - then counts its waits from an earlier mark (the end of that
// row's body, or its start where the row held the fake clock), so they end earlier than its own
// clock would allow, never later.
//
// The `beforeEach` puts back a spy of `quietConsoleError` that the row before left in place
// because one of that row's own `afterEach` hooks threw before the one beside the clock restore
// ran.
installActMessageRecorder();
beforeEach(restoreQuietConsoleError);

// A request answered by nothing fails its test (`network.ts`), even one a page swallowed in a
// `catch`, through the `afterEach` below; one made after the file's last test - a write loop's
// retry, which no test is left to fail - fails the file, through the `afterAll` beside it.
const reportReachedNetwork = () => {
  const reached = requestsThatReachedNetwork();
  if (reached.length === 0) return;
  throw new Error(`requests reached the network, answered by nothing: ${reached.join(", ")}`);
};

/** Runs the network report and then the act check, which charges what it found to `where`, and
 *  throws what failed: one error when both did. */
function runChecks(where: string): void {
  const failures: Error[] = [];
  for (const check of [reportReachedNetwork, () => failOnActMessages(where)]) {
    try {
      check();
    } catch (failure) {
      failures.push(failure as Error);
    }
  }
  if (failures.length > 1) throw new Error(failures.map((failure) => failure.message).join("\n"));
  if (failures.length === 1) throw failures[0];
}
afterEach(() => runChecks("in or before this row"));
afterAll(() => runChecks("in or after this file's last row"));
