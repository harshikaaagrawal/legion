/** `bun e2e/visual-seed.ts <path>`: empties this stack's database, writes the review corpus into
 *  it, and saves the ids that corpus made as JSON at `<path>`.
 *
 *  It runs on the HOST, under `bun`, inside the stack `e2e/harness-up.ts` started: `e2e/seed.ts`
 *  and `e2e/delivery-seed.ts` reach the `psql` binary (`e2e/psql.ts`), and the pinned Playwright
 *  image carries none. The container that takes the shots reads this file instead of seeding -
 *  `DISPATCH_E2E_VISUAL_SEED` names it there - so the visual specs import nothing that reaches
 *  `./psql`. `e2e/visual-run.sh` is what runs the two halves in order.
 *
 *  One seed serves the whole run: the rows of `e2e/visual.e2e.ts` reset nothing and seed
 *  nothing, so the corpus every baseline was taken against is the corpus this entry wrote
 *  once. */
import { writeFileSync } from "node:fs";

import { sql } from "./psql";
import type { VisualSeed } from "./review-routes";
import { seedReviewRoutes } from "./review-seed";
import { resetDatabase } from "./seed";

const path = process.argv[2];
if (path === undefined) {
  console.error("usage: bun e2e/visual-seed.ts <path to write the seed JSON to>");
  process.exit(2);
}

await resetDatabase();
// No Playwright row runs this seed, so no expect timeout applies; 15 s is far above the 230 ms
// the Inbox was read settling in (the sampler e2e/workspace.ts cites), so only a seed that does
// not settle fails it.
const seedBoundMs = 15_000;
const seed = await seedReviewRoutes({ boundMs: seedBoundMs });

// Refresh planner statistics before the visual rows start: the harness database starts from an
// unanalysed template, so without ANALYZE the ask backlink count inside GET /api/v1/inbox scans
// block tuples in a nested loop for 5 to 7 s per read until autovacuum catches up.
await sql("ANALYZE");

// A write that fails is the whole run's failure and not the container's: without this file every
// row of the visual spec skips itself, and the run would pass having compared nothing. So the
// message names the path and the status is non-zero.
try {
  // `seededAt` is what lets every row pin its page clock to a fixed moment just after this
  // corpus was written, so a relative label reads the same whatever the run's own pace
  // (e2e/visual.e2e.ts says why that matters, and why a mask does not do it). Typed as
  // `VisualSeed`, which requires it, so the rows that read it never have to ask.
  const written: VisualSeed = { ...seed, seededAt: new Date().toISOString() };
  writeFileSync(path, `${JSON.stringify(written, null, 2)}\n`);
} catch (error) {
  console.error(`e2e/visual-seed.ts could not write the seed to ${path}: ${String(error)}`);
  process.exit(1);
}
console.error(`e2e/visual-seed.ts wrote the review corpus's ids to ${path}`);
