import { expect, test } from "bun:test";

import type { InboxFilters } from "./grouping";
import { canListThreadRows } from "./write-scope";

const viewer = "alice";

/** One narrowed list, by the address that names the row, and whether it can hold a thread row.
 *  A row that gives no assignee selection is the reader's own list, as an address that names no
 *  assignee is read. */
type Narrowing = readonly [
  address: string,
  holds: boolean,
  filters: InboxFilters,
  selection?: readonly string[],
];

const narrowings: readonly Narrowing[] = [
  ["/", true, {}],
  ["/?type=reply", true, { type: ["reply"] }],
  ["/?type=agent", true, { type: ["agent"] }],
  ["/?type=question", false, { type: ["question"] }],
  // A Reply row can carry any priority, `none` included; an Agent row carries none, which the
  // filter reads as `none`.
  ["/?type=reply&priority=P0", true, { priority: ["P0"], type: ["reply"] }],
  ["/?type=reply&priority=none", true, { priority: ["none"], type: ["reply"] }],
  ["/?type=agent&priority=P0", false, { priority: ["P0"], type: ["agent"] }],
  ["/?type=agent&priority=none", true, { priority: ["none"], type: ["agent"] }],
  ["/?type=agent&priority=P0,none", true, { priority: ["P0", "none"], type: ["agent"] }],
  ["/?priority=P0", true, { priority: ["P0"] }],
  // The same for a project.
  ["/?type=reply&project=CORE", true, { project: ["CORE"], type: ["reply"] }],
  ["/?type=agent&project=CORE", false, { project: ["CORE"], type: ["agent"] }],
  ["/?type=agent&project=none", true, { project: ["none"], type: ["agent"] }],
  ["/?project=CORE", true, { project: ["CORE"] }],
  // No thread row carries an urgency, which the filter reads as `none`.
  ["/?urgency=high", false, { urgency: ["high"] }],
  ["/?urgency=none", true, { urgency: ["none"] }],
  ["/?urgency=high,none", true, { urgency: ["high", "none"] }],
  ["/?type=reply&urgency=high", false, { type: ["reply"], urgency: ["high"] }],
  ["/?type=reply&urgency=none", true, { type: ["reply"], urgency: ["none"] }],
  ["/?type=agent&urgency=none", true, { type: ["agent"], urgency: ["none"] }],
  // One kind of thread row must pass every filter.
  ["/?type=agent,question&priority=P0", false, { priority: ["P0"], type: ["agent", "question"] }],
  ["/?type=agent,reply&priority=P0", true, { priority: ["P0"], type: ["agent", "reply"] }],
  [
    "/?type=agent,reply&priority=P0&urgency=high",
    false,
    { priority: ["P0"], type: ["agent", "reply"], urgency: ["high"] },
  ],
  // A thread row is the reader's own and nobody else's.
  ["/?assignee=bob", false, {}, ["bob"]],
  ["/?assignee=alice", true, {}, ["alice"]],
  ["/?assignee=unassigned", false, {}, ["unassigned"]],
  ["/?assignee=everyone", true, {}, []],
  ["/?assignee=bob&assignee=alice", true, {}, ["bob", "alice"]],
];

test.each(narrowings)(
  "the list at %s can hold a thread row: %p",
  (_address, holds, filters, selection = [viewer]) => {
    expect(canListThreadRows(filters, selection, viewer)).toBe(holds);
  }
);
