import { beforeAll, beforeEach, expect, jest, type Mock, spyOn, test } from "bun:test";
import type { AgentConversationRead } from "@legion/contracts";
import { RECEIPT_TIMEOUT_CAUSE } from "@legion/contracts/dispatch-api-constants";
import { DISPATCH_LIVE_VIEW_MESSAGE_SOURCE } from "@legion/contracts/dispatch-api-limits";
import {
  focusManager,
  onlineManager,
  QueryClient,
  QueryClientProvider,
} from "@tanstack/react-query";
// biome-ignore lint/style/noRestrictedImports: the composer's own form submit, and the presses a held clock delivers inside one `act`
import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import type { UserEvent } from "@testing-library/user-event";
import userEvent from "@testing-library/user-event";
import { MemoryRouter, useLocation } from "react-router-dom";
import { controlBar } from "../../__tests__/chips-line";
import { displayTree } from "../../__tests__/display-trees";
import { jump, realClock, tick } from "../../__tests__/fake-clock";
import { afterFrameAndTasks } from "../../__tests__/frames";
import { pressHeld } from "../../__tests__/held-press";
import { pickIn } from "../../__tests__/issue-picks";
import { listOf, panelOf, pickNamed, rows, textBoxes } from "../../__tests__/list-picks";
import { messageCorrectionFields } from "../../__tests__/message-fixture";
import { ownReplies } from "../../__tests__/own-replies";
import { architectureTree, issueCollaborators } from "../../__tests__/search-fixture";
import { answerAgentMessages, answerAgentStates } from "../../__tests__/send-answers";
import { userOnFakeClock } from "../../__tests__/user";
import { wholeText } from "../../__tests__/whole-text";
import {
  AGENT_LIST_REFILLING,
  ApiError,
  api,
  NetworkError,
  REQUEST_DEADLINE_MS,
  RequestTimeoutError,
} from "../../api/client";
import { userAgentStateQuery } from "../../api/queries";
import { DispatchQueryClient } from "../../api/query-client";
import type {
  Agent,
  BroadcastCreated,
  CreateBroadcastInput,
  InboxRow,
  IssueSummary,
  Message,
  MessageDelivery,
  MessageDeliveryMode,
  UserAgentState,
  UserAgentStates,
} from "../../api/types";
import { AuthGate } from "../../app";
import type { BroadcastRequest } from "./broadcast-plan";
import { messageDeliveryFields } from "./delivery-fixture";
// The live view and the broadcast page are lazy routes of the app, and the margin a lazy part of
// its shell (`MarginColumn.tsx`). No row here reads the margin or a broadcast page, and a load
// that a row starts and ends before lands in a later row, where React's report of it is outside
// `act`. So each module is loaded here, with the test file, and no row starts or waits for it.
import "../agent-view/AgentConversationPage";
import "../margin/Margin";
import "./BroadcastPage";
import { emulateChromiumFocusFixup } from "../issue-page/chromium-focus-fixup";
import type { AgentPart } from "../refs/AgentName";
import { warmMarkdownRenderer } from "../refs/markdown-engine";
import { appKeymap } from "../shell/keymap";
import { KEYED_SEND_ATTEMPT_MS, SendStoppedError } from "../writes/keyed-write";
import { resetWriteStorage } from "../writes/write-storage";
import { KEYED_SEND_LATE_TEXT } from "../writes/write-words";
// The page itself is a lazy route of the app too, loaded here for the same reason.
import "./AgentsPage";
import type { AgentGroup } from "./agent-groups";
import { type AgentFilters, filterOptions, matchesFilters, searchWords } from "./agent-search";
import {
  type BroadcastRoster,
  broadcastPlan,
  broadcastSendState,
  composedBroadcast,
} from "./broadcast-plan";

// A message, a reply and a held send's words are Markdown (`MarkdownBody`), drawn by the lazy
// Markdown engine, and several rows read them as soon as their row shows. So the file loads the
// engine before its first row, in whatever order the rows run and in the cold lane, which holds
// the engine's load back.
beforeAll(async () => {
  await warmMarkdownRenderer();
});

/** What each attempt of a message to one agent, or of a broadcast, is held to, beside what it
 *  carries: its deadline and the key that names the press (`Idempotency-Key`). */
const keyedAttempt = expect.objectContaining({
  deadlineMs: KEYED_SEND_ATTEMPT_MS,
  key: expect.any(String),
});

/** The bounds a read mark's write carries: the one write path's key and deadline. */
const markAttempt = keyedAttempt;

/** The key each message to one agent went under, in order. */
function messageKeys(createAgentMessage: Mock<typeof api.createAgentMessage>): string[] {
  return createAgentMessage.mock.calls.map(([, , bounds]) => bounds.key);
}

/** Dispatch's refusal of a broadcast. A 4xx is the one failure a broadcast is not tried again
 *  after under its key: a failed fetch, a 5xx or a 429 is. */
const BROADCAST_REFUSED = "no selected session takes this broadcast";

async function refuseBroadcast(): Promise<never> {
  throw new ApiError(400, { code: "BROADCAST_EMPTY", error: BROADCAST_REFUSED });
}

// Delivery attempts are dated relative to the run: the dashboard only offers a
// same-mode Retry while an attempt is inside the stream's duplicate window, so a
// fixture frozen at an absolute date would age out of every retry assertion.
const recentAttemptAt = new Date(Date.now() - 60_000).toISOString();

/**
 * When the row running now began, which the sessions and asks below count back from. The page
 * groups a session by its own clock as it draws (`agentGroup`: Active is Dispatch activity inside
 * two minutes), so a fixture dated once, as this file loads, ages while the file runs: a loaded
 * run reaches some rows more than a minute in, where the Planner's activity "a minute ago" is
 * past two minutes and the Planner reads as Idle. So each row dates them again: `agents` here,
 * and `inbox` in a hook of its own beside it, which runs after this one. A time whose reading a
 * row asserts to the minute - a `seen` label, or the two minutes that keep a session Active - is
 * dated with `ago` as the row builds it instead, as `staleAgent` and `deployerAgent` are.
 */
let now: number;
let agents: ReturnType<typeof datedAgents>;
beforeEach(() => {
  now = Date.now();
  agents = datedAgents();
});

/** `ms` before this moment. */
function ago(ms: number): number {
  return Date.now() - ms;
}

function datedAgents() {
  return [
    {
      capabilities: ["aside", "btw"],
      dir: "/workspaces/planner",
      host: "build-host",
      last_activity: new Date(now - 60_000).toISOString(),
      last_seen: now - 30_000,
      machine_id: "build-host",
      open_asks: 2,
      roles: ["planner"],
      session_id: "planner-session",
      state: "running",
      title: "Planner",
    },
    {
      capabilities: ["aside"],
      dir: "/workspaces/reviewer",
      host: "review-host",
      last_activity: new Date(now - 10 * 60_000).toISOString(),
      last_seen: now - 5 * 60_000,
      machine_id: "review-host",
      open_asks: 0,
      roles: [],
      session_id: "reviewer-session",
      state: "running",
      title: "Reviewer",
    },
  ] satisfies Agent[];
}

/** The agent list as a plan reads it after a read that succeeded: it says who is absent. */
function currentList(listed: readonly Agent[]): BroadcastRoster {
  return { agents: listed, current: true, refilling: false };
}

// The signed-in reader is `alice`, and a card's first number is their own work: these rows wait
// on them, which is what the server answers in `waiting_on_person` for an ask nobody has handed
// on whose issue is theirs.
let inbox: InboxRow[];
beforeEach(() => {
  inbox = [1, 2].map((number) => ({
    anchor: null,
    answer: null,
    artifact_id: null,
    asked_of: null,
    asked_of_at: null,
    asked_of_by: null,
    author: { id: "planner-session", kind: "session" },
    block_id: null,
    created_at: new Date(now - 60_000).toISOString(),
    edited_at: null,
    id: `ask-${number}`,
    issue: { assignee: "alice", key: "CORE-1", title: "Core work" },
    issue_key: "CORE-1",
    waiting_on_person: "alice",
    kind: "question",
    last_reply: null,
    multiple: false,
    opened_event_id: number,
    options: [],
    thread: {
      answers: [],
      claimant: null,
      edits: [],
      followers: [],
      replies: [],
      route: null,
      route_status: null,
      route_holder: null,
      route_status_reason: null,
    },
    priority: null,
    priority_from: null,
    resolved_priority: null,
    snoozed_until: null,
    question: "What should happen next?",
    state: "open",
    waiting_on: "human",
    urgency: "med",
  }));
});

function message(body: string, overrides: Partial<Message> = {}): Message {
  return {
    author: { id: "alice", kind: "user" },
    body,
    broadcast_id: null,
    created_at: "2026-09-14T00:00:00Z",
    deliveries: [],
    ...messageCorrectionFields(),
    id: "message-1",
    in_reply_to: null,
    issue_key: null,
    reply_block: null,
    target: "session:planner-session",
    ...overrides,
  };
}

/** When Dispatch says it took a pin, in the answer the fake route gives. */
const ANSWERED_PIN_AT = "2026-09-14T12:00:00Z";

/** Exposes the router's current query string, for the one test that needs to see a typed search
 *  land on the page's own address rather than only in its rendered rows. */
function LocationProbe() {
  const location = useLocation();
  return <div data-testid="location-search">{location.search}</div>;
}

/** The viewer's agent state of `session` as the page holds it. */
function storedState(queryClient: QueryClient, session: string): UserAgentState | undefined {
  return queryClient.getQueryData<UserAgentStates>(userAgentStateQuery().queryKey)?.[session];
}

function renderAgents({
  agentState = {},
  inboxRows = inbox,
  initialEntry = "/agents",
  listedAgents = agents,
  issues = [],
  messages = [],
  queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } }),
}: {
  agentState?: UserAgentStates;
  /** The inbox read's answer, or a promise a test resolves itself to hold that read out. */
  inboxRows?: InboxRow[] | Promise<InboxRow[]>;
  initialEntry?: string;
  listedAgents?: Agent[];
  issues?: IssueSummary[];
  messages?: AgentConversationRead[];
  /** The query client the page reads through, a plain one unless the case needs the app's own. */
  queryClient?: QueryClient;
} = {}) {
  const whoAmI = spyOn(api, "whoAmI").mockResolvedValue({
    event_head: "0",
    kind: "user",
    login: "alice",
  });
  const getInbox = spyOn(api, "getInbox").mockReturnValue(Promise.resolve(inboxRows));
  const listAgents = spyOn(api, "listAgents").mockResolvedValue(listedAgents);
  const listAgentMessages = spyOn(api, "listAgentMessages").mockResolvedValue(messages);
  const listIssues = spyOn(api, "listIssues").mockResolvedValue(issues);
  const listProjects = spyOn(api, "listProjects").mockResolvedValue([]);
  // A box with no issue offers everyone who has signed in instead of an issue's people.
  const listUsers = spyOn(api, "listUsers").mockResolvedValue([{ login: "alice" }]);
  // The reference picker in each box reads the issue's collaborators and the project's
  // components when a door opens, and a read no handler answers fails its test.
  const getIssueCollaborators = spyOn(api, "getIssueCollaborators").mockResolvedValue(
    issueCollaborators()
  );
  const getArchitecture = spyOn(api, "getArchitecture").mockResolvedValue(architectureTree());
  const createAgentMessage = spyOn(api, "createAgentMessage").mockImplementation(
    async (_session, input) => message(input.body)
  );
  const createMessage = spyOn(api, "createMessage").mockImplementation(async (issue, input) =>
    message(input.body, { issue_key: issue, target: input.target ?? null })
  );
  const createComment = spyOn(api, "createComment").mockResolvedValue(undefined as never);
  /** Every broadcast made through this page, by the id its send answered with. */
  const broadcasts = new Map<string, BroadcastCreated>();
  const createBroadcast = spyOn(api, "createBroadcast").mockImplementation(async (input) => {
    const created: BroadcastCreated = {
      author: { id: "alice", kind: "user" },
      body: input.body,
      created_at: "2026-09-14T00:00:00Z",
      delivery: input.delivery,
      excluded: [],
      id: "broadcast-1",
      recipients: (input.session_ids ?? []).map((sessionID) => ({
        message: message(input.body, { target: `session:${sessionID}` }),
        replies: [],
        session_id: sessionID,
      })),
    };
    broadcasts.set(created.id, created);
    return created;
  });
  // A made broadcast's row reads it again as its deliveries land (`SentBroadcast`): the read
  // answers with what the send returned, and - for a send a test answered itself - with a
  // broadcast whose recipients have reported no attempt, as every one made here has.
  const getBroadcast = spyOn(api, "getBroadcast").mockImplementation(
    async (id) =>
      broadcasts.get(id) ?? {
        author: { id: "alice", kind: "user" },
        body: "",
        created_at: "2026-09-14T00:00:00Z",
        delivery: "aside",
        id,
        recipients: [],
      }
  );
  const createMessageDelivery = spyOn(api, "createMessageDelivery").mockResolvedValue({
    ...messageDeliveryFields(),
    attempt: 2,
    created_at: recentAttemptAt,
    delivery: "steer",
    envelope_id: "envelope-2",
    error: null,
    message_id: "message-1",
    reply_id: null,
    session_id: "planner-session",
    state: "sent",
  });
  // Dispatch's store of the viewer's agent state: a read answers it as it stands, and a write
  // changes it, so a read asked after a write - the one a write's answer asks again for a read it
  // cancelled (`replaceQueryData`) - answers the write. While a row holds the reads
  // (`holdAgentStateReads`), each waits, so what the page shows of a write is what it stored of
  // the write's own answer.
  const served: UserAgentStates = { ...agentState };
  let heldReads: (() => void)[] | undefined;
  const getMyAgentState = spyOn(api, "getMyAgentState").mockImplementation(() => {
    if (heldReads === undefined) return Promise.resolve({ ...served });
    const { promise, resolve } = Promise.withResolvers<UserAgentStates>();
    heldReads.push(() => resolve({ ...served }));
    return promise;
  });
  // Dispatch answers a state write with the session's whole state: the marks the write set over
  // the state it held, with `pinned_at` added by a pin and dropped by an unpin, and nothing left
  // unread. A mark the body leaves out rides as a null the write does not read.
  const putAgentState = answerAgentStates().mockImplementation(async (session, input) => {
    const { cleared_before: cleared, pinned, read_through: read } = input;
    const { pinned_at: held, ...rest } = served[session] ?? {};
    const pinnedAt = pinned == null ? held : pinned ? ANSWERED_PIN_AT : undefined;
    const state = {
      ...rest,
      ...(cleared == null ? {} : { cleared_before: cleared }),
      ...(read == null ? {} : { read_through: read }),
      ...(pinnedAt === undefined ? {} : { pinned_at: pinnedAt }),
      unread_replies: 0,
    };
    served[session] = state;
    return state;
  });
  const view = render(
    <MemoryRouter initialEntries={[initialEntry]}>
      <QueryClientProvider client={queryClient}>
        <AuthGate />
        <LocationProbe />
      </QueryClientProvider>
    </MemoryRouter>
  );
  return {
    createAgentMessage,
    createComment,
    createBroadcast,
    createMessageDelivery,
    createMessage,
    getBroadcast,
    getInbox,
    getMyAgentState,
    /** Holds every agent-state read from here on, and answers the function that lets them go:
     *  it answers each with the state as it stands then, inside an awaited `act`, since each
     *  answer redraws the page. */
    holdAgentStateReads: (): (() => Promise<void>) => {
      heldReads ??= [];
      return () =>
        act(async () => {
          const answers = heldReads ?? [];
          heldReads = undefined;
          for (const answer of answers) answer();
        });
    },
    listAgentMessages,
    listAgents,
    listIssues,
    listProjects,
    putAgentState,
    queryClient,
    /** Changes what Dispatch holds of `session`, as another of the person's devices would. */
    serveAgentState: (session: string, state: UserAgentState) => {
      served[session] = state;
    },
    restore: () => {
      getBroadcast.mockRestore();
      getMyAgentState.mockRestore();
      createComment.mockRestore();
      createMessage.mockRestore();
      createAgentMessage.mockRestore();
      createBroadcast.mockRestore();
      createMessageDelivery.mockRestore();
      listProjects.mockRestore();
      getIssueCollaborators.mockRestore();
      getArchitecture.mockRestore();
      listUsers.mockRestore();
      listIssues.mockRestore();
      listAgentMessages.mockRestore();
      listAgents.mockRestore();
      getInbox.mockRestore();
      whoAmI.mockRestore();
    },
    view,
    whoAmI,
  };
}

/** Reads the agent list again, as the poller's next tick would, inside `act`: the read's answer
 *  re-renders the page, and the update lands where the test can see it. */
async function refetchAgents(queryClient: QueryClient): Promise<void> {
  await act(async () => {
    await queryClient.refetchQueries({ queryKey: ["agents"] });
  });
}

function card(region: HTMLElement, name: string): HTMLElement {
  const result = within(region).getByRole("heading", { name }).closest("article");
  if (result === null) throw new Error(`${name} card missing`);
  return result;
}

/** A row a closed fold or the filters hide is off the page: the list is windowed, so a row it
 *  does not draw is not mounted at all, hidden or otherwise. The one exception is a row the
 *  reader has opened (`expectKeptHidden`). */
function expectFolded(region: HTMLElement, name: string): void {
  expect(within(region).queryByRole("heading", { hidden: true, name })).not.toBeInTheDocument();
}

/** A row the reader has opened that a closed fold or the filters hide: mounted and hidden
 *  wherever the window has it, so the draft, the upload and the unread set it holds survive. */
function expectKeptHidden(region: HTMLElement, name: string): void {
  expect(within(region).queryByRole("heading", { name })).not.toBeInTheDocument();
  const heading = within(region).getByRole("heading", { hidden: true, name });
  expect(heading.closest("article")?.hidden).toBe(true);
}

/** Cards collapse by default; the title button toggles the conversation and composer. */
async function expand(user: UserEvent, agentCard: HTMLElement, name: string): Promise<void> {
  await user.click(within(agentCard).getByRole("button", { name }));
}

/**
 * Writes `value` into a field, as one edit: a card's composer is a `MentionComposer`, which
 * follows each edit, so clearing before the paste would be a delete it follows.
 */
async function type(user: UserEvent, field: HTMLElement, value: string): Promise<void> {
  await user.click(field);
  await user.keyboard("{Control>}a{/Control}");
  await user.paste(value);
}

/** The four group headings the page draws, in the order it draws them. */
function groupNames(region: HTMLElement): string[] {
  return [...region.querySelectorAll<HTMLElement>('[data-testid^="agents-group-name-"]')].map(
    (name) => name.textContent ?? ""
  );
}

/** A group's collapse control, which is also its heading. */
function groupToggle(region: HTMLElement, group: AgentGroup): HTMLElement {
  const toggle = region.querySelector<HTMLElement>(`[data-testid="agents-group-toggle-${group}"]`);
  if (toggle === null) throw new Error(`no ${group} group on the page`);
  return toggle;
}

/** What a group's heading says it holds: `(2)`, or `(2, 1 selected)`. */
function groupCount(region: HTMLElement, group: AgentGroup): string {
  const count = region.querySelector<HTMLElement>(`[data-testid="agents-group-count-${group}"]`);
  if (count === null) throw new Error(`no ${group} group on the page`);
  return count.textContent ?? "";
}

test("Agents lists live session activity and capability-aware actions", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    listedAgents: [{ ...agents[0], last_seen: ago(30_000) }, agents[1]],
  });

  try {
    await screen.findByRole("heading", { name: "Agents" });
    const pageRegion = screen.getByRole("region", { name: "Agents" });
    expect(within(pageRegion).getByText("Planner", { exact: true })).toBeTruthy();
    // The pill counts the inbox, which is a read of its own: the heading is on the page as soon
    // as the session list lands, a render or more before the questions the pill counts.
    expect(await within(pageRegion).findByText("Needs you 2", { exact: true })).toBeTruthy();
    expect(within(pageRegion).queryByText(/^Open asks/)).not.toBeInTheDocument();
    // The row's state is `AgentName`'s: a listed session is running, and its mark's `title` says
    // when the listener last heard it.
    const plannerState = within(card(pageRegion, "Planner")).getByRole("img", { name: "Running" });
    expect(plannerState).toHaveAttribute("title", "Running · seen just now");
    expect(
      within(card(pageRegion, "Planner")).getByRole("link", {
        name: "Open live conversation with Planner",
      })
    ).toHaveAttribute("href", "/agents/planner-session/live");
    const reviewer = card(pageRegion, "Reviewer");
    await expand(user, reviewer, "Reviewer");
    expect(
      within(reviewer).queryByRole("button", { name: /^BTW$|^Aside$|^Steer$/ })
    ).not.toBeInTheDocument();
    expect(within(reviewer).getByRole("textbox", { name: "Comment" })).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A session that has missed its heartbeats is still listed, still holds its roles and claims,
// and is still worth messaging. A page that dropped it, or drew it like any other row, sent a
// person looking for a replacement for a session that was working (dispatch://INFRA-392).
test("Agents lists an unresponsive session with its state, neither dropped nor drawn as running", async () => {
  const stalled = {
    ...agents[0],
    last_seen: ago(6 * 60_000),
    session_id: "stalled-session",
    state: "unresponsive",
    title: "Stalled",
  } satisfies Agent;
  const page = renderAgents({ listedAgents: [...agents, stalled] });

  try {
    await screen.findByRole("heading", { name: "Agents" });
    const row = card(screen.getByRole("region", { name: "Agents" }), "Stalled");
    const note = within(row).getByTestId("agent-unresponsive");
    expect(note).toHaveTextContent("Unresponsive");
    expect(note.getAttribute("title")).toContain("It has not ended");
    // The name's own mark reads the row's state, never the list's membership.
    const mark = within(row).getByRole("img", { name: "Unresponsive" });
    expect(mark.getAttribute("title")).toContain("seen 6 minutes ago");
    expect(within(row).queryByRole("img", { name: "Not running" })).not.toBeInTheDocument();
    expect(within(row).queryByRole("img", { name: "Running" })).not.toBeInTheDocument();
    // A live row beside it says nothing of the kind.
    expect(
      within(card(screen.getByRole("region", { name: "Agents" }), "Planner")).queryByTestId(
        "agent-unresponsive"
      )
    ).not.toBeInTheDocument();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A session that takes Aside but not Send: the card's plain message goes as an Aside and
// says so, rather than warning that the Send it would have been records a failed attempt. A
// session that advertises no mode at all says on its card that it takes no messages.
test("an agent card sends a plain message in the mode the session takes", async () => {
  const user = userEvent.setup();
  const deaf = { ...agents[1], capabilities: [], session_id: "deaf-session", title: "Deaf" };
  const page = renderAgents({ listedAgents: [...agents, deaf] });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const reviewer = card(region, "Reviewer");
    await expand(user, reviewer, "Reviewer");
    const review = within(reviewer).getByRole("textbox", { name: "Comment" });
    await type(user, review, "Is the review done?");
    expect(
      within(reviewer).getByText("Sending as Aside: Reviewer does not advertise Send.")
    ).toBeTruthy();
    // The composer's own form submit, which user-event has no form for.
    fireEvent.submit(within(reviewer).getByRole("form", { name: "Comment composer" }));
    await waitFor(() =>
      expect(page.createAgentMessage).toHaveBeenCalledWith(
        "reviewer-session",
        { body: "Is the review done?", delivery: "aside" },
        keyedAttempt,
        undefined
      )
    );

    const silent = card(region, "Deaf");
    await expand(user, silent, "Deaf");
    expect(within(silent).getByText("Takes no messages")).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A capability that is no delivery mode carries no message, so the card draws none as one: a
// session listing only such capabilities takes no messages, as one listing none does.
test("an agent card lists only the delivery modes the session takes", async () => {
  const user = userEvent.setup();
  const unknown = {
    ...agents[1],
    capabilities: ["future-capability"],
    session_id: "unknown-session",
    title: "Unknown",
  };
  const mixed = {
    ...agents[1],
    capabilities: ["future-capability", "aside"],
    session_id: "mixed-session",
    title: "Mixed",
  };
  const page = renderAgents({ listedAgents: [...agents, unknown, mixed] });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const silent = card(region, "Unknown");
    await expand(user, silent, "Unknown");
    expect(within(silent).getByText("Takes no messages")).toBeTruthy();
    expect(within(silent).queryByText("future-capability")).not.toBeInTheDocument();

    const listening = card(region, "Mixed");
    await expand(user, listening, "Mixed");
    expect(within(listening).getByText("Aside")).toBeTruthy();
    expect(within(listening).queryByText("Takes no messages")).not.toBeInTheDocument();
    expect(within(listening).queryByText("future-capability")).not.toBeInTheDocument();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("Agents collapses every card by default and expands each one independently", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    // Nothing is mounted before a card's first open, hidden or not.
    expect(
      within(region).queryByRole("textbox", { hidden: true, name: "Comment" })
    ).not.toBeInTheDocument();
    expect(page.listAgentMessages).not.toHaveBeenCalled();
    const planner = card(region, "Planner");
    const toggle = within(planner).getByRole("button", { name: "Planner" });
    expect(toggle).toHaveAttribute("aria-expanded", "false");

    await expand(user, planner, "Planner");
    expect(toggle).toHaveAttribute("aria-expanded", "true");
    expect(within(planner).getByRole("textbox", { name: "Comment" })).toBeTruthy();
    await waitFor(() => expect(page.listAgentMessages).toHaveBeenCalledWith("planner-session"));
    const reviewer = card(region, "Reviewer");
    expect(
      within(reviewer).queryByRole("textbox", { hidden: true, name: "Comment" })
    ).not.toBeInTheDocument();

    await expand(user, reviewer, "Reviewer");
    expect(within(region).getAllByRole("textbox", { name: "Comment" })).toHaveLength(2);
    expect(toggle).toHaveAttribute("aria-expanded", "true");

    await expand(user, planner, "Planner");
    // A card opened once keeps its composer - and its draft - when it collapses, hidden.
    expect(within(planner).queryByRole("textbox", { name: "Comment" })).not.toBeInTheDocument();
    const kept = within(planner).getByRole("textbox", { hidden: true, name: "Comment" });
    expect(kept.closest("[hidden]")).not.toBeNull();
    expect(within(reviewer).getByRole("textbox", { name: "Comment" })).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("Agents counts a card's two numbers in their own right: the reader's own, and the session's", async () => {
  // Planner: both of its open asks wait on the reader, on their own issue. Builder: six open
  // asks - two the reader's, one on Bob's issue, one of the reader's they snoozed, and two whose
  // next move is Builder's, one of them snoozed too. Reviewer: nothing open.
  const builder: Agent = {
    ...agents[0],
    open_asks: 6,
    session_id: "builder-session",
    title: "Builder",
  };
  const builderAsk = (overrides: Partial<InboxRow>): InboxRow => ({
    ...inbox[0],
    author: { id: "builder-session", kind: "session" },
    ...overrides,
  });
  const page = renderAgents({
    inboxRows: [
      ...inbox,
      builderAsk({ id: "builder-mine-1" }),
      builderAsk({ id: "builder-mine-2" }),
      builderAsk({
        id: "builder-bobs",
        issue: { assignee: "bob", key: "CORE-2", title: "Bob's work" },
        issue_key: "CORE-2",
        waiting_on_person: "bob",
      }),
      builderAsk({
        id: "builder-snoozed",
        snoozed_until: new Date(now + 3 * 60 * 60 * 1000).toISOString(),
      }),
      builderAsk({ id: "builder-agents", waiting_on: "agent" }),
      builderAsk({
        id: "builder-agents-snoozed",
        snoozed_until: new Date(now + 3 * 60 * 60 * 1000).toISOString(),
        waiting_on: "agent",
      }),
    ],
    listedAgents: [...agents, builder],
  });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    const needsYou = await within(planner).findByRole("link", { name: "Needs you 2" });
    // The count is for the reader's turn, but the link must let the Inbox show both turns.
    expect(needsYou).toHaveAttribute("href", "/?agent=planner-session");
    expect(within(planner).queryByText(/^Waiting on agent/)).not.toBeInTheDocument();
    expect(within(planner).queryByText(/^Open asks/)).not.toBeInTheDocument();

    // Bob's question is in neither number, and neither is the reader's own that they snoozed -
    // which is what subtracting from `open_asks` used to charge to the agent. A snooze is the
    // reader deferring a question, not a change of whose move it is, so the snoozed agent-turn
    // question IS this session's second number, reached by opening `Later` in the list it links.
    const builderCard = card(region, "Builder");
    expect(await within(builderCard).findByRole("link", { name: "Needs you 2" })).toHaveAttribute(
      "href",
      "/?agent=builder-session"
    );
    const waiting = within(builderCard).getByRole("link", { name: "Waiting on agent 2" });
    // The filter cleared, so the list it opens holds the question it counted whoever holds it.
    expect(waiting).toHaveAttribute("href", "/?agent=builder-session&assignee=everyone");
    expect(waiting.getAttribute("title")).toContain("Builder");

    const reviewer = card(region, "Reviewer");
    // Every card carries the Open action; what this card must not carry is a whose-turn pill.
    expect(
      within(reviewer).queryByRole("link", { name: /Needs you|Waiting on agent/ })
    ).not.toBeInTheDocument();
    expect(
      within(reviewer).queryByText(/^(Needs you|Waiting on agent|Open asks)/)
    ).not.toBeInTheDocument();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("Agents cards copy the session ID and title", async () => {
  const user = userEvent.setup();
  const originalClipboard = navigator.clipboard;
  const writeText = spyOn({ writeText: async () => undefined }, "writeText");
  Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText } });
  const page = renderAgents();

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await user.click(
      within(planner).getByRole("button", { name: "Copy session ID planner-session" })
    );
    await waitFor(() => expect(writeText).toHaveBeenCalledWith("planner-session"));
    expect(await within(planner).findByText("Copied", { exact: true })).toBeTruthy();
    await user.click(within(planner).getByRole("button", { name: "Copy session title Planner" }));
    await waitFor(() => expect(writeText).toHaveBeenCalledWith("Planner"));
  } finally {
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: originalClipboard });
    page.view.unmount();
    page.restore();
  }
});

test("Agents shows the shared empty state when Envoy has no live sessions", async () => {
  const page = renderAgents({ listedAgents: [] });

  try {
    const emptyState = await screen.findByRole("region", { name: "Agents empty state" });
    expect(within(emptyState).getByText("No agents are connected.")).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The Agents page draws no ask, so of the selection bar's keys it registers Quote reply alone:
// Define there would be a row of `?` that never applies.
test("Agents registers the selection bar's Quote reply and no Define", async () => {
  const page = renderAgents();
  try {
    await waitFor(() =>
      expect(
        appKeymap.describe().filter((key) => key.scope === "agents" && key.keys.includes("q"))
      ).not.toHaveLength(0)
    );
    expect(
      appKeymap.describe().filter((key) => key.scope === "agents" && key.keys.includes("d"))
    ).toEqual([]);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("Agents labels an untitled session the way every other surface does", async () => {
  const untitled: Agent = { ...agents[1], session_id: "0123456789abcdef", title: "" };
  const page = renderAgents({ listedAgents: [untitled] });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    expect(within(region).getByRole("heading", { name: "session:01234567…" })).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

/** A live session with no Dispatch signal unless the overrides give it one. */
function session(overrides: Partial<Agent> & Pick<Agent, "session_id">): Agent {
  return {
    ...agents[1],
    last_activity: null,
    open_asks: 0,
    title: overrides.session_id,
    ...overrides,
  };
}

const minutesAgo = (minutes: number) => new Date(ago(minutes * 60_000)).toISOString();

// The four groups are `agent-groups.ts`'s own rule, with its own tests; what the page does with
// them - the headings, the counts, the collapse and who lands where - is tested below.

test("matchesFilters keeps a session whose title, directory, machine, session id or issue key together hold every searched word, in any case", () => {
  const alpha = session({
    dir: "/workspaces/alpha",
    host: "alpha-host",
    session_id: "alpha-session",
    title: "Scrum planning",
  });
  const beta = session({
    dir: "/workspaces/beta",
    host: "beta-host",
    session_id: "beta-session",
    title: "Beta",
  });
  const matches = (agent: Agent, search: string, issueKeys: readonly string[] = []) =>
    matchesFilters(
      agent,
      "active",
      { groups: [], machines: [], roles: [] },
      searchWords(search),
      issueKeys
    );

  // One word, found in the title alone.
  expect(matches(alpha, "scrum")).toBe(true);
  expect(matches(beta, "scrum")).toBe(false);

  // Two words found in two different fields of the one session - its directory and an issue key
  // one of its asks names - still match: "wherever they appear" is not "in the same field".
  expect(matches(alpha, "alpha core-9", ["CORE-9"])).toBe(true);
  expect(matches(beta, "alpha core-9", ["CORE-9"])).toBe(false);

  // Case-insensitive, by host; a word absent from every field excludes the session even
  // when the others match.
  expect(matches(alpha, "ALPHA-HOST")).toBe(true);
  expect(matches(alpha, "alpha gamma")).toBe(false);

  // The session id itself is searchable too.
  expect(matches(alpha, "alpha-session")).toBe(true);
  expect(matches(beta, "alpha-session")).toBe(false);
});

test("matchesFilters keeps a session any picked group, machine or role holds, free text besides", () => {
  const planner = session({
    host: "build-host",
    roles: ["planner", "reviewer"],
    session_id: "planner-session",
    title: "Planner",
  });
  const narrow = (
    filters: Partial<Pick<AgentFilters, "groups" | "machines" | "roles">>,
    group: AgentGroup = "active",
    search = ""
  ) =>
    matchesFilters(
      planner,
      group,
      { groups: [], machines: [], roles: [], ...filters },
      searchWords(search),
      []
    );

  // An empty list is no filter at all; a list keeps a session any one of its values holds.
  expect(narrow({})).toBe(true);
  expect(narrow({ machines: ["build-host"] }, "active", "planner")).toBe(true);
  expect(narrow({ machines: ["other-host"] })).toBe(false);
  expect(narrow({ machines: ["other-host", "build-host"] })).toBe(true);
  // A role list matches a session holding any of them, not all of them.
  expect(narrow({ roles: ["planner"] })).toBe(true);
  expect(narrow({ roles: ["tester"] })).toBe(false);
  expect(narrow({ roles: ["tester", "reviewer"] })).toBe(true);
  // The group is the row's own state, which the page works out before it asks.
  expect(narrow({ groups: ["active"] }, "active")).toBe(true);
  expect(narrow({ groups: ["active"] }, "quiet")).toBe(false);
  expect(narrow({ groups: ["needs-you", "quiet"] }, "quiet")).toBe(true);
  // Every field holds at once: the machine matches and the free text does not.
  expect(narrow({ machines: ["build-host"] }, "active", "reviewer-host")).toBe(false);
});

test("filterOptions offers what the live sessions occupy, and what the filters name besides", () => {
  const live = [
    session({ host: "build-host", roles: ["planner"], session_id: "one", title: "One" }),
    session({ host: "archive-host", roles: [], session_id: "two", title: "Two" }),
  ];

  expect(filterOptions(live, [], [])).toEqual({
    machines: ["archive-host", "build-host"],
    roles: ["planner"],
  });

  // A `?machine=` naming a host no live session reports - an old link, or a machine whose
  // sessions have ended - is an option of its own, in machine order with the rest, so the
  // control shows the filter that is hiding every row and its row can be unticked.
  expect(filterOptions(live, ["ended-host"], []).machines).toEqual([
    "archive-host",
    "build-host",
    "ended-host",
  ]);
  // A machine the live sessions do report is offered once, not twice.
  expect(filterOptions(live, ["build-host"], []).machines).toEqual(["archive-host", "build-host"]);
  // A `?role=` whose holder has stopped is an option of its own by the same rule, and a role a
  // live session carries is still offered once.
  expect(filterOptions(live, [], ["merger"]).roles).toEqual(["merger", "planner"]);
  expect(filterOptions(live, [], ["planner"]).roles).toEqual(["planner"]);
});

test("Agents lists each session in its group, orders the rows inside one, and keeps a re-poll stable", async () => {
  const user = userEvent.setup();
  const olderActivityButNewerHeartbeat: Agent = {
    ...agents[1],
    last_activity: minutesAgo(5),
    last_seen: ago(1_000),
    session_id: "z-session",
    title: "Zulu",
  };
  const newerActivityButOlderHeartbeat: Agent = {
    ...agents[1],
    last_activity: minutesAgo(1),
    last_seen: ago(9 * 60_000),
    session_id: "a-session",
    title: "Alpha",
  };
  const noActivity: Agent = {
    ...agents[1],
    last_activity: null,
    last_seen: Date.now(),
    session_id: "none-session",
    title: "None",
  };
  const needsYouButOldest: Agent = { ...agents[0], last_activity: minutesAgo(45) };
  const page = renderAgents({
    listedAgents: [
      olderActivityButNewerHeartbeat,
      noActivity,
      newerActivityButOlderHeartbeat,
      needsYouButOldest,
    ],
  });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const titles = () =>
      within(region)
        .getAllByRole("heading", { hidden: false, level: 2 })
        .map((heading) => heading.textContent);
    await within(region).findByText("Needs you 2", { exact: true });
    // Planner has an ask waiting on the reader, so it heads the page whatever its age; Alpha
    // spoke a minute ago; Zulu's activity is five minutes old and None's is nothing at all, so
    // both are Idle, newest activity first.
    expect(titles()).toEqual(["Planner", "Alpha", "Zulu", "None"]);
    expect(groupNames(region)).toEqual(["Needs you", "Active", "Idle", "Quiet"]);
    expect(groupCount(region, "needs-you")).toBe("(1)");
    expect(groupCount(region, "active")).toBe("(1)");
    expect(groupCount(region, "idle")).toBe("(2)");
    expect(groupCount(region, "quiet")).toBe("(0)");
    await refetchAgents(page.queryClient);
    expect(titles()).toEqual(["Planner", "Alpha", "Zulu", "None"]);

    // Collapsing a group hides its rows and no others, and opening it puts them back.
    const idle = groupToggle(region, "idle");
    expect(idle).toHaveAttribute("aria-expanded", "true");
    await user.click(idle);
    expect(idle).toHaveAttribute("aria-expanded", "false");
    expectFolded(region, "None");
    expectFolded(region, "Zulu");
    expect(titles()).toEqual(["Planner", "Alpha"]);

    await user.click(idle);
    expect(idle).toHaveAttribute("aria-expanded", "true");
    const noneCard = card(region, "None");
    expect(within(noneCard).getByText("No Dispatch activity", { exact: true })).toBeTruthy();
    expect(titles()).toEqual(["Planner", "Alpha", "Zulu", "None"]);
    // A row a group gave back is the row it was: its composer is still there to open.
    await expand(user, noneCard, "None");
    expect(within(noneCard).getByRole("textbox", { name: "Comment" })).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// R7: the page draws its four groups whether or not each holds a session, so a reader can see
// at a glance that nothing waits on them and the count beside each heading always means
// something.
test("Agents draws four counted groups, the empty ones among them", async () => {
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    expect(groupNames(region)).toEqual(["Needs you", "Active", "Idle", "Quiet"]);
    // The Planner's two asks wait on the reader; the Reviewer was heard from five minutes ago
    // with its last Dispatch activity ten minutes old.
    expect(groupCount(region, "needs-you")).toBe("(1)");
    expect(groupCount(region, "active")).toBe("(0)");
    expect(groupCount(region, "idle")).toBe("(1)");
    expect(groupCount(region, "quiet")).toBe("(0)");
    for (const group of ["needs-you", "active", "idle", "quiet"] as const) {
      expect(groupToggle(region, group)).toHaveAttribute("aria-expanded", "true");
    }
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The Layout rule (`web/src/AGENTS.md`), point 3: a group whose length comes from data shows ten
// entries, then one "+N" that shows the rest in place, and folds them back. A session's roles and
// the composer's recipients are two such groups; each keeps every entry one press away.
test("an Agents row shows ten roles and a +N for the rest, and the composer ten recipients", async () => {
  const user = userEvent.setup();
  const roles = Array.from({ length: 14 }, (_, index) => `role-${index + 1}`);
  const crowd: Agent[] = Array.from({ length: 12 }, (_, index) => ({
    ...agents[1],
    roles: index === 0 ? roles : [],
    session_id: `crowd-${index + 1}-session`,
    title: `Crowd ${index + 1}`,
  }));
  const page = renderAgents({ listedAgents: crowd });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const row = card(region, "Crowd 1");
    const group = row.querySelector<HTMLElement>('[data-layout-group="roles"]');
    if (group === null) throw new Error("the roles group is missing");
    const shown = () =>
      [...group.children].filter((child) => !child.hasAttribute("data-layout-more"));
    expect(shown().map((entry) => entry.textContent)).toEqual(roles.slice(0, 10));
    await user.click(within(group).getByRole("button", { name: "+4, show all 14 roles" }));
    expect(shown().map((entry) => entry.textContent)).toEqual(roles);
    await user.click(within(group).getByRole("button", { name: "Show fewer roles" }));
    expect(shown()).toHaveLength(10);

    await user.click(within(region).getByRole("checkbox", { name: "Select all matching agents" }));
    const recipients = within(screen.getByRole("region", { name: "Broadcast" })).getByRole("list", {
      name: "Selected agents",
    });
    expect(within(recipients).getAllByRole("button", { name: /^Crowd \d+ ✕$/ })).toHaveLength(10);
    await user.click(within(recipients).getByRole("button", { name: "+2, show all 12 agents" }));
    expect(within(recipients).getAllByRole("button", { name: /^Crowd \d+ ✕$/ })).toHaveLength(12);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The Layout rule (`web/src/AGENTS.md`), point 6: the recipients the reader opened past their
// "+N" stay open when an agent list that comes back empty takes the composer away while the
// selection stands, and the composer comes back with the list.
test("the composer's opened recipients are still open after an empty agent list takes it away and it comes back", async () => {
  const user = userEvent.setup();
  const crowd: Agent[] = Array.from({ length: 12 }, (_, index) => ({
    ...agents[1],
    roles: [],
    session_id: `crowd-${index + 1}-session`,
    title: `Crowd ${index + 1}`,
  }));
  const page = renderAgents({ listedAgents: crowd });
  const recipients = () =>
    within(screen.getByRole("region", { name: "Broadcast" })).getByRole("list", {
      name: "Selected agents",
    });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await user.click(within(region).getByRole("checkbox", { name: "Select all matching agents" }));
    await user.click(within(recipients()).getByRole("button", { name: "+2, show all 12 agents" }));
    expect(within(recipients()).getAllByRole("button", { name: /^Crowd \d+ ✕$/ })).toHaveLength(12);

    page.listAgents.mockResolvedValue([]);
    await refetchAgents(page.queryClient);
    await waitFor(() => expect(screen.queryByRole("region", { name: "Broadcast" })).toBeNull());

    page.listAgents.mockResolvedValue(crowd);
    await refetchAgents(page.queryClient);
    await screen.findByRole("region", { name: "Broadcast" });
    expect(within(recipients()).getAllByRole("button", { name: /^Crowd \d+ ✕$/ })).toHaveLength(12);
    expect(within(recipients()).getByRole("button", { name: "Show fewer agents" })).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// D3: the pin no longer lifts a row out of its group - the rail is the pin's own home now - so
// a pinned session is in the group its row puts it in, first among that group's rows.
test("Agents keeps a pinned session in its own group, first among its rows", async () => {
  const user = userEvent.setup();
  const silent: Agent = {
    ...agents[1],
    last_activity: null,
    session_id: "silent-session",
    title: "Silent",
  };
  // The pin is the person's, held by Dispatch (INFRA-812): this page reads it from their agent
  // state, where it was `dispatch.agents.pinned:<login>` in this browser before.
  const page = renderAgents({
    agentState: { "silent-session": { pinned_at: "2026-09-14T00:00:00Z", unread_replies: 0 } },
    listedAgents: [...agents, silent],
  });
  const titles = (region: HTMLElement) =>
    within(region)
      .getAllByRole("heading", { hidden: false, level: 2 })
      .map((heading) => heading.textContent);

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await screen.findByRole("button", { name: "Unpin Silent" });
    // Dispatch has never heard from Silent, so it is Idle, not Active: the pin only puts it
    // ahead of the Reviewer, which is Idle too.
    expect(titles(region)).toEqual(["Planner", "Silent", "Reviewer"]);
    expect(groupCount(region, "idle")).toBe("(2)");

    const releaseReads = page.holdAgentStateReads();
    // The reads that follow the write wait, so what the row sees is what the page stored of
    // the write's own answer, not what a later read brought.
    // Another of the person's devices clears Silent's conversation first, so Dispatch's answer to
    // the unpin carries that Clear, which the press does not draw.
    page.serveAgentState("silent-session", {
      cleared_before: "2026-09-14T00:30:00Z",
      pinned_at: "2026-09-14T00:00:00Z",
      unread_replies: 0,
    });
    await user.click(within(region).getByRole("button", { name: "Unpin Silent" }));
    // Unpinned it stays in Idle, behind the Reviewer, whose activity is the newer of the two.
    await waitFor(() => expect(titles(region)).toEqual(["Planner", "Reviewer", "Silent"]));
    expect(groupCount(region, "idle")).toBe("(2)");
    await waitFor(() =>
      expect(storedState(page.queryClient, "silent-session")?.cleared_before).toBe(
        "2026-09-14T00:30:00Z"
      )
    );
    await releaseReads();
    expect(page.putAgentState.mock.calls.map(([session, input]) => [session, input])).toEqual([
      ["silent-session", { pinned: false }],
    ]);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// INFRA-3135 round 24 (the tester's, measured in builds Jobs infra-3135-a5b-h and -a5b-b): two
// agents of one group are pinned, Alpha first in pin order, and the reader presses Enter on
// Alpha's Unpin. The row moves below Beta's, and the browser puts the focus back on the button
// that moved with it - in WebKit at 390x664 that left "Pin Alpha" at 816 px in a 664 px window,
// with nothing scrolled. A landing is one the reader can see, and nothing scrolls to reach it, so
// the focus goes with no scroll to the same control of the row now standing where Alpha's stood,
// Beta's own pin button.
test("Unpin that leaves the focus on the moved row's own control out of sight hands it to the pin of the row now at its place", async () => {
  const user = userEvent.setup();
  const pinnedIdle = (title: string, sessionID: string): Agent => ({
    ...agents[1],
    session_id: sessionID,
    title,
  });
  const page = renderAgents({
    agentState: {
      "alpha-session": { pinned_at: "2026-09-14T00:00:00Z", unread_replies: 0 },
      "beta-session": { pinned_at: "2026-09-14T00:10:00Z", unread_replies: 0 },
    },
    listedAgents: [pinnedIdle("Alpha", "alpha-session"), pinnedIdle("Beta", "beta-session")],
  });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const unpinAlpha = await screen.findByRole("button", { name: "Unpin Alpha" });
    expect(
      within(region)
        .getAllByRole("heading", { hidden: false, level: 2 })
        .map((heading) => heading.textContent)
    ).toEqual(["Alpha", "Beta"]);
    // Where the move leaves Alpha's own button: below the window, as WebKit left it at 390x664,
    // where the button stood 152 px past the window's foot. happy-dom lays nothing out itself.
    unpinAlpha.getBoundingClientRect = () => new DOMRect(0, window.innerHeight + 152, 200, 40);
    act(() => unpinAlpha.focus());
    await user.keyboard("{Enter}");

    const pinAlpha = await screen.findByRole("button", { name: "Pin Alpha" });
    expect(screen.getByRole("button", { name: "Unpin Beta" })).toHaveFocus();
    expect(pinAlpha).not.toHaveFocus();
    expect(document.activeElement).not.toBe(document.body);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

/** Heard from eleven minutes ago, its last Dispatch activity half an hour old: Quiet. Dated as a
 *  row builds it, since a row reads its `seen 11 minutes ago`. */
function staleAgent(): Agent {
  return {
    ...agents[1],
    last_activity: minutesAgo(30),
    last_seen: ago(11 * 60_000),
    session_id: "stale-session",
    title: "Stale",
  };
}

test("Agents puts a session unseen for ten minutes in Quiet, which collapses and opens", async () => {
  const user = userEvent.setup();
  const page = renderAgents({ listedAgents: [staleAgent(), ...agents] });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const titles = () =>
      within(region)
        .getAllByRole("heading", { hidden: false, level: 2 })
        .map((heading) => heading.textContent);
    expect(titles()).toEqual(["Planner", "Reviewer", "Stale"]);
    expect(groupCount(region, "quiet")).toBe("(1)");
    const quiet = groupToggle(region, "quiet");
    expect(quiet).toHaveAttribute("aria-expanded", "true");

    await user.click(quiet);
    expect(quiet).toHaveAttribute("aria-expanded", "false");
    expectFolded(region, "Stale");
    expect(titles()).toEqual(["Planner", "Reviewer"]);

    await user.click(quiet);
    expect(quiet).toHaveAttribute("aria-expanded", "true");
    const staleCard = card(region, "Stale");
    // Still listed, so still running: the group is what says it has been quiet, and the mark's
    // `title` says for how long.
    expect(within(staleCard).getByRole("img", { name: "Running" })).toHaveAttribute(
      "title",
      "Running · seen 11 minutes ago"
    );
    expect(titles()).toEqual(["Planner", "Reviewer", "Stale"]);
    // A collapsed group's rows keep their composer.
    await expand(user, staleCard, "Stale");
    expect(within(staleCard).getByRole("textbox", { name: "Comment" })).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// D3, in the case the page used to lift out: the pin is a place in the rail, not a place in
// another group, so a pinned session nobody has heard from for ten minutes is still Quiet.
test("Agents keeps a pinned session unseen for ten minutes in Quiet", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    agentState: { "stale-session": { pinned_at: "2026-09-14T00:00:00Z", unread_replies: 0 } },
    listedAgents: [...agents, staleAgent()],
  });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await screen.findByRole("button", { name: "Unpin Stale" });
    expect(groupCount(region, "quiet")).toBe("(1)");
    expect(groupCount(region, "active")).toBe("(0)");
    // Collapsing Quiet takes the pinned row with it, which is where it is listed.
    await user.click(groupToggle(region, "quiet"));
    expectFolded(region, "Stale");
    expect(
      within(region)
        .getAllByRole("heading", { hidden: false, level: 2 })
        .map((heading) => heading.textContent)
    ).toEqual(["Planner", "Reviewer"]);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// D2: the four tests overlap and the first match wins. A session with a question for the reader
// is where they will look for it, however long it has been silent - and in that group alone.
test("Agents lists a session with an open ask under Needs you alone, however long it has been silent", async () => {
  const user = userEvent.setup();
  const silentForHours: Agent = {
    ...staleAgent(),
    last_activity: null,
    last_seen: now - 2 * 60 * 60_000,
  };
  const page = renderAgents({
    inboxRows: [
      ...inbox,
      { ...inbox[0], author: { id: "stale-session", kind: "session" }, id: "ask-stale" },
    ],
    listedAgents: [...agents, silentForHours],
  });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await within(region).findByText("Needs you 1", { exact: true });
    expect(groupCount(region, "needs-you")).toBe("(2)");
    expect(groupCount(region, "quiet")).toBe("(0)");
    // Collapsing Needs you takes the row with it: it is in that group and in no other.
    await user.click(groupToggle(region, "needs-you"));
    expectFolded(region, "Stale");
    expectFolded(region, "Planner");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A session with replies the reader has not read is waiting on them as surely as an ask is.
test("Agents lists a session with unread replies under Needs you", async () => {
  const page = renderAgents({
    agentState: { "reviewer-session": { unread_replies: 2 } },
    listedAgents: agents,
  });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await within(region).findByRole("button", { name: "New replies 2 from Reviewer" });
    await waitFor(() => expect(groupCount(region, "needs-you")).toBe("(2)"));
    expect(groupCount(region, "idle")).toBe("(0)");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// R7: the page lists the sessions the listener lists, so a session that has ended is in none of
// the four groups - it keeps its row under `Replied, no longer connected`, where its unread
// replies can still be reached.
test("Agents lists an ended session under Replied, no longer connected and in no group", async () => {
  const page = renderAgents({
    agentState: { "gone-session": { unread_replies: 1 } },
    listedAgents: agents,
  });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const ended = await screen.findByRole("region", { name: "Replied, no longer connected" });
    expect(within(ended).getByText("New reply 1")).toBeTruthy();
    expect(groupNames(region)).toEqual(["Needs you", "Active", "Idle", "Quiet"]);
    expect(groupCount(region, "needs-you")).toBe("(1)");
    expect(groupCount(region, "active")).toBe("(0)");
    expect(groupCount(region, "idle")).toBe("(1)");
    expect(groupCount(region, "quiet")).toBe("(0)");
    // The ended session's row is outside the list the groups draw.
    expect(region.querySelector('[data-agent-row="gone-session"]')).toBeNull();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The pin belongs to the person, not to the browser (INFRA-812, R1): pressing it writes the
// session's state to Dispatch, so their other browsers and the rail show it, and nothing of it
// is kept in this browser's own storage.
test("Agents pins a card by writing the person's agent state, not a browser preference", async () => {
  const user = userEvent.setup();
  const first = renderAgents();
  let firstActive = true;

  try {
    const pin = await screen.findByRole("button", { name: "Pin Planner" });
    expect(pin).toHaveAttribute("aria-pressed", "false");
    const releaseReads = first.holdAgentStateReads();
    // The reads that follow the write wait, so what the row sees is what the page stored of
    // the write's own answer, not what a later read brought.
    await user.click(pin);

    const unpin = await screen.findByRole("button", { name: "Unpin Planner" });
    expect(unpin).toHaveAttribute("aria-pressed", "true");
    // The press draws the pin at the browser's time; the answer carries Dispatch's.
    await waitFor(() =>
      expect(storedState(first.queryClient, "planner-session")?.pinned_at).toBe(ANSWERED_PIN_AT)
    );
    await releaseReads();
    expect(within(unpin.closest("article") ?? unpin).getByRole("heading").textContent).toBe(
      "Planner"
    );
    expect(first.putAgentState.mock.calls.map(([session, input]) => [session, input])).toEqual([
      ["planner-session", { pinned: true }],
    ]);
    expect(window.localStorage.getItem("dispatch.agents.pinned:alice")).toBeNull();

    // The person's second browser reads the same pin from Dispatch, with nothing of this one's.
    first.view.unmount();
    first.restore();
    firstActive = false;
    const second = renderAgents({
      agentState: { "planner-session": { pinned_at: "2026-09-14T00:00:00Z", unread_replies: 0 } },
    });
    try {
      const elsewhere = await screen.findByRole("button", { name: "Unpin Planner" });
      expect(elsewhere).toHaveAttribute("aria-pressed", "true");
    } finally {
      second.view.unmount();
      second.restore();
    }
  } finally {
    if (firstActive) {
      first.view.unmount();
      first.restore();
    }
  }
});

test("Agents sends without an issue through the agent message route", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    const comment = within(planner).getByRole("textbox", { name: "Comment" });
    await type(user, comment, "/btw Check the deployment");
    // The composer's own form submit, which user-event has no form for.
    fireEvent.submit(within(planner).getByRole("form", { name: "Comment composer" }));
    await waitFor(() =>
      expect(page.createAgentMessage).toHaveBeenCalledWith(
        "planner-session",
        { body: "Check the deployment", delivery: "btw" },
        keyedAttempt,
        undefined
      )
    );
  } finally {
    page.view.unmount();
    page.restore();
  }
});

const coreIssue: IssueSummary = {
  advances: [],
  advances_revision: 0,
  assignee: null,
  claim: null,
  components: { mode: "inherit", ids: [], unknown: [], reason: null, inherited_from: null },
  key: "CORE-1",
  labels: [],
  last_seq: 0,
  open_asks: 0,
  progress: { tasks: null, children: null },
  parent: null,
  blocked_by: [],
  primary_artifact_id: "artifact-1",
  priority: null,
  priority_from: null,
  resolved_priority: null,
  rank: "U",
  route: null,
  repo: null,
  resolved_repo: null,
  due_date: null,
  route_holder: null,
  route_status: null,
  route_status_reason: null,
  status: "todo",
  title: "Core work",
  updated_at: "2026-09-14T00:00:00Z",
  closed_at: null,
  created_by: null,
  created_at: "2026-09-14T00:00:00Z",
};

/** The Issue list a card's own trigger opened, portalled out of the card: the panel the trigger
 *  names in `aria-controls`. */
function issueList(agentCard: HTMLElement): HTMLElement {
  return panelOf(
    within(agentCard).getByRole("button", { hidden: true, name: pickNamed("Choose issue") })
  );
}

test("Agents keeps selected-issue sends on the issue message route", async () => {
  const user = userEvent.setup();
  const page = renderAgents({ issues: [coreIssue] });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    await user.click(within(planner).getByRole("button", { name: pickNamed("Choose issue") }));
    await user.click(
      await within(issueList(planner)).findByRole("option", { name: "CORE-1 · Core work" })
    );
    await waitFor(() =>
      expect(
        (within(planner).getByRole("textbox", { name: "Comment" }) as HTMLTextAreaElement).value
      ).toBe("[@Planner](dispatch://agent/planner-session) ")
    );
    // The pick wrote the party's mention into the box, and the one space a seed ends with, so
    // the rest of the message is written after it: replacing the box would drop that mention.
    const comment = within(planner).getByRole("textbox", { name: "Comment" });
    await user.click(comment);
    await user.paste("Track this under Core");
    // The composer's own form submit, which user-event has no form for.
    fireEvent.submit(within(planner).getByRole("form", { name: "Comment composer" }));
    await waitFor(() =>
      // Planner takes Aside and BTW but not Send, so the plain message is an Aside.
      expect(page.createComment).toHaveBeenCalledWith(
        "CORE-1",
        {
          body: "[@Planner](dispatch://agent/planner-session) Track this under Core",
          delivery: "aside",
        },
        keyedAttempt
      )
    );
  } finally {
    page.view.unmount();
    page.restore();
  }
});

/** Opens a row's Issue list and picks the row named `issue`: an issue's key and title, or No
 *  issue. */
async function pickIssue(user: UserEvent, row: HTMLElement, issue: string): Promise<void> {
  await user.click(within(row).getByRole("button", { name: pickNamed("Choose issue") }));
  await user.click(await within(issueList(row)).findByRole("option", { name: issue }));
}

// An Agents row's composer is one box for its session, whose address the issue picker moves. The
// picker is the reader's own control, so a message Dispatch refused goes with the pick: the draft
// takes the issue's mention at once, and its Retry comments on the issue, a new write under a key
// of its own, rather than sending the direct message again.
test("a direct message refused on an Agents row goes with the issue pick, and its Retry comments there", async () => {
  const user = userEvent.setup();
  const page = renderAgents({ issues: [coreIssue] });
  page.createAgentMessage.mockRejectedValueOnce(
    new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused the message" })
  );

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    const field = within(planner).getByRole<HTMLTextAreaElement>("textbox", { name: "Comment" });
    const composer = within(planner).getByRole("form", { name: "Comment composer" });
    await type(user, field, "Status please");
    // The composer's own form submit, which user-event has no form for.
    fireEvent.submit(composer);
    await within(planner).findByText("Couldn't send — Dispatch refused the message");

    await pickIssue(user, planner, "CORE-1 · Core work");
    // The issue's seed names Planner as the link a pick writes (`seededDraft`, R4).
    await waitFor(() =>
      expect(field.value).toBe("[@Planner](dispatch://agent/planner-session) Status please")
    );
    expect(within(planner).queryByText(/This message was written/)).not.toBeInTheDocument();
    await user.click(within(planner).getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(page.createComment).toHaveBeenCalledTimes(1));
    expect(page.createComment.mock.calls.map(([issue, input]) => [issue, input.body])).toEqual([
      ["CORE-1", "[@Planner](dispatch://agent/planner-session) Status please"],
    ]);
    expect(page.createAgentMessage).toHaveBeenCalledTimes(1);
    expect(page.createComment.mock.calls[0]?.[2].key).not.toBe(
      page.createAgentMessage.mock.calls[0]?.[2].key
    );
  } finally {
    page.view.unmount();
    page.restore();
  }
});

/** A picture pasted into a row's message. */
const shot = new File(["bytes"], "shot.png", { type: "image/png" });

// A file pasted into an Agents row is uploaded to the address the row was on, as a message is
// sent to it, and its reference belongs to the draft it was pasted into. The picker is the
// reader's own control, so that draft goes with a pick, and so does a refused upload: its Retry
// is offered at once, uploads to the issue the file was pasted for - the press carries it - and
// adds the file's reference to the message the row now writes.
test("an upload refused on an Agents row's issue goes with the pick, and its Retry joins the message there", async () => {
  const user = userEvent.setup();
  const page = renderAgents({ issues: [coreIssue] });
  const uploadArtifact = spyOn(api, "uploadArtifact")
    .mockRejectedValueOnce(
      new ApiError(413, { code: "FILE_TOO_LARGE", error: "That file is too large." })
    )
    .mockResolvedValue({
      artifact: { name: "shot.png", slug: "shot-png" },
      version: { number: 1 },
    } as never);

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    const field = within(planner).getByRole<HTMLTextAreaElement>("textbox", { name: "Comment" });
    await pickIssue(user, planner, "CORE-1 · Core work");
    // The issue's seed names Planner as the link a pick writes (`seededDraft`, R4).
    await waitFor(() => expect(field.value).toBe("[@Planner](dispatch://agent/planner-session) "));
    // user-event's paste carries text, never the file this field uploads.
    fireEvent.paste(field, { clipboardData: { files: [shot] } });
    await within(planner).findByText("That file is too large.");

    await pickIssue(user, planner, "No issue");
    await waitFor(() => expect(field.value).toBe(""));
    expect(within(planner).queryByText(/This file was pasted/)).not.toBeInTheDocument();
    await user.click(within(planner).getByRole("button", { name: "Retry" }));
    await waitFor(() =>
      expect(field.value).toBe("![shot.png](dispatch://CORE-1/artifact/shot-png@v1)")
    );
    expect(uploadArtifact.mock.calls.map(([owner]) => owner)).toEqual([
      { issue: "CORE-1" },
      { issue: "CORE-1" },
    ]);
  } finally {
    page.view.unmount();
    page.restore();
    uploadArtifact.mockRestore();
  }
});

// A file's reference belongs to the draft it was pasted into, and an issue pick is the reader's
// own move, which that draft goes with. One that lands after the pick joins the message at once,
// naming the issue the file went to, not the address the row writes to now.
test("an upload that lands after an Agents row's issue pick joins the message at once, naming its issue", async () => {
  const user = userEvent.setup();
  const page = renderAgents({ issues: [coreIssue] });
  const stored = Promise.withResolvers<never>();
  const uploadArtifact = spyOn(api, "uploadArtifact").mockReturnValue(stored.promise);

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    const field = within(planner).getByRole<HTMLTextAreaElement>("textbox", { name: "Comment" });
    await pickIssue(user, planner, "CORE-1 · Core work");
    // The issue's seed names Planner as the link a pick writes (`seededDraft`, R4).
    await waitFor(() => expect(field.value).toBe("[@Planner](dispatch://agent/planner-session) "));
    // user-event's paste carries text, never the file this field uploads.
    fireEvent.paste(field, { clipboardData: { files: [shot] } });
    await waitFor(() => expect(uploadArtifact).toHaveBeenCalledTimes(1));

    await pickIssue(user, planner, "No issue");
    await waitFor(() => expect(field.value).toBe(""));
    act(() =>
      stored.resolve({
        artifact: { name: "shot.png", slug: "shot-png" },
        version: { number: 1 },
      } as never)
    );
    await waitFor(() =>
      expect(field.value).toBe("![shot.png](dispatch://CORE-1/artifact/shot-png@v1)")
    );
    expect(within(planner).queryByText(/is uploaded/)).not.toBeInTheDocument();
    expect(uploadArtifact).toHaveBeenCalledTimes(1);
  } finally {
    page.view.unmount();
    page.restore();
    uploadArtifact.mockRestore();
  }
});

test("Agents loads only open issues when an optional picker is opened", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    expect(page.listIssues).not.toHaveBeenCalled();
    await user.click(within(planner).getByRole("button", { name: pickNamed("Choose issue") }));
    await waitFor(() => expect(page.listIssues).toHaveBeenCalledWith({ open: true }));
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// INFRA-3135, R3: "Every list of options a reader picks from holds a text box that narrows the
// options." The composer's Issue list is such a list: its options are the project's issues,
// which grow with the project. Opened, it holds a text box of its own, a word typed into it
// leaves only the issues that match, and Enter picks the one left and hands the reader to the
// message it addresses.
test("the composer's Issue list holds a text box that narrows the issues, and Enter picks into the message", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    issues: [coreIssue, { ...coreIssue, key: "CORE-2", title: "Rollout plan" }],
  });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    const before = new Set(textBoxes());
    const toggle = within(planner).getByRole("button", { name: pickNamed("Choose issue") });
    await user.click(toggle);
    const named = (box: Element) =>
      [...listOf(box).querySelectorAll('[role="option"]')].map((option) => option.textContent);
    let own: Element[] = [];
    await waitFor(() => {
      own = textBoxes().filter((box) => !before.has(box));
      expect(own, "the Issue list holds no text box of its own").toHaveLength(1);
      expect(named(own[0] as Element)).toContain("CORE-1 · Core work");
    });
    const box = own[0] as HTMLElement;
    await waitFor(() => expect(box).toHaveFocus());
    await user.keyboard("rollout");
    expect(named(box), `"rollout" leaves only CORE-2 in the Issue list`).toEqual([
      "CORE-2 · Rollout plan",
    ]);
    await user.keyboard("{Enter}");
    expect(toggle).toHaveTextContent("Issue: CORE-2");
    expect(within(planner).getByRole("textbox", { name: "Comment" })).toHaveFocus();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("Agents renders each targeted message and its reply beneath the matching card", async () => {
  const user = userEvent.setup();
  const root = message("Can this ship?", {
    deliveries: [
      {
        ...messageDeliveryFields(),
        attempt: 1,
        created_at: recentAttemptAt,
        delivery: "btw",
        envelope_id: "envelope-1",
        error: null,
        message_id: "message-1",
        reply_id: "message-2",
        session_id: "planner-session",
        state: "sent",
      },
    ],
  });
  const page = renderAgents({
    messages: [
      {
        message: root,
        replies: [
          message("Yes, it can.", {
            author: { id: "planner-session", kind: "session" },
            id: "message-2",
            in_reply_to: root.id,
          }),
        ],
      },
    ],
  });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    const conversation = await within(planner).findByRole("list", {
      name: "Conversation with Planner",
    });
    await expect(within(conversation).findByText("Can this ship?")).resolves.toBeTruthy();
    await expect(within(conversation).findByText("Yes, it can.")).resolves.toBeTruthy();
    expect(within(conversation).getByText(wholeText("Answered by Planner"))).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("Agents keeps an issue-attached legacy reply on its issue message route", async () => {
  const user = userEvent.setup();
  const root = message("Can this ship?", {
    issue_key: "CORE-1",
    target: "session:planner-session",
    deliveries: [
      {
        ...messageDeliveryFields(),
        attempt: 1,
        created_at: recentAttemptAt,
        delivery: "btw",
        envelope_id: "envelope-1",
        error: null,
        message_id: "message-1",
        reply_id: null,
        session_id: "planner-session",
        state: "sent",
      },
    ],
  });
  const page = renderAgents({ messages: [{ message: root, replies: [] }] });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    await within(planner).findByText("Can this ship?");
    await user.click(within(planner).getByRole("button", { name: "Reply" }));
    const comment = within(planner).getByRole("textbox", { name: "Comment" });
    await type(user, comment, "Follow up");
    // The composer's own form submit, which user-event has no form for.
    fireEvent.submit(within(planner).getByRole("form", { name: "Comment composer" }));

    await waitFor(() =>
      expect(page.createMessage).toHaveBeenCalledWith(
        "CORE-1",
        {
          body: "Follow up",
          delivery: "btw",
          in_reply_to: "message-1",
          target: "session:planner-session",
        },
        keyedAttempt
      )
    );
    expect(page.createAgentMessage).not.toHaveBeenCalled();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

/** A failed attempt of the message `id`, in `delivery`'s mode, to the Planner. */
function failedAttempt(id: string, delivery: MessageDeliveryMode): MessageDelivery {
  return {
    ...messageDeliveryFields(),
    attempt: 1,
    created_at: recentAttemptAt,
    delivery,
    envelope_id: null,
    error: "no live session planner-session",
    message_id: id,
    reply_id: null,
    session_id: "planner-session",
    state: "failed",
  };
}

/** The listed agents, with the Planner advertising steer beside its own capabilities: read as each
 *  row runs, since `agents` is dated again before every row. */
function steerCapableAgents() {
  return agents.map((candidate) =>
    candidate.session_id === "planner-session"
      ? { ...candidate, capabilities: [...candidate.capabilities, "steer"] }
      : candidate
  );
}

test("Agents retain targeted-message retries and attempt history", async () => {
  const user = userEvent.setup();
  const root = message("Can this ship?", {
    deliveries: [failedAttempt("message-1", "btw")],
  });
  const page = renderAgents({
    listedAgents: steerCapableAgents(),
    messages: [{ message: root, replies: [] }],
  });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    const retry = await within(planner).findByRole("button", { name: "Use Send instead" });
    expect(retry).not.toHaveAttribute("disabled");
    const sameMode = within(planner).getByRole("button", { name: "Retry" });
    expect(sameMode).not.toHaveAttribute("disabled");
    await user.click(retry);
    await waitFor(() =>
      expect(page.createMessageDelivery).toHaveBeenCalledWith("message-1", "steer", keyedAttempt)
    );
    // The same-mode Retry re-sends the attempt's own mode, the only retry that cannot deliver
    // the message twice.
    await user.click(sameMode);
    await waitFor(() =>
      expect(page.createMessageDelivery).toHaveBeenCalledWith("message-1", "btw", keyedAttempt)
    );
  } finally {
    page.view.unmount();
    page.restore();
  }
});

/** Where the focus is, in words: the button that holds it, by its text, else the tag of the
 *  element that does. */
function focusedControl(): string {
  const focused = document.activeElement;
  return focused instanceof HTMLButtonElement
    ? `button ${focused.textContent ?? ""}`
    : (focused?.tagName.toLowerCase() ?? "nothing");
}

/** How each retry button of `names` in `row` stands, in words: `disabled` while it is disabled,
 *  `held` while it is held (`aria-disabled`), and `free` otherwise. */
function retryButtons(row: HTMLElement, names: readonly string[]): string[] {
  return names.map((name) => {
    const button = within(row).getByRole<HTMLButtonElement>("button", { name });
    const held = button.getAttribute("aria-disabled") === "true" ? "held" : "free";
    return `${name}: ${button.disabled ? "disabled" : held}`;
  });
}

/** A message whose one attempt, an aside, failed: its retry row draws Retry and both mode
 *  changes. */
const failedAside = {
  message: message("Can this ship?", { deliveries: [failedAttempt("message-1", "aside")] }),
  replies: [],
} as const;

// `DispatchQueryClient` answers the invalidation of the idle conversation after a delivery retry
// with the conversation's own fetch, which TanStack pauses while the browser is offline, and no
// request deadline runs while a fetch is paused. So the retry's hold through that read has a
// timer of its own, the request deadline (`REQUEST_DEADLINE_MS`). Retry and the mode changes are
// held (`aria-disabled`), never disabled, while the retry is out and through that read. A
// disabled button drops the focus to the page's body in a browser, and does here under
// `emulateChromiumFocusFixup`. So the pressed button keeps the focus, and a second press sends
// nothing. At the deadline the row is let go, and the conversation says it is not read yet and
// why. Once the network returns, the conversation is read and the note goes. A message's retry
// row and a reply's are two writes of their own, each held through the same read.
test.each([
  {
    drawn: ["Retry", "Use BTW instead", "Use Send instead"],
    exchange: failedAside,
    mode: "aside",
    pressed: "Retry",
    retried: "message-1",
    which: "message's",
  },
  {
    drawn: ["Retry", "Use BTW instead", "Use Send instead"],
    exchange: failedAside,
    mode: "btw",
    pressed: "Use BTW instead",
    retried: "message-1",
    which: "message's",
  },
  {
    drawn: ["Retry", "Use BTW instead", "Use Send instead"],
    exchange: failedAside,
    mode: "steer",
    pressed: "Use Send instead",
    retried: "message-1",
    which: "message's",
  },
  {
    drawn: ["Retry", "Use BTW instead"],
    exchange: {
      // The session's answer takes the message's own retry row away, so only the reply's is drawn.
      message: message("Can this ship?"),
      replies: [
        message("Looking into it.", {
          author: { id: "planner-session", kind: "session" },
          id: "message-2",
          in_reply_to: "message-1",
        }),
        message("Any update?", {
          deliveries: [failedAttempt("message-3", "steer")],
          id: "message-3",
          in_reply_to: "message-1",
        }),
      ],
    },
    mode: "steer",
    pressed: "Retry",
    retried: "message-3",
    which: "reply's",
  },
] as const)(
  "offline, the $which $pressed holds its retry row with the focus on it through the write and the paused read, and lets go at the request deadline, saying why",
  async ({ drawn, exchange, mode, pressed: pressedName, retried }) => {
    const online = onlineManager.isOnline();
    const user = userEvent.setup();
    const page = renderAgents({
      listedAgents: steerCapableAgents(),
      messages: [{ message: exchange.message, replies: [...exchange.replies] }],
      queryClient: new DispatchQueryClient({ defaultOptions: { queries: { retry: false } } }),
    });
    // The retry's answer, held until the case moves the clock, so what it sets off runs in `act`.
    const delivered = Promise.withResolvers<MessageDelivery>();
    page.createMessageDelivery.mockImplementation(() => delivered.promise);
    const stopFocusFixup = emulateChromiumFocusFixup();

    try {
      const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
      await expand(user, planner, "Planner");
      const pressed = await within(planner).findByRole("button", { name: pressedName });
      const row = () => ({ buttons: retryButtons(planner, drawn), focus: focusedControl() });
      const held = {
        buttons: drawn.map((name) => `${name}: held`),
        focus: `button ${pressedName}`,
      };
      const reads = page.listAgentMessages.mock.calls.length;
      jest.useFakeTimers();
      const onClock = userOnFakeClock();
      /** Presses the held button again, by key and by pointer, and lets what it set off run. */
      const pressAgain = async () => {
        await onClock.keyboard("{Enter}");
        await onClock.click(pressed);
        await tick(0);
      };
      onlineManager.setOnline(false);
      act(() => pressed.focus());
      await onClock.keyboard("{Enter}");
      await tick(0);
      expect(page.createMessageDelivery).toHaveBeenCalledWith(retried, mode, keyedAttempt);
      // The retry is out: the row is held, and the pressed button keeps the focus.
      expect(row()).toEqual(held);
      await pressAgain();
      expect(page.createMessageDelivery).toHaveBeenCalledTimes(1);

      delivered.resolve({
        ...failedAttempt(retried, mode),
        attempt: 2,
        envelope_id: "envelope-2",
        error: null,
        state: "sent",
      });
      await tick(1_000);
      expect(
        page.queryClient.getQueryState(["agents", "planner-session", "messages"])?.fetchStatus
      ).toBe("paused");
      // The retry landed and its read is paused: the row is still held, with the focus.
      expect(row()).toEqual(held);
      await pressAgain();
      expect(page.createMessageDelivery).toHaveBeenCalledTimes(1);

      // The retry landed within the second before, which is when the hold's timer started.
      await tick(REQUEST_DEADLINE_MS - 2_000);
      expect(row()).toEqual(held);

      await tick(2_000);
      expect(row()).toEqual({
        buttons: drawn.map((name) => `${name}: free`),
        focus: `button ${pressedName}`,
      });
      expect(page.listAgentMessages.mock.calls.length).toBe(reads);
      expect(within(planner).getByText(/^Could not load this conversation\./).textContent).toBe(
        "Could not load this conversation. Dispatch could not be reached."
      );

      act(() => onlineManager.setOnline(true));
      await tick(0);
      expect(page.listAgentMessages.mock.calls.length).toBeGreaterThan(reads);
      expect(within(planner).queryByText(/^Could not load this conversation\./)).toBeNull();
    } finally {
      stopFocusFixup();
      // The page and its reads go before the network returns, so no read paused offline goes on.
      page.view.unmount();
      page.queryClient.clear();
      onlineManager.setOnline(online);
      realClock();
      page.restore();
    }
  }
);

test("Use Send instead is disabled when the target does not advertise steer", async () => {
  const user = userEvent.setup();
  const root = message("Can this ship?", {
    deliveries: [failedAttempt("message-1", "btw")],
  });
  // The shared "planner" fixture advertises aside and btw, not steer.
  const page = renderAgents({ messages: [{ message: root, replies: [] }] });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    const retry = await within(planner).findByRole("button", { name: "Use Send instead" });
    expect(retry.hasAttribute("disabled")).toBe(true);
    expect(retry).not.toHaveAttribute("title");
    await within(planner).findByText(wholeText("Planner does not support Send — use BTW."));
    expect(within(planner).getByRole("button", { name: "Retry" })).not.toHaveAttribute("disabled");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

/** One attempt of `messageID` to `sessionID` in `delivery` mode, sent. */
function sentAttempt(
  messageID: string,
  delivery: "aside" | "btw" | "steer",
  overrides: Partial<MessageDelivery> = {}
): MessageDelivery {
  return {
    ...messageDeliveryFields(),
    attempt: 1,
    created_at: recentAttemptAt,
    delivery,
    envelope_id: "envelope-1",
    error: null,
    message_id: messageID,
    reply_id: null,
    session_id: "planner-session",
    state: "sent",
    ...overrides,
  };
}

const accepted = { accepted_as: "user_turn", accepted_at: recentAttemptAt } as const;

// A person's direct Send or Aside that a session took as its own user turn is answered in the
// session's conversation, never with a Dispatch reply, so its card waits on no reply and
// offers no other way to send it. The session records that with Dispatch; nothing else says it,
// so every attempt the session did not accept - an older plugin's, an accept Dispatch refused -
// keeps today's card and its mode-change row.
for (const [name, session, read, headline, retries] of [
  [
    "a person's direct Aside the session took as its own turn",
    "Planner",
    {
      message: message("Where is the dashboard?", {
        deliveries: [sentAttempt("message-1", "aside", accepted)],
      }),
      replies: [],
    },
    "Delivered to Planner's conversation (Aside)",
    0,
  ],
  [
    "a person's reply the session took as its own turn",
    "Planner",
    {
      message: message("Where is the dashboard?", {
        deliveries: [sentAttempt("message-1", "aside", accepted)],
      }),
      replies: [
        message("And the logs?", {
          deliveries: [sentAttempt("message-2", "steer", accepted)],
          id: "message-2",
          in_reply_to: "message-1",
        }),
      ],
    },
    "Delivered to Planner's conversation (Send)",
    0,
  ],
  [
    "a turn the session took whose send the listener later recorded as failed",
    "Planner",
    {
      message: message("Where is the dashboard?", {
        deliveries: [
          sentAttempt("message-1", "aside", {
            ...accepted,
            envelope_id: null,
            error: RECEIPT_TIMEOUT_CAUSE,
            state: "failed",
          }),
        ],
      }),
      replies: [],
    },
    "Delivered to Planner's conversation (Aside)",
    0,
  ],
  [
    "a person's direct Aside the session did not accept",
    "Planner",
    {
      message: message("Where is the dashboard?", {
        deliveries: [sentAttempt("message-1", "aside")],
      }),
      replies: [],
    },
    "Sent to Planner (Aside)",
    1,
  ],
  [
    "an Aside an aside-only session got as a card",
    "Reviewer",
    {
      message: message("Where is the dashboard?", {
        deliveries: [sentAttempt("message-1", "aside", { session_id: "reviewer-session" })],
        target: "session:reviewer-session",
      }),
      replies: [],
    },
    "Sent to Reviewer (Aside)",
    1,
  ],
] as const satisfies readonly (readonly [
  string,
  string,
  AgentConversationRead,
  string,
  number,
])[]) {
  test(`Agents shows ${name} as ${retries === 0 ? "delivered to the conversation" : "sent, awaiting a reply"}`, async () => {
    const user = userEvent.setup();
    // As a current Dispatch answers: a direct message no broadcast sent reads broadcast_id null.
    const page = renderAgents({
      messages: [
        {
          message: { ...read.message, broadcast_id: null },
          replies: read.replies.map((reply) => ({ ...reply, broadcast_id: null })),
        },
      ],
    });

    try {
      const target = card(await screen.findByRole("region", { name: "Agents" }), session);
      await expand(user, target, session);
      await within(target).findByText(wholeText(headline));
      expect(within(target).queryAllByRole("button", { name: "Use BTW instead" })).toHaveLength(
        retries
      );
    } finally {
      page.view.unmount();
      page.restore();
    }
  });
}

/** One exchange: a root from Alice at `createdAt`, optionally answered by the planner. */
function exchange(
  id: string,
  body: string,
  createdAt: string,
  reply?: { body: string; createdAt: string; unread?: boolean }
): AgentConversationRead {
  const root = message(body, { created_at: createdAt, id });
  return {
    message: root,
    unread: reply?.unread,
    replies:
      reply === undefined
        ? []
        : [
            message(reply.body, {
              author: { id: "planner-session", kind: "session" },
              created_at: reply.createdAt,
              id: `${id}-reply`,
              in_reply_to: id,
            }),
          ],
  };
}

test("Agents shows only the newest exchange and folds the rest behind Show N older", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    messages: [
      exchange("m3", "Third question", "2026-09-14T03:00:00Z", {
        body: "Third answer",
        createdAt: "2026-09-14T03:01:00Z",
      }),
      exchange("m2", "Second question", "2026-09-14T02:00:00Z"),
      exchange("m1", "First question", "2026-09-14T01:00:00Z"),
    ],
  });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    const conversation = await within(planner).findByRole("list", {
      name: "Conversation with Planner",
    });
    await expect(within(conversation).findByText("Third question")).resolves.toBeTruthy();
    expect(within(conversation).getByText("Third answer")).toBeTruthy();
    expect(within(conversation).queryByText("Second question")).not.toBeInTheDocument();
    expect(within(conversation).queryByText("First question")).not.toBeInTheDocument();
    const older = within(planner).getByRole("button", { name: "Show 2 older" });
    expect(older).toHaveAttribute("aria-expanded", "false");

    await user.click(older);
    expect(older).toHaveAttribute("aria-expanded", "true");
    // Newest first, the fold's rows beneath the newest exchange in the same list. A body is a
    // full Markdown block (its text in a `<p>` under the root); the reply's quote of its
    // parent is a one-line preview with no paragraph, so only paragraphs are counted.
    await waitFor(() =>
      expect(
        within(conversation)
          .getAllByText(/question$/, { selector: ".dispatch-markdown > p" })
          .map((node) => node.textContent)
      ).toEqual(["Third question", "Second question", "First question"])
    );

    await user.click(older);
    expect(within(conversation).queryByText("Second question")).not.toBeInTheDocument();
    expect(within(conversation).getByText("Third question")).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// An agent answering a human's direct message is news the human did not go looking for: the
// count shows in the navigation and on the agent's row until the conversation is opened, and
// opening it records how far it was read, so the count stays gone on every device.
test("an agent's unread reply shows on its row and in the navigation until its conversation is opened", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    agentState: { "planner-session": { unread_replies: 1 } },
    messages: [
      exchange("m1", "Where is the dashboard?", "2026-09-14T01:00:00Z", {
        body: "At /dash.",
        createdAt: "2026-09-14T01:05:00Z",
      }),
    ],
  });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    // The test viewport is compact, so the shell's header carries the badge the rail would.
    await expect(screen.findByRole("link", { name: "New reply 1" })).resolves.toBeTruthy();
    expect(within(planner).queryByText("At /dash.")).not.toBeInTheDocument();

    const opener = await within(planner).findByRole("button", { name: "New reply 1 from Planner" });
    const releaseReads = page.holdAgentStateReads();
    // The reads that follow the write wait, so what the row sees is what the page stored of
    // the write's own answer, not what a later read brought.
    await user.click(opener);
    await expect(within(planner).findByText("At /dash.")).resolves.toBeTruthy();
    await waitFor(() =>
      expect(page.putAgentState).toHaveBeenCalledWith(
        "planner-session",
        { read_through: "2026-09-14T01:05:00Z" },
        markAttempt
      )
    );
    await waitFor(() =>
      expect(within(planner).queryByRole("button", { name: /unread/ })).not.toBeInTheDocument()
    );
    expect(screen.queryByRole("link", { name: /^New repl/ })).not.toBeInTheDocument();
    await releaseReads();
    expect(screen.queryByRole("link", { name: /^New repl/ })).not.toBeInTheDocument();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The New replies pill only opens its row, so it is held while the row is open (`heldPress`),
// where a press of it does nothing: it keeps the focus, the row stays open, and no second read
// mark is written. The pill goes once the opened conversation has stored its read mark, which is
// out here for as long as a server slower than a frame keeps it.
test("the New replies pill is held while its row is open, and a press on it then changes nothing", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    agentState: { "planner-session": { unread_replies: 1 } },
    messages: [
      exchange("m1", "Where is the dashboard?", "2026-09-14T01:00:00Z", {
        body: "At /dash.",
        createdAt: "2026-09-14T01:05:00Z",
      }),
    ],
  });
  const stored = page.putAgentState.getMockImplementation();
  const mark = Promise.withResolvers<void>();
  page.putAgentState.mockImplementation(async (session, input, bounds) => {
    await mark.promise;
    if (stored === undefined) throw new Error("the agent-state write has no answer");
    return stored(session, input, bounds);
  });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    const toggle = planner.querySelector("[data-agent-toggle]");
    const pill = await within(planner).findByRole("button", { name: "New reply 1 from Planner" });
    expect(pill).not.toHaveAttribute("aria-disabled");
    act(() => pill.focus());
    await user.keyboard("{Enter}");
    await expect(within(planner).findByText("At /dash.")).resolves.toBeTruthy();
    await waitFor(() => expect(page.putAgentState).toHaveBeenCalledTimes(1));
    expect(toggle).toHaveAttribute("aria-expanded", "true");
    expect(pill).toHaveAttribute("aria-disabled", "true");

    // Pressed again while the row is open, it keeps the focus and the row stays as it is.
    await user.keyboard("{Enter}");
    expect(pill).toHaveFocus();
    expect(toggle).toHaveAttribute("aria-expanded", "true");
    expect(within(planner).getByText("At /dash.")).toBeTruthy();
    expect(page.putAgentState).toHaveBeenCalledTimes(1);

    await act(async () => {
      mark.resolve();
      await mark.promise;
    });
    await waitFor(() => expect(pill).not.toBeInTheDocument());
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The count sums every session that answered the viewer, and a session often answers and then
// exits. A reply from a session no longer in the live list still has a row, whose name links to
// its live view where the reply is read, so the badge is always one the viewer can clear.
test("a reply from a session that has ended keeps a row that opens its conversation", async () => {
  const ended = "01a0e52e-0000-7000-8000-00000000abcd";
  const page = renderAgents({
    agentState: { [ended]: { unread_replies: 1 } },
    listedAgents: [],
  });

  try {
    await expect(screen.findByRole("link", { name: "New reply 1" })).resolves.toBeTruthy();
    const region = await screen.findByRole("region", { name: "Replied, no longer connected" });
    const open = within(region).getByRole("link", { name: "session:01a0e52e…" });
    expect(open).toHaveAttribute("href", `/agents/${ended}/live`);
    // The registry answered without it: not running.
    expect(within(region).getByRole("img", { name: "Not running" })).toBeTruthy();
    expect(within(region).getByText("New reply 1")).toBeTruthy();
    expect(screen.getByLabelText("Agents empty state")).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// Opening a row marks the conversation read through its newest reply, and a read mark covers
// every older reply too. So each exchange holding an unread reply is shown when the row opens,
// not folded behind "Show N older" where the viewer would never see what was just marked read.
test("opening a row shows an older exchange's unread follow-up instead of folding it", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    agentState: { "planner-session": { unread_replies: 1 } },
    messages: [
      exchange("m3", "Third question", "2026-09-14T03:00:00Z"),
      exchange("m2", "Second question", "2026-09-14T02:00:00Z"),
      // The server's flag, not the timestamps, is what the row renders: this exchange's reply is
      // the oldest one on screen and still the unread one.
      exchange("m1", "First question", "2026-09-14T01:00:00Z", {
        body: "First answer, followed up",
        createdAt: "2026-09-14T00:30:00Z",
        unread: true,
      }),
    ],
  });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await user.click(
      await within(planner).findByRole("button", { name: "New reply 1 from Planner" })
    );
    await expect(within(planner).findByText("First answer, followed up")).resolves.toBeTruthy();
    expect(within(planner).getByText("Third question")).toBeTruthy();
    expect(within(planner).queryByText("Second question")).not.toBeInTheDocument();
    expect(within(planner).getByRole("button", { name: "Show 1 older" })).toBeTruthy();
    await waitFor(() =>
      expect(page.putAgentState).toHaveBeenCalledWith(
        "planner-session",
        { read_through: "2026-09-14T00:30:00Z" },
        markAttempt
      )
    );
    await waitFor(() =>
      expect(within(planner).queryByRole("button", { name: /unread/ })).not.toBeInTheDocument()
    );
    // Read now, and still on screen: marking it read does not fold it away again.
    expect(within(planner).getByText("First answer, followed up")).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The server decides which conversations hold an unread reply; the row renders that verdict and
// derives nothing from timestamps. This fixture disagrees with the clock in both directions: the
// flagged exchange's reply is older than the read mark, and the unflagged one's is newer. Both
// directions are load-bearing - a fixture that disagreed one way only would still pass against a
// client that re-derived the rule from read_through and cleared_before.
test("Agents shows the exchanges the server flags unread, whatever their timestamps say", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    agentState: {
      "planner-session": { read_through: "2026-09-14T03:00:00Z", unread_replies: 1 },
    },
    messages: [
      exchange("m3", "Newest question", "2026-09-14T05:00:00Z"),
      exchange("m2", "Answered after the mark", "2026-09-14T02:00:00Z", {
        body: "Reply the server calls read",
        createdAt: "2026-09-14T04:00:00Z",
      }),
      exchange("m1", "Answered before the mark", "2026-09-14T01:00:00Z", {
        body: "Reply the server calls unread",
        createdAt: "2026-09-14T01:30:00Z",
        unread: true,
      }),
    ],
  });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    await expect(within(planner).findByText("Reply the server calls unread")).resolves.toBeTruthy();
    expect(within(planner).queryByText("Reply the server calls read")).not.toBeInTheDocument();
    expect(within(planner).getByRole("button", { name: "Show 1 older" })).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("Agents renders no fold for a single exchange", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    messages: [exchange("m1", "Only question", "2026-09-14T01:00:00Z")],
  });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    await expect(within(planner).findByText("Only question")).resolves.toBeTruthy();
    expect(within(planner).queryByRole("button", { name: /older$/ })).not.toBeInTheDocument();
    expect(within(planner).getByRole("button", { name: "Clear conversation" })).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("Agents Clear hides every exchange up to now for this viewer and persists the cutoff", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    messages: [
      exchange("m2", "Second question", "2026-09-14T02:00:00Z"),
      exchange("m1", "First question", "2026-09-14T01:00:00Z"),
    ],
  });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    await expect(within(planner).findByText("Second question")).resolves.toBeTruthy();
    const releaseReads = page.holdAgentStateReads();
    // The reads that follow the write wait, so what the row sees is what the page stored of
    // the write's own answer, not what a later read brought.
    await user.click(within(planner).getByRole("button", { name: "Clear conversation" }));
    // The cutoff is the newest visible message's own timestamp, so the Clear hides exactly what
    // was on screen whatever the browser clock says.
    await waitFor(() =>
      expect(page.putAgentState).toHaveBeenCalledWith(
        "planner-session",
        { cleared_before: "2026-09-14T02:00:00Z" },
        keyedAttempt
      )
    );

    await waitFor(() =>
      expect(
        within(planner).queryByRole("list", { name: "Conversation with Planner" })
      ).not.toBeInTheDocument()
    );
    expect(within(planner).queryByText("Second question")).not.toBeInTheDocument();
    expect(
      within(planner).queryByRole("button", { name: "Clear conversation" })
    ).not.toBeInTheDocument();
    const cleared = within(planner).getByText(/^Cleared/);
    expect(cleared.querySelector("time")?.getAttribute("datetime")).toBe("2026-09-14T02:00:00Z");
    await releaseReads();
    const showAnyway = within(planner).getByRole("button", { name: "Show anyway" });

    // Looking back does not touch the cutoff; the whole history is there, folded as usual.
    await user.click(showAnyway);
    const conversation = within(planner).getByRole("list", { name: "Conversation with Planner" });
    await expect(within(conversation).findByText("Second question")).resolves.toBeTruthy();
    expect(within(planner).getByRole("button", { name: "Show 1 older" })).toBeTruthy();
    expect(page.putAgentState).toHaveBeenCalledTimes(1);
    await user.click(within(planner).getByRole("button", { name: "Hide again" }));
    expect(within(planner).queryByText("Second question")).not.toBeInTheDocument();
    // The composer stays: a Clear is about reading, not sending.
    expect(within(planner).getByRole("textbox", { name: "Comment" })).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// Clear conversation is held while its write is out, by `aria-disabled`, never `disabled`
// (`pressHeld`): the pressed Clear keeps the focus through the write, and a second press, by key
// or by pointer, sends nothing.
test("Clear conversation, held while its write is out, keeps the focus, and a second press sends nothing", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    messages: [exchange("m1", "Only question", "2026-09-14T01:00:00Z")],
  });
  const stored = page.putAgentState.getMockImplementation();
  // The write's answer, held until the case gives it inside `act`.
  const answer = Promise.withResolvers<void>();
  page.putAgentState.mockImplementation(async (session, input, bounds) => {
    await answer.promise;
    if (stored === undefined) throw new Error("the agent-state write has no answer");
    return stored(session, input, bounds);
  });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    const clear = await within(planner).findByRole("button", { name: "Clear conversation" });
    await pressHeld(user, clear, {
      name: "Clear conversation",
      sent: () => page.putAgentState.mock.calls.length,
    });
  } finally {
    await act(async () => {
      answer.resolve();
      await answer.promise;
    });
    page.view.unmount();
    page.restore();
  }
});

test("Agents keeps exchanges with activity after the persisted cutoff and hides the rest", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    agentState: {
      // The viewer has read through the late answer, so nothing is unread and the fold is the
      // Clear's alone.
      "planner-session": {
        cleared_before: "2026-09-14T12:00:00Z",
        read_through: "2026-09-14T13:00:00Z",
        unread_replies: 0,
      },
    },
    messages: [
      exchange("m3", "New question", "2026-09-15T00:00:00Z"),
      // Asked before the Clear, answered after it: the answer is fresh, so the exchange shows.
      exchange("m2", "Pending question", "2026-09-14T02:00:00Z", {
        body: "Late answer",
        createdAt: "2026-09-14T13:00:00Z",
      }),
      exchange("m1", "Old question", "2026-09-14T01:00:00Z", {
        body: "Old answer",
        createdAt: "2026-09-14T01:01:00Z",
      }),
    ],
  });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    const conversation = await within(planner).findByRole("list", {
      name: "Conversation with Planner",
    });
    await expect(within(conversation).findByText("New question")).resolves.toBeTruthy();
    expect(within(planner).queryByText("Old question")).not.toBeInTheDocument();
    expect(within(planner).getByText(/^Cleared/)).toBeTruthy();
    // The fold counts only what the viewer has not cleared.
    await user.click(within(planner).getByRole("button", { name: "Show 1 older" }));
    await expect(within(conversation).findByText("Late answer")).resolves.toBeTruthy();
    expect(within(planner).queryByText("Old question")).not.toBeInTheDocument();

    await user.click(within(planner).getByRole("button", { name: "Show anyway" }));
    await expect(within(conversation).findByText("Old question")).resolves.toBeTruthy();
    expect(page.putAgentState).not.toHaveBeenCalled();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The cutoff and the answers carry microseconds: an answer 44 µs after the Clear, in the same
// millisecond, is news and stays, and the answer at the Clear itself is cleared.
test("an exchange answered within the Clear's millisecond but after it stays visible", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    agentState: {
      "planner-session": {
        cleared_before: "2026-09-14T03:00:00.123456Z",
        read_through: "2026-09-14T03:00:00.1235Z",
        unread_replies: 0,
      },
    },
    messages: [
      exchange("m2", "Pending question", "2026-09-14T02:00:00Z", {
        body: "Answer after the Clear",
        createdAt: "2026-09-14T03:00:00.1235Z",
      }),
      exchange("m1", "Cleared question", "2026-09-14T01:00:00Z", {
        body: "Answer at the Clear",
        createdAt: "2026-09-14T03:00:00.123456Z",
      }),
    ],
  });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    const conversation = await within(planner).findByRole("list", {
      name: "Conversation with Planner",
    });
    await expect(within(conversation).findByText("Answer after the Clear")).resolves.toBeTruthy();
    expect(within(planner).queryByText("Cleared question")).not.toBeInTheDocument();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A session that takes Aside alone: a reply into an exchange whose last attempt was a
// Send it refused goes as an Aside, not as a BTW it refuses too.
test("a reply to an Aside-only agent after a refused Send goes as an Aside", async () => {
  const user = userEvent.setup();
  const root = message("Can this ship?", {
    deliveries: [
      {
        ...messageDeliveryFields(),
        attempt: 1,
        created_at: recentAttemptAt,
        delivery: "steer",
        envelope_id: null,
        error: "session reviewer-session () does not advertise steer",
        message_id: "message-1",
        reply_id: null,
        session_id: "reviewer-session",
        state: "failed",
      },
    ],
    target: "session:reviewer-session",
  });
  const page = renderAgents({ messages: [{ message: root, replies: [] }] });

  try {
    const reviewer = card(await screen.findByRole("region", { name: "Agents" }), "Reviewer");
    await expand(user, reviewer, "Reviewer");
    await within(reviewer).findByText("Can this ship?");
    await user.click(within(reviewer).getByRole("button", { name: "Reply" }));
    const comment = within(reviewer).getByRole("textbox", { name: "Comment" });
    await type(user, comment, "Can this ship now?");
    // The composer's own form submit, which user-event has no form for.
    fireEvent.submit(within(reviewer).getByRole("form", { name: "Comment composer" }));
    await waitFor(() =>
      expect(page.createAgentMessage).toHaveBeenCalledWith(
        "reviewer-session",
        {
          body: "Can this ship now?",
          delivery: "aside",
          in_reply_to: "message-1",
        },
        keyedAttempt,
        undefined
      )
    );
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("Agents replies to an issue-less exchange through the agent route, threaded under the answer", async () => {
  const user = userEvent.setup();
  const root = message("Can this ship?", {
    deliveries: [
      {
        ...messageDeliveryFields(),
        attempt: 1,
        created_at: recentAttemptAt,
        delivery: "btw",
        envelope_id: "envelope-1",
        error: null,
        message_id: "message-1",
        reply_id: "message-2",
        session_id: "planner-session",
        state: "sent",
      },
    ],
  });
  const page = renderAgents({
    messages: [
      {
        message: root,
        replies: [
          message("Yes, it can.", {
            author: { id: "planner-session", kind: "session" },
            id: "message-2",
            in_reply_to: root.id,
          }),
        ],
      },
    ],
  });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    const conversation = await within(planner).findByRole("list", {
      name: "Conversation with Planner",
    });
    const replies = await within(conversation).findByRole("list", { name: "Replies" });
    // The reply is Markdown (`MarkdownBody`), empty until the lazy Markdown engine loads.
    const answer = (await within(replies).findByText("Yes, it can.")).closest("li");
    if (answer === null) throw new Error("answer turn missing");
    expect(within(planner).getByRole("button", { name: pickNamed("Choose issue") })).toBeTruthy();

    await user.click(within(answer).getByRole("button", { name: "Reply" }));
    const composer = within(planner).getByRole("form", { name: "Comment composer" });
    expect(
      within(composer).getByText(wholeText("Replying to Planner — Yes, it can."))
    ).toBeTruthy();
    // A reply lives in its parent's direct-session conversation; it hides the issue picker.
    expect(
      within(planner).queryByRole("button", { name: pickNamed("Choose issue") })
    ).not.toBeInTheDocument();
    await type(user, within(planner).getByRole("textbox", { name: "Comment" }), "Ship it.");
    // The composer's own form submit, which user-event has no form for.
    fireEvent.submit(composer);
    await waitFor(() =>
      expect(page.createAgentMessage).toHaveBeenCalledWith(
        "planner-session",
        {
          body: "Ship it.",
          delivery: "btw",
          in_reply_to: "message-2",
        },
        keyedAttempt,
        undefined
      )
    );
    await waitFor(() =>
      expect(
        within(planner).queryByText(wholeText("Replying to Planner — Yes, it can."))
      ).toBeNull()
    );
    expect(within(planner).getByRole("button", { name: pickNamed("Choose issue") })).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A reply turn quotes the message it answers, which the exchange's read carries with its tree:
// the quote draws that tree (`excerptTree`) rather than a parse of the parent's markdown. The tree
// reads differently from the markdown beside it, so a quote drawn from a parse would read
// `— Can this ship?`.
test("a reply turn on the Agents page quotes its parent from the tree the exchange read carries", async () => {
  const user = userEvent.setup();
  await warmMarkdownRenderer();
  const root = message("Can **this** ship?");
  const page = renderAgents({
    messages: [
      {
        message: { ...root, body_tree: displayTree("Can **this** ship today?") },
        replies: [
          message("Yes, it can.", {
            author: { id: "planner-session", kind: "session" },
            id: "message-2",
            in_reply_to: root.id,
          }),
        ],
      },
    ],
  });
  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    const conversation = await within(planner).findByRole("list", {
      name: "Conversation with Planner",
    });
    const replies = await within(conversation).findByRole("list", { name: "Replies" });
    const answer = within(replies).getByText("Yes, it can.").closest("li");
    if (answer === null) throw new Error("answer turn missing");
    await waitFor(() => expect(answer).toHaveTextContent("— Can this ship today?"));
    expect(within(answer).getByText("this").tagName).toBe("STRONG");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The server's times carry microseconds, and `Date.parse` keeps milliseconds: it reads
// `…00.123456Z` and `…00.1235Z` as one time. The read mark and the Clear cutoff still name the
// newer, or a reply 44 µs after the mark would stay unread and a Clear would stop short of it.
test("Agents marks read and clears through the newest reply even within one millisecond", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    agentState: { "planner-session": { unread_replies: 1 } },
    messages: [
      exchange("m2", "Second question", "2026-09-14T02:00:00Z", {
        body: "Second answer",
        createdAt: "2026-09-14T03:00:00.123456Z",
      }),
      exchange("m1", "First question", "2026-09-14T01:00:00Z", {
        body: "First answer",
        createdAt: "2026-09-14T03:00:00.1235Z",
        unread: true,
      }),
    ],
  });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await user.click(
      await within(planner).findByRole("button", { name: "New reply 1 from Planner" })
    );
    await expect(within(planner).findByText("First answer")).resolves.toBeTruthy();
    await waitFor(() =>
      expect(page.putAgentState).toHaveBeenCalledWith(
        "planner-session",
        { read_through: "2026-09-14T03:00:00.1235Z" },
        markAttempt
      )
    );

    await user.click(within(planner).getByRole("button", { name: "Clear conversation" }));
    await waitFor(() =>
      expect(page.putAgentState).toHaveBeenCalledWith(
        "planner-session",
        { cleared_before: "2026-09-14T03:00:00.1235Z" },
        keyedAttempt
      )
    );
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("a reply inherits the mode of the exchange's newest attempt even within one millisecond", async () => {
  const user = userEvent.setup();
  const attempt = (
    delivery: MessageDeliveryMode,
    createdAt: string,
    number: number
  ): MessageDelivery => ({
    ...messageDeliveryFields(),
    attempt: number,
    created_at: createdAt,
    delivery,
    envelope_id: `envelope-${number}`,
    error: null,
    message_id: "message-1",
    reply_id: "message-2",
    session_id: "planner-session",
    state: "sent",
  });
  const root = message("Can this ship?", {
    // The newer attempt is listed first, so an order to the millisecond keeps the older's mode.
    deliveries: [
      attempt("btw", "2026-09-14T00:00:01.1235Z", 2),
      attempt("aside", "2026-09-14T00:00:01.123456Z", 1),
    ],
  });
  const page = renderAgents({
    messages: [
      {
        message: root,
        replies: [
          message("Yes, it can.", {
            author: { id: "planner-session", kind: "session" },
            id: "message-2",
            in_reply_to: root.id,
          }),
        ],
      },
    ],
  });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    const conversation = await within(planner).findByRole("list", {
      name: "Conversation with Planner",
    });
    const replies = await within(conversation).findByRole("list", { name: "Replies" });
    // The reply is Markdown (`MarkdownBody`), empty until the lazy Markdown engine loads.
    const answer = (await within(replies).findByText("Yes, it can.")).closest("li");
    if (answer === null) throw new Error("answer turn missing");
    await user.click(within(answer).getByRole("button", { name: "Reply" }));
    await type(user, within(planner).getByRole("textbox", { name: "Comment" }), "Ship it.");
    // The composer's own form submit, which user-event has no form for.
    fireEvent.submit(within(planner).getByRole("form", { name: "Comment composer" }));
    await waitFor(() =>
      expect(page.createAgentMessage).toHaveBeenCalledWith(
        "planner-session",
        {
          body: "Ship it.",
          delivery: "btw",
          in_reply_to: "message-2",
        },
        keyedAttempt,
        undefined
      )
    );
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("a root targeted-message retry on the Agents page checks the role's current holder after a handoff", async () => {
  const user = userEvent.setup();
  const root = message("Can this ship?", {
    target: "role:reviewer",
    deliveries: [
      {
        ...messageDeliveryFields(),
        attempt: 1,
        created_at: recentAttemptAt,
        delivery: "steer",
        envelope_id: null,
        error: "no live session old-reviewer-session",
        message_id: "message-1",
        reply_id: null,
        session_id: "old-reviewer-session",
        state: "failed",
      },
    ],
  });
  const newReviewer: Agent = {
    capabilities: ["btw"],
    dir: "/workspaces/reviewer",
    host: "review-host",
    last_activity: new Date(now - 60_000).toISOString(),
    last_seen: now - 30_000,
    machine_id: "review-host",
    open_asks: 0,
    roles: ["reviewer"],
    session_id: "new-reviewer-session",
    state: "live",
    title: "New reviewer",
  };
  const page = renderAgents({
    listedAgents: [newReviewer],
    messages: [{ message: root, replies: [] }],
  });

  try {
    const reviewerCard = card(
      await screen.findByRole("region", { name: "Agents" }),
      "New reviewer"
    );
    await expand(user, reviewerCard, "New reviewer");
    // The new holder dropped steer, so the same-mode Retry of a steer attempt is refused.
    const sendNormally = await within(reviewerCard).findByRole("button", { name: "Retry" });
    expect(sendNormally.hasAttribute("disabled")).toBe(true);
    expect(
      within(reviewerCard).getByRole("button", { name: "Use BTW instead" })
    ).not.toHaveAttribute("disabled");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("a reply's targeted-message retry on the Agents page checks the thread's current role holder after a handoff", async () => {
  const user = userEvent.setup();
  const root = message("Can this ship?", {
    target: "role:reviewer",
    deliveries: [
      {
        ...messageDeliveryFields(),
        attempt: 1,
        created_at: recentAttemptAt,
        delivery: "steer",
        envelope_id: "envelope-1",
        error: null,
        message_id: "message-1",
        reply_id: null,
        session_id: "old-reviewer-session",
        state: "sent",
      },
    ],
  });
  // A session answer marks the root "answered," suppressing its own retry row so only the
  // reply's retry row is under test below.
  const sessionAnswer = message("Looking into it.", {
    author: { id: "old-reviewer-session", kind: "session" },
    id: "message-2",
    in_reply_to: root.id,
  });
  const userReply = message("Any update?", {
    author: { id: "alice", kind: "user" },
    deliveries: [
      {
        ...messageDeliveryFields(),
        attempt: 1,
        created_at: recentAttemptAt,
        delivery: "steer",
        envelope_id: null,
        error: "no live session old-reviewer-session",
        message_id: "message-3",
        reply_id: null,
        session_id: "old-reviewer-session",
        state: "failed",
      },
    ],
    id: "message-3",
    in_reply_to: root.id,
  });
  const newReviewer: Agent = {
    capabilities: ["btw"],
    dir: "/workspaces/reviewer",
    host: "review-host",
    last_activity: new Date(now - 60_000).toISOString(),
    last_seen: now - 30_000,
    machine_id: "review-host",
    open_asks: 0,
    roles: ["reviewer"],
    session_id: "new-reviewer-session",
    state: "live",
    title: "New reviewer",
  };
  const page = renderAgents({
    listedAgents: [newReviewer],
    messages: [{ message: root, replies: [sessionAnswer, userReply] }],
  });

  try {
    const reviewerCard = card(
      await screen.findByRole("region", { name: "Agents" }),
      "New reviewer"
    );
    await expand(user, reviewerCard, "New reviewer");
    // The new holder dropped steer, so the same-mode Retry of a steer attempt is refused.
    const sendNormally = await within(reviewerCard).findByRole("button", { name: "Retry" });
    expect(sendNormally.hasAttribute("disabled")).toBe(true);
    expect(
      within(reviewerCard).getByRole("button", { name: "Use BTW instead" })
    ).not.toHaveAttribute("disabled");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("a broadcast leaves out a selected agent that does not advertise the chosen mode", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
    );
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Reviewer for broadcast" })
    );
    const broadcast = within(region).getByRole("region", { name: "Broadcast" });
    // The Reviewer advertises `aside` only, so BTW reaches the Planner alone.
    const mode = within(broadcast).getByRole("button", { name: pickNamed("Delivery mode") });
    await pickIn(user, () => mode, "BTW");
    const excludedLine = within(broadcast).getByText(
      wholeText(
        "Excluded: Reviewer (does not advertise BTW). Nothing is sent to them, and no other mode is substituted."
      )
    );
    // The excluded agent is drawn by `AgentName`: its live link, inside the line.
    expect(within(excludedLine).getByRole("link", { name: "Reviewer" })).toHaveAttribute(
      "href",
      "/agents/reviewer-session/live"
    );
    const body = within(broadcast).getByRole("textbox", { name: "Broadcast message" });
    await type(user, body, "Stand down and report status.");
    await user.click(within(broadcast).getByRole("button", { name: "Send to 1" }));
    await waitFor(() =>
      expect(page.createBroadcast).toHaveBeenCalledWith(
        {
          body: "Stand down and report status.",
          delivery: "btw",
          session_ids: ["planner-session"],
        },
        keyedAttempt
      )
    );
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("a broadcast whose selection holds an Aside-only session goes as an Aside until the sender picks a mode, and says so", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
    );
    let broadcast = within(region).getByRole("region", { name: "Broadcast" });
    const mode = () => within(broadcast).getByRole("button", { name: pickNamed("Delivery mode") });
    // The Planner takes BTW: the broadcast's usual default, named by nothing.
    expect(mode()).toHaveAccessibleName("Delivery mode BTW");
    expect(within(broadcast).queryByText(/Sending as Aside/)).not.toBeInTheDocument();
    // The Reviewer advertises `aside` only, so the selection's mode becomes Aside and reaches both.
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Reviewer for broadcast" })
    );
    broadcast = within(region).getByRole("region", { name: "Broadcast" });
    expect(mode()).toHaveAccessibleName("Delivery mode Aside");
    const asideLine = within(broadcast).getByText(
      wholeText("Sending as Aside: Reviewer does not advertise BTW.")
    );
    expect(within(asideLine).getByRole("link", { name: "Reviewer" })).toHaveAttribute(
      "href",
      "/agents/reviewer-session/live"
    );
    expect(within(broadcast).queryByText(/Excluded:/)).not.toBeInTheDocument();
    const body = within(broadcast).getByRole("textbox", { name: "Broadcast message" });
    await type(user, body, "Report status.");
    await user.click(within(broadcast).getByRole("button", { name: "Send to 2" }));
    await waitFor(() =>
      expect(page.createBroadcast).toHaveBeenCalledWith(
        {
          body: "Report status.",
          delivery: "aside",
          session_ids: ["planner-session", "reviewer-session"],
        },
        keyedAttempt
      )
    );
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("a broadcast composer labels a mode-mismatched recipient", () => {
  const [, reviewer] = agents;
  const composer = broadcastPlan(new Set([reviewer.session_id]), currentList([reviewer]), "btw");

  // `MODE_LABELS` (`features/conversation/delivery.ts`) names the mode in this composer-facing
  // label; the server's stored diagnostic keeps the wire name.
  expect(composer.excluded[0]?.reason).toBe("does not advertise BTW");
});

test("a mode both recipients advertise takes the excluded one back in", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
    );
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Reviewer for broadcast" })
    );
    const broadcast = within(region).getByRole("region", { name: "Broadcast" });
    const mode = within(broadcast).getByRole("button", { name: pickNamed("Delivery mode") });
    // The selection's own mode is Aside, which both take, so BTW is picked first: the Reviewer
    // advertises Aside alone, and BTW leaves it out.
    await pickIn(user, () => mode, "BTW");
    expect(within(broadcast).getByRole("button", { name: "Send to 1" })).toBeTruthy();
    expect(within(broadcast).queryByText(/Excluded:/)).toBeInTheDocument();
    await pickIn(user, () => mode, "Aside");
    expect(within(broadcast).queryByText(/Excluded:/)).not.toBeInTheDocument();
    expect(within(broadcast).getByRole("button", { name: "Send to 2" })).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// R3: every list of options a reader picks from holds a text box that narrows the options. The
// broadcast composer's Delivery mode is the shared list's single pick of the modes: pressed, it
// opens with one text box, a typed word leaves the modes it matches, and Enter on the one left
// sends the broadcast in that mode.
test("the broadcast's Delivery mode list opens with a text box, a typed word narrows the modes, and a pick sends in that mode", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
    );
    const broadcast = within(within(region).getByRole("region", { name: "Broadcast" }));
    const mode = broadcast.getByRole("button", { name: pickNamed("Delivery mode") });
    expect(mode).toHaveAccessibleName("Delivery mode BTW");
    const boxes = textBoxes().length;
    await user.click(mode);
    const panel = panelOf(mode);
    expect(textBoxes().length).toBe(boxes + 1);
    expect(within(panel).getByRole("combobox", { name: "Search delivery modes" })).toHaveFocus();
    expect(rows(panel)).toEqual(["Aside", "✓BTW", "Send"]);
    await user.keyboard("asi");
    expect(rows(panel)).toEqual(["Aside"]);
    await user.keyboard("{Enter}");
    expect(mode).toHaveAccessibleName("Delivery mode Aside");
    expect(mode).toHaveFocus();
    await type(user, broadcast.getByRole("textbox", { name: "Broadcast message" }), "Report.");
    await user.click(broadcast.getByRole("button", { name: "Send to 1" }));
    await waitFor(() =>
      expect(page.createBroadcast).toHaveBeenCalledWith(
        { body: "Report.", delivery: "aside", session_ids: ["planner-session"] },
        keyedAttempt
      )
    );
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A `<select>` set to the value it holds fires no change when that value is picked again. The
// list opens on the mode the broadcast shows, so Enter at once picks that mode. A mode the
// selection takes stays unpicked by it: the composer still says why it sends as an Aside, and the
// mode still follows the selection.
test("a pick of the mode the broadcast shows leaves the selection's own mode unpicked", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const broadcast = () => within(region).getByRole("region", { name: "Broadcast" });
    const mode = () =>
      within(broadcast()).getByRole("button", { name: pickNamed("Delivery mode") });
    // The Reviewer takes Aside alone, so the selection's own mode is Aside.
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Reviewer for broadcast" })
    );
    expect(mode()).toHaveAccessibleName("Delivery mode Aside");
    await user.click(mode());
    await user.keyboard("{Enter}");
    expect(screen.queryByRole("listbox")).not.toBeInTheDocument();
    expect(mode()).toHaveAccessibleName("Delivery mode Aside");
    expect(
      within(broadcast()).getByText(wholeText("Sending as Aside: Reviewer does not advertise BTW."))
    ).toBeTruthy();
    // With only the Planner, which takes BTW, the selection's mode is BTW again.
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
    );
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Reviewer for broadcast" })
    );
    expect(mode()).toHaveAccessibleName("Delivery mode BTW");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The same pick leaves a restored broadcast as Dispatch refused it. The Reviewer took no BTW when
// the send was refused and takes it now, so the composer's own plan would reach it; the refused
// request does not name it, and Send re-sends that request word for word.
test("a pick of the mode a restored broadcast shows leaves it to be re-sent as refused", async () => {
  const user = userEvent.setup();
  const [planner, reviewer] = agents;
  const page = renderAgents();
  page.createBroadcast.mockImplementationOnce(refuseBroadcast);

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const composer = () => within(region).getByRole("region", { name: "Broadcast" });
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
    );
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Reviewer for broadcast" })
    );
    await pickIn(
      user,
      () => within(composer()).getByRole("button", { name: pickNamed("Delivery mode") }),
      "BTW"
    );
    await type(
      user,
      within(composer()).getByRole("textbox", { name: "Broadcast message" }),
      "Still here?"
    );
    await user.click(within(composer()).getByRole("button", { name: "Send to 1" }));
    await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(1));
    const first = posted(page, 0);

    page.listAgents.mockResolvedValue([planner, { ...reviewer, capabilities: ["aside", "btw"] }]);
    await refetchAgents(page.queryClient);
    const sends = await screen.findByRole("region", { name: "Sends" });
    await within(sends).findByText(`Could not send to 1 agent: ${BROADCAST_REFUSED}`);
    await user.click(within(sends).getByRole("button", { name: "Restore draft" }));
    // Send emptied the composer, and Restore draft drew it again with a trigger of its own.
    const mode = within(composer()).getByRole("button", { name: pickNamed("Delivery mode") });
    expect(mode).toHaveAccessibleName("Delivery mode BTW");
    await user.click(mode);
    await user.keyboard("{Enter}");
    expect(screen.queryByRole("listbox")).not.toBeInTheDocument();
    expect(within(composer()).getByRole("heading", { level: 2 }).textContent).toBe(
      "Broadcast to 1 of 2 selected"
    );
    await user.click(within(composer()).getByRole("button", { name: "Send to 1" }));
    await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(2));
    expect(posted(page, 1)).toEqual(first);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("Restore draft refuses, and says why on screen, while the composer holds a message or a selection started since the refused send", async () => {
  const user = userEvent.setup();
  const page = renderAgents();
  page.createBroadcast.mockImplementationOnce(refuseBroadcast);
  const reason =
    "Restore draft would replace the broadcast you have started. Send it, or clear its message and selection, first.";

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = within(region).getByRole("checkbox", { name: "Select Planner for broadcast" });
    const message = () =>
      within(within(region).getByRole("region", { name: "Broadcast" })).getByRole("textbox", {
        name: "Broadcast message",
      });
    await user.click(planner);
    await type(user, message(), "Keep this.");
    await user.click(screen.getByRole("button", { name: "Send to 1" }));
    const sends = await screen.findByRole("region", { name: "Sends" });
    await within(sends).findByText(`Could not send to 1 agent: ${BROADCAST_REFUSED}`);
    const restore = within(sends).getByRole("button", { name: "Restore draft" });
    expect(restore.getAttribute("aria-disabled")).toBeNull();

    // A message started since the press: Restore draft would overwrite it, so it refuses, and the
    // line under its row, which it is described by, says why.
    await user.click(planner);
    await type(user, message(), "Started since.");
    expect(restore).toHaveAttribute("aria-disabled", "true");
    expect(restore).toHaveAttribute("title", reason);
    const describedBy = restore.getAttribute("aria-describedby") ?? "";
    expect(document.getElementById(describedBy)?.textContent).toBe(reason);
    expect(within(sends).getByText(reason)).toBeTruthy();
    await user.click(restore);
    expect(message()).toHaveProperty("value", "Started since.");
    expect(within(sends).getByText(/^Could not send to 1 agent/)).toBeTruthy();

    // An empty message with agents ticked since is a broadcast begun too: Restore draft would
    // replace the selection, so it still refuses.
    await user.clear(message());
    expect(restore).toHaveAttribute("aria-disabled", "true");
    await user.click(restore);
    expect(planner).toHaveProperty("checked", true);
    expect(message()).toHaveProperty("value", "");

    // With nothing begun, the refused send's message and selection come back.
    await user.click(planner);
    expect(restore.getAttribute("aria-disabled")).toBeNull();
    expect(within(sends).queryByText(reason)).not.toBeInTheDocument();
    await user.click(restore);
    expect(message()).toHaveProperty("value", "Keep this.");
    expect(planner).toHaveProperty("checked", true);
    expect(screen.queryByRole("region", { name: "Sends" })).not.toBeInTheDocument();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

/** The page's `api.createBroadcast` spy, as far as reading back what it was handed. */
interface BroadcastSpy {
  readonly createBroadcast: {
    readonly mock: { readonly calls: readonly Parameters<typeof api.createBroadcast>[] };
  };
}

/** The i-th request the page handed `api.createBroadcast`. */
function posted(page: BroadcastSpy, index: number): CreateBroadcastInput {
  const call = page.createBroadcast.mock.calls[index];
  if (call === undefined) throw new Error(`no broadcast request ${index}`);
  return call[0];
}

/** The key the i-th broadcast request went under (`Idempotency-Key`). */
function postedKey(page: BroadcastSpy, index: number): string {
  const call = page.createBroadcast.mock.calls[index];
  if (call === undefined) throw new Error(`no broadcast request ${index}`);
  return call[1].key;
}

// LEGION-446. A refused send's row is the only copy of its message, and Restore draft is how the
// human sends it again. Until something is edited the request goes out word for word; Dispatch
// refused it, so it goes under a key of its own, since Dispatch would answer the refused key with
// its stored refusal. The first edit makes it a new composition, under a new key too.
test("Restore draft re-sends the refused request word for word, and the first edit drops it for a new send", async () => {
  const user = userEvent.setup();
  const page = renderAgents();
  page.createBroadcast
    .mockImplementationOnce(refuseBroadcast)
    .mockImplementationOnce(refuseBroadcast);

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const message = () =>
      within(within(region).getByRole("region", { name: "Broadcast" })).getByRole("textbox", {
        name: "Broadcast message",
      });
    const restoreDraft = async (failures: number) => {
      const sends = await screen.findByRole("region", { name: "Sends" });
      await waitFor(() =>
        expect(
          within(sends).getAllByText(`Could not send to 1 agent: ${BROADCAST_REFUSED}`)
        ).toHaveLength(failures)
      );
      await user.click(within(sends).getByRole("button", { name: "Restore draft" }));
    };
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
    );
    await type(user, message(), "Keep this.");
    await user.click(screen.getByRole("button", { name: "Send to 1" }));
    await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(1));
    const first = posted(page, 0);
    const firstKey = postedKey(page, 0);
    expect(firstKey).not.toBe("");

    await restoreDraft(1);
    await user.click(screen.getByRole("button", { name: "Send to 1" }));
    await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(2));
    expect(posted(page, 1)).toEqual(first);
    expect(postedKey(page, 1)).not.toBe(firstKey);

    await restoreDraft(1);
    await type(user, message(), "Keep this!");
    await user.click(screen.getByRole("button", { name: "Send to 1" }));
    await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(3));
    expect(postedKey(page, 2)).not.toBe(firstKey);
    expect(postedKey(page, 2)).not.toBe(postedKey(page, 1));
    expect(posted(page, 2).body).toBe("Keep this!");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("Restore draft keeps a mode the sender did not pick unpicked, so it still follows the selection", async () => {
  const user = userEvent.setup();
  const page = renderAgents();
  page.createBroadcast.mockImplementationOnce(refuseBroadcast);

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const broadcast = () => within(region).getByRole("region", { name: "Broadcast" });
    const mode = () =>
      within(broadcast()).getByRole("button", { name: pickNamed("Delivery mode") });
    // The Reviewer takes Aside alone, so the selection's own mode is Aside.
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Reviewer for broadcast" })
    );
    const body = within(broadcast()).getByRole("textbox", { name: "Broadcast message" });
    await type(user, body, "Report status.");
    expect(mode()).toHaveAccessibleName("Delivery mode Aside");
    await user.click(screen.getByRole("button", { name: "Send to 1" }));
    const sends = await screen.findByRole("region", { name: "Sends" });
    await within(sends).findByText(`Could not send to 1 agent: ${BROADCAST_REFUSED}`);
    await user.click(within(sends).getByRole("button", { name: "Restore draft" }));

    expect(mode()).toHaveAccessibleName("Delivery mode Aside");
    expect(
      within(broadcast()).getByText(wholeText("Sending as Aside: Reviewer does not advertise BTW."))
    ).toBeTruthy();
    // Still the selection's: with only the Planner, which takes BTW, it is BTW again.
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
    );
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Reviewer for broadcast" })
    );
    expect(mode()).toHaveAccessibleName("Delivery mode BTW");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("a restored broadcast shows the mode it re-sends, even after the selection's own mode changed", async () => {
  const user = userEvent.setup();
  const [planner, reviewer] = agents;
  const page = renderAgents({ listedAgents: [planner, reviewer] });
  page.createBroadcast.mockImplementationOnce(refuseBroadcast);

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const composer = () => within(region).getByRole("region", { name: "Broadcast" });
    const mode = () => within(composer()).getByRole("button", { name: pickNamed("Delivery mode") });
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Reviewer for broadcast" })
    );
    const body = within(composer()).getByRole("textbox", { name: "Broadcast message" });
    await type(user, body, "Report status.");
    expect(mode()).toHaveAccessibleName("Delivery mode Aside");
    await user.click(within(composer()).getByRole("button", { name: "Send to 1" }));
    await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(1));

    // The Reviewer now takes BTW too, so the selection's own mode would be BTW.
    page.listAgents.mockResolvedValue([planner, { ...reviewer, capabilities: ["aside", "btw"] }]);
    await refetchAgents(page.queryClient);
    const sends = await screen.findByRole("region", { name: "Sends" });
    await within(sends).findByText(`Could not send to 1 agent: ${BROADCAST_REFUSED}`);
    await user.click(within(sends).getByRole("button", { name: "Restore draft" }));

    // Held word for word, the request shows its own mode and goes in it.
    expect(mode()).toHaveAccessibleName("Delivery mode Aside");
    await user.click(within(composer()).getByRole("button", { name: "Send to 1" }));
    await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(2));
    expect(posted(page, 1)).toEqual(posted(page, 0));
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("a selected agent that went away does not change what Restore draft re-sends, and the composer says so", async () => {
  const user = userEvent.setup();
  const [planner, reviewer] = agents;
  const listening = { ...reviewer, capabilities: ["aside", "btw"] };
  const page = renderAgents({ listedAgents: [planner, listening] });
  page.createBroadcast.mockImplementationOnce(refuseBroadcast);

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
    );
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Reviewer for broadcast" })
    );
    const composer = () => within(region).getByRole("region", { name: "Broadcast" });
    const mode = within(composer()).getByRole("button", { name: pickNamed("Delivery mode") });
    await pickIn(user, () => mode, "BTW");
    const body = within(composer()).getByRole("textbox", { name: "Broadcast message" });
    await type(user, body, "Still here?");
    await user.click(within(composer()).getByRole("button", { name: "Send to 2" }));
    await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(1));
    expect(posted(page, 0).session_ids).toEqual(["planner-session", "reviewer-session"]);

    page.listAgents.mockResolvedValue([planner]);
    await refetchAgents(page.queryClient);
    await waitFor(() =>
      expect(
        within(region).queryByRole("checkbox", { name: "Select Reviewer for broadcast" })
      ).not.toBeInTheDocument()
    );
    const sends = await screen.findByRole("region", { name: "Sends" });
    await within(sends).findByText(`Could not send to 2 agents: ${BROADCAST_REFUSED}`);
    await user.click(within(sends).getByRole("button", { name: "Restore draft" }));

    // The restored request names both, so the composer counts both; the Reviewer's chip falls
    // back to its session id, with no reason, since the request asks for it.
    expect(within(composer()).getByRole("heading", { level: 2 }).textContent).toBe(
      "Broadcast to 2 of 2 selected"
    );
    const chip = within(composer()).getByTitle("Remove session:reviewer… from this broadcast");
    expect(chip.textContent).toBe("session:reviewer… ✕");
    // The deselect button keeps the name; the agent's live link and its state sit beside it, the
    // link outside the button.
    const chipAgent = chip.closest("[data-agent-name]");
    expect(chipAgent?.getAttribute("data-agent-state")).toBe("not-running");
    const chipLive = within(chipAgent as HTMLElement).getByRole("link", {
      name: "Open live conversation with session:reviewer…",
    });
    expect(chipLive).toHaveAttribute("href", "/agents/reviewer-session/live");
    expect(chip.contains(chipLive)).toBe(false);
    await user.click(within(composer()).getByRole("button", { name: "Send to 2" }));
    await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(2));
    expect(posted(page, 1)).toEqual(posted(page, 0));
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The security review's case the other way round: an agent the refused send could not reach is
// back by the restore. The request being re-sent does not name it, so the composer says so rather
// than show it as reached; ticking it back in is an edit, which composes a new send.
test("a selected agent that came back is shown as not in the restored send, and the request stays as refused", async () => {
  const user = userEvent.setup();
  const [planner, reviewer] = agents;
  const page = renderAgents();
  page.createBroadcast
    .mockImplementationOnce(refuseBroadcast)
    .mockImplementationOnce(refuseBroadcast);
  const notInTheSend =
    "Excluded: Reviewer (not in the refused send; edit to include it). Nothing is sent to them, and no other mode is substituted.";

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const composer = () => within(region).getByRole("region", { name: "Broadcast" });
    const restoreDraft = async (failures: number) => {
      const sends = await screen.findByRole("region", { name: "Sends" });
      await waitFor(() =>
        expect(
          within(sends).getAllByText(`Could not send to 1 agent: ${BROADCAST_REFUSED}`)
        ).toHaveLength(failures)
      );
      await user.click(within(sends).getByRole("button", { name: "Restore draft" }));
    };
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
    );
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Reviewer for broadcast" })
    );
    const mode = within(composer()).getByRole("button", { name: pickNamed("Delivery mode") });
    await pickIn(user, () => mode, "BTW");
    const body = within(composer()).getByRole("textbox", { name: "Broadcast message" });
    await type(user, body, "Still here?");
    expect(
      within(composer()).getByText(
        wholeText(
          "Excluded: Reviewer (does not advertise BTW). Nothing is sent to them, and no other mode is substituted."
        )
      )
    ).toBeTruthy();
    await user.click(within(composer()).getByRole("button", { name: "Send to 1" }));
    await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(1));
    const first = posted(page, 0);
    const firstKey = postedKey(page, 0);
    expect(first.session_ids).toEqual(["planner-session"]);

    // The Reviewer now takes BTW: the live plan would reach it, the refused request does not.
    page.listAgents.mockResolvedValue([planner, { ...reviewer, capabilities: ["aside", "btw"] }]);
    await refetchAgents(page.queryClient);
    await restoreDraft(1);
    expect(within(composer()).getByRole("heading", { level: 2 }).textContent).toBe(
      "Broadcast to 1 of 2 selected"
    );
    expect(within(composer()).getByText(wholeText(notInTheSend))).toBeTruthy();
    await user.click(within(composer()).getByRole("button", { name: "Send to 1" }));
    await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(2));
    expect(posted(page, 1)).toEqual(first);

    // Taking the Reviewer out and ticking it back in is an edit: the live plan takes over, and
    // the send that follows is a new composition naming both, under a key of its own.
    await restoreDraft(1);
    await user.click(within(composer()).getByTitle("Remove Reviewer from this broadcast"));
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Reviewer for broadcast" })
    );
    expect(within(composer()).queryByText(/Excluded:/)).not.toBeInTheDocument();
    await user.click(within(composer()).getByRole("button", { name: "Send to 2" }));
    await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(3));
    expect(posted(page, 2).session_ids).toEqual(["planner-session", "reviewer-session"]);
    expect(postedKey(page, 2)).not.toBe(firstKey);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The security review's minor: only a session the live plan would include is "not in the refused
// send"; one the mode still leaves out keeps the reason the mode gives. A session gone from the
// live list is one the live plan would include - it may be stopped rather than ended, and the
// server decides - so an edit brings it back in.
test("a restored send names a selected session it leaves out by the reason an edit would keep, unless it has come back", () => {
  const [planner, reviewer] = agents;
  const restored = {
    input: {
      body: "Still here?",
      delivery: "btw",
      session_ids: ["planner-session"],
    } satisfies BroadcastRequest,
    key: "refused-key",
  };
  const composition = {
    delivery: "btw",
    draft: "Still here?",
    restored,
    selected: new Set(["planner-session", "reviewer-session"]),
    sendKey: "next-key",
  } as const;
  const reasons = (live: readonly Agent[]) =>
    composedBroadcast(composition, currentList(live)).plan.excluded.map((item) => item.reason);

  expect(reasons([planner, reviewer])).toEqual(["does not advertise BTW"]);
  expect(reasons([planner])).toEqual(["not in the refused send; edit to include it"]);
  expect(reasons([planner, { ...reviewer, capabilities: ["aside", "btw"] }])).toEqual([
    "not in the refused send; edit to include it",
  ]);
  expect(composedBroadcast(composition, currentList([planner, reviewer])).input).toBe(
    restored.input
  );
  expect(composedBroadcast(composition, currentList([planner, reviewer])).key).toBe("refused-key");
});

// Spec acceptance 3: an absence is claimed only from a current list. A selected session a list
// whose latest read failed does not hold is unknown, not gone: the plan keeps it a recipient - the
// server reads each selected id's liveness when the send arrives - and says it could not check.
test("a selected session missing from an agent list that is not current is unknown and still sent to, never excluded as gone", () => {
  const [planner, reviewer] = agents;
  const selected = new Set([planner.session_id, reviewer.session_id]);
  const refilling: BroadcastRoster = { agents: [reviewer], current: false, refilling: true };
  const failed: BroadcastRoster = { agents: [reviewer], current: false, refilling: false };

  // A current list that no longer holds the Planner still names it a recipient, and nothing to
  // check: it may be stopped rather than ended, which only the server can tell (INFRA-626).
  expect(broadcastPlan(selected, currentList([reviewer]), "aside")).toEqual({
    excluded: [],
    recipients: [planner.session_id, reviewer.session_id],
    unchecked: [],
  });
  // The same rows from a refilling list say nothing of who is absent.
  expect(broadcastPlan(selected, refilling, "aside")).toEqual({
    excluded: [],
    recipients: [planner.session_id, reviewer.session_id],
    unchecked: [
      {
        reason: `couldn't check whether it is running. ${AGENT_LIST_REFILLING}`,
        sessionID: planner.session_id,
      },
    ],
  });
  expect(broadcastPlan(selected, failed, "aside").unchecked).toEqual([
    { reason: "couldn't check whether it is running", sessionID: planner.session_id },
  ]);
  // Send counts it and does not refuse, even when it is the whole selection, and the notice names
  // it with its reason: a phone's closed composer shows one chip, cut to one line.
  expect(
    broadcastSendState(broadcastPlan(selected, refilling, "aside"), "aside", "Status?")
  ).toEqual({
    label: "Send to 2",
    notice: [
      "Not confirmed: ",
      { sessionId: planner.session_id, storedTitle: undefined },
      ` (couldn't check whether it is running. ${AGENT_LIST_REFILLING})`,
      ". It is still sent to, and the server checks it.",
    ],
    refusal: null,
    refusalOnNotice: false,
  });
  const alone = broadcastPlan(new Set([planner.session_id]), { ...refilling, agents: [] }, "btw");
  expect(broadcastSendState(alone, "btw", "Status?").label).toBe("Send to 1");
});

test("a restored send claims no absence from an agent list that is not current", () => {
  const [planner, reviewer] = agents;
  const restored = {
    input: {
      body: "Still here?",
      delivery: "btw",
      session_ids: ["planner-session"],
    } satisfies BroadcastRequest,
    key: "refused-key",
  };
  const composition = {
    delivery: "btw",
    draft: "Still here?",
    restored,
    selected: new Set([planner.session_id, reviewer.session_id]),
    sendKey: "next-key",
  } as const;

  // The unnamed Reviewer is left out because the request does not name it, not as gone; the named
  // Planner is still asked for, and unknown.
  const composed = composedBroadcast(composition, { agents: [], current: false, refilling: true });
  expect(composed.input).toBe(restored.input);
  expect(composed.plan).toEqual({
    excluded: [
      {
        agent: undefined,
        reason: "not in the refused send; edit to include it",
        sessionID: reviewer.session_id,
      },
    ],
    recipients: [planner.session_id],
    unchecked: [
      {
        reason: `couldn't check whether it is running. ${AGENT_LIST_REFILLING}`,
        sessionID: planner.session_id,
      },
    ],
  });
  // A current list says the Planner has nothing to check, and leaves the unnamed Reviewer out
  // only because the request does not name it: its absence from the list is no exclusion of its
  // own, so an edit would include it (INFRA-626).
  expect(composedBroadcast(composition, currentList([planner])).plan).toEqual({
    excluded: [
      {
        agent: undefined,
        reason: "not in the refused send; edit to include it",
        sessionID: reviewer.session_id,
      },
    ],
    recipients: [planner.session_id],
    unchecked: [],
  });
});

// Plan D12: a capability a row does not carry is an absence too, and a list that is not current
// claims none. Its rows are its last successful read, so a listed session without the mode is
// unknown - still a recipient, `unchecked` - and the server judges it at send time.
test("a selected session listed without the mode on an agent list that is not current is unchecked and still sent to, never excluded", () => {
  const [planner, reviewer] = agents;
  const selected = new Set([planner.session_id, reviewer.session_id]);
  const refilling: BroadcastRoster = { agents, current: false, refilling: true };

  // A current list says the Reviewer does not advertise BTW.
  expect(broadcastPlan(selected, currentList(agents), "btw").excluded).toEqual([
    { agent: reviewer, reason: "does not advertise BTW", sessionID: reviewer.session_id },
  ]);
  // The same rows from a refilling list say nothing of what it lacks.
  expect(broadcastPlan(selected, refilling, "btw")).toEqual({
    excluded: [],
    recipients: [planner.session_id, reviewer.session_id],
    unchecked: [
      {
        reason: `couldn't check whether it is running. ${AGENT_LIST_REFILLING}`,
        sessionID: reviewer.session_id,
      },
    ],
  });
  expect(broadcastPlan(selected, { ...refilling, refilling: false }, "btw").unchecked).toEqual([
    { reason: "couldn't check whether it is running", sessionID: reviewer.session_id },
  ]);
  expect(broadcastSendState(broadcastPlan(selected, refilling, "btw"), "btw", "Status?")).toEqual({
    label: "Send to 2",
    notice: [
      "Not confirmed: ",
      { sessionId: reviewer.session_id, storedTitle: undefined },
      ` (couldn't check whether it is running. ${AGENT_LIST_REFILLING})`,
      ". It is still sent to, and the server checks it.",
    ],
    refusal: null,
    refusalOnNotice: false,
  });

  // A restored send leaves the unnamed Reviewer out because the request does not name it, not
  // for the mode, and calls the named one it cannot vouch for unchecked.
  const restored = {
    input: {
      body: "Still here?",
      delivery: "btw",
      session_ids: [planner.session_id],
    } satisfies BroadcastRequest,
    key: "refused-key",
  };
  const composition = {
    delivery: "btw",
    draft: "Still here?",
    restored,
    selected,
    sendKey: "next-key",
  } as const;
  expect(composedBroadcast(composition, refilling).plan.excluded).toEqual([
    {
      agent: reviewer,
      reason: "not in the refused send; edit to include it",
      sessionID: reviewer.session_id,
    },
  ]);
  expect(
    composedBroadcast(
      {
        ...composition,
        restored: {
          ...restored,
          input: { ...restored.input, session_ids: [reviewer.session_id] },
        },
      },
      refilling
    ).plan.unchecked
  ).toEqual([
    {
      reason: `couldn't check whether it is running. ${AGENT_LIST_REFILLING}`,
      sessionID: reviewer.session_id,
    },
  ]);
});

test("the broadcast composer shows a selected agent missing from a refilling list as unchecked and sends to it", async () => {
  const user = userEvent.setup();
  const [, reviewer] = agents;
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
    );
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Reviewer for broadcast" })
    );
    const composer = () => within(region).getByRole("region", { name: "Broadcast" });
    const chips = () =>
      within(within(composer()).getByRole("list", { name: "Selected agents" }))
        .getAllByRole("button")
        .map((chip) => chip.textContent);

    // A current read without the Planner keeps it a recipient, named by its id with no reason:
    // it may be stopped rather than ended, which the server decides (INFRA-626).
    page.listAgents.mockResolvedValue([reviewer]);
    await refetchAgents(page.queryClient);
    await waitFor(() => expect(chips()[0]).toBe("session:planner-… ✕"));
    expect(chips()[1]).toBe("Reviewer ✕");
    expect(within(composer()).getByRole("heading", { level: 2 }).textContent).toBe(
      "Broadcast to 2 of 2 selected"
    );

    // A refilling read keeps the Reviewer's row and says nothing of the Planner's absence.
    page.listAgents.mockRejectedValue(refillingError());
    await refetchAgents(page.queryClient);
    await screen.findByTestId("agent-list-refilling");
    expect(chips()[0]).toEndWith(
      ` · couldn't check whether it is running. ${AGENT_LIST_REFILLING} ✕`
    );
    expect(chips()[0]).not.toContain("no live session");
    expect(chips()[1]).toBe("Reviewer ✕");
    const heading = within(composer()).getByRole("heading", { level: 2 });
    expect(heading.textContent).toBe("Broadcast to 2 of 2 selected");
    // A narrow screen ends the heading in an ellipsis, so its whole words are its title.
    expect(heading).toHaveAttribute("title", "Broadcast to 2 of 2 selected");
    expect(within(composer()).queryByText(/Excluded:/)).not.toBeInTheDocument();
    // The Reviewer takes Aside and not BTW, so the selection goes as an Aside, and the notice says
    // why beside the Not confirmed line. The agent's name is an element of its own inside the
    // line, so the line is read whole.
    const notice = within(composer()).getByText(/^Not confirmed:/);
    expect(notice.textContent).toContain("Sending as Aside: Reviewer");
    // Nobody is refused or left out, so the line is context, in the muted tone, not a warning.
    expect(notice.className.split(/\s+/)).toContain("text-ink-muted");
    expect(notice.className.split(/\s+/)).not.toContain("text-danger");

    const field = within(composer()).getByRole("textbox", { name: "Broadcast message" });
    await type(user, field, "Status?");
    await user.click(within(composer()).getByRole("button", { name: "Send to 2" }));
    await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(1));
    expect(posted(page, 0).session_ids).toEqual(["planner-session", "reviewer-session"]);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A phone's closed composer shows one chip, cut to one line, and a touch reader has no hover to
// read its title with. A recipient the list could not confirm is named in the notice with its
// reason, in the page's text: here one is chosen alone, so no "+N" opens the chips either.
test("the composer names a recipient the agent list could not confirm, and its reason, in its notice text", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
    );
    const composer = () => within(region).getByRole("region", { name: "Broadcast" });
    // The last read that returned a list holds no Planner, and the next one fails: the list
    // cannot vouch for it, so the chip names it by its id.
    page.listAgents.mockResolvedValue([agents[1]]);
    await refetchAgents(page.queryClient);
    page.listAgents.mockRejectedValue(refillingError());
    await refetchAgents(page.queryClient);
    await screen.findByTestId("agent-list-refilling");

    const notice = within(composer()).getByText(/^Not confirmed:/);
    expect(notice.tagName).toBe("P");
    expect(notice).not.toHaveAttribute("title");
    expect(notice.textContent).toContain("session:planner-…");
    expect(notice.textContent).toContain("couldn't check whether it is running");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// Two deliberate sends of the same words are two broadcasts: each composition carries a key of its
// own, so the server never answers the second with the first.
test("each composed send carries a key of its own, even when it says the same thing", async () => {
  const user = userEvent.setup();
  const page = renderAgents();
  // Refused, so each row stays on the strip and the page does not open a broadcast in between.
  page.createBroadcast.mockImplementation(refuseBroadcast);

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    for (const count of [1, 2, 3]) {
      await user.click(
        within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
      );
      const field = within(region).getByRole("textbox", { name: "Broadcast message" });
      await type(user, field, "Status?");
      await user.click(within(region).getByRole("button", { name: "Send to 1" }));
      await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(count));
    }
    const keys = [0, 1, 2].map((index) => postedKey(page, index));
    expect(new Set(keys).size).toBe(3);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// TanStack resumes a paused mutation only while the tab is visible (`focusManager`), so a queue
// built on a mutation `scope` would hold the second send until the reader came back to the tab;
// the queue's own line waits on nothing but the send ahead.
test("a queued broadcast goes out as soon as the one ahead is answered, with the tab hidden by then", async () => {
  const user = userEvent.setup();
  const page = renderAgents();
  const held = Promise.withResolvers<void>();
  page.createBroadcast.mockImplementationOnce(async (input) => {
    await held.promise;
    return {
      author: { id: "alice", kind: "user" },
      body: input.body,
      created_at: "2026-09-14T00:00:00Z",
      delivery: input.delivery,
      excluded: [],
      id: "broadcast-held",
      recipients: [],
    };
  });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = within(region).getByRole("checkbox", { name: "Select Planner for broadcast" });
    // Each press in a task of its own: the queue drops a second press in the same task.
    for (const body of ["First.", "Second."]) {
      await user.click(planner);
      const field = within(region).getByRole("textbox", { name: "Broadcast message" });
      await type(user, field, body);
      await user.click(within(region).getByRole("button", { name: "Send to 1" }));
      await screen.findByTitle(body);
    }
    const sends = screen.getByRole("region", { name: "Sends" });
    expect(within(sends).getByText("Queued: to 1 agent")).toBeTruthy();
    expect(page.createBroadcast).toHaveBeenCalledTimes(1);

    focusManager.setFocused(false);
    held.resolve();
    await waitFor(() => expect(page.createBroadcast).toHaveBeenCalledTimes(2));
    expect(page.createBroadcast.mock.calls.map(([input]) => input.body)).toEqual([
      "First.",
      "Second.",
    ]);
  } finally {
    // A request left unanswered would keep its send out after the test, its line waiting behind
    // it.
    held.resolve();
    focusManager.setFocused(undefined);
    page.view.unmount();
    page.restore();
  }
});

/** What a broadcast's row says once it is past its deadline and still being tried. */
const broadcastLate =
  "Still sending to 1 agent — Dispatch has not confirmed it yet. It keeps trying, and the broadcast is made once.";

/**
 * Sends `body` to the Planner from the broadcast composer, then ticks the Planner again: a
 * broadcast begun since keeps the page on the strip once this one lands.
 *
 * The two rows this serves hold the clock still and measure each retry's wait on it to the
 * millisecond from this press, and user-event waits between its own events, moving that clock by
 * a few milliseconds of its own; so this one composition is dispatched rather than acted.
 */
async function broadcastToPlanner(region: HTMLElement, body: string): Promise<void> {
  const planner = within(region).getByRole("checkbox", { name: "Select Planner for broadcast" });
  // A press that takes none of the held clock the row measures.
  fireEvent.click(planner);
  // An edit that takes none of the held clock the row measures.
  fireEvent.change(within(region).getByRole("textbox", { name: "Broadcast message" }), {
    target: { value: body },
  });
  // A press that takes none of the held clock the row measures.
  fireEvent.click(within(region).getByRole("button", { name: "Send to 1" }));
  await tick(0);
  // A press that takes none of the held clock the row measures.
  fireEvent.click(planner);
}

// W2. A broadcast goes under its key as a message to one session does, and is tried as one is: a
// failed fetch, a timeout or a 5xx is no verdict, so the same request is made again after 1 s, 2 s,
// 4 s … never more than 30 s apart, each attempt held to 15 s of silence. Past the send's 30 s
// deadline the strip says Dispatch has not confirmed it yet, and it goes on until Dispatch does.
test("a broadcast Dispatch has not confirmed is tried again under its key until it is", async () => {
  const page = renderAgents();
  const region = await screen.findByRole("region", { name: "Agents" });
  page.createBroadcast
    .mockRejectedValueOnce(new NetworkError("/api/v1/broadcasts", new TypeError("Failed to fetch")))
    .mockRejectedValueOnce(new RequestTimeoutError("/api/v1/broadcasts", KEYED_SEND_ATTEMPT_MS))
    .mockRejectedValueOnce(new ApiError(503, { code: "UNAVAILABLE", error: "the server is down" }))
    .mockRejectedValueOnce(new ApiError(504, { error: "gateway timeout" }))
    .mockRejectedValueOnce(new ApiError(502, { error: "bad gateway" }))
    .mockRejectedValueOnce(
      new NetworkError("/api/v1/broadcasts", new TypeError("Failed to fetch"))
    );
  jest.useFakeTimers();

  try {
    await broadcastToPlanner(region, "Status?");
    const sends = screen.getByRole("region", { name: "Sends" });
    expect(within(sends).getByText("Sending to 1 agent…")).toBeTruthy();
    expect(page.createBroadcast).toHaveBeenCalledTimes(1);

    for (const [index, wait] of [1_000, 2_000, 4_000, 8_000, 16_000, 30_000].entries()) {
      // tick's last round moves the clock 1 ms: it stands at wait - 1 here, at wait after tick(0).
      await tick(wait - 2);
      expect(page.createBroadcast).toHaveBeenCalledTimes(index + 1);
      await tick(0);
      expect(page.createBroadcast).toHaveBeenCalledTimes(index + 2);
      // 1 + 2 + 4 + 8 + 16 s is past the send's 30 s deadline: still the server's, not refused.
      if (index === 4) {
        expect(within(sends).getByText(broadcastLate)).toBeTruthy();
        expect(within(sends).getByRole("button", { name: "Stop trying" })).toBeTruthy();
      }
    }
    expect(within(sends).getByRole("link", { name: "Sent to 1 agent" })).toBeTruthy();
    expect(within(sends).queryByRole("button", { name: "Stop trying" })).not.toBeInTheDocument();
    const request = posted(page, 0);
    expect(page.createBroadcast.mock.calls).toEqual(
      Array.from({ length: 7 }, () => [request, keyedAttempt])
    );
    expect(new Set(page.createBroadcast.mock.calls.map(([, bounds]) => bounds.key)).size).toBe(1);
  } finally {
    realClock();
    page.view.unmount();
    page.restore();
  }
});

// An outage would hold a late broadcast, and every send behind it, for good. Stop trying ends it
// between attempts: none follows, the row says it was stopped and offers Retry and Restore draft as
// a refusal does, and Retry sends the very request again, key included.
test("Stop trying ends a late broadcast, and Retry sends it again under the same key", async () => {
  const page = renderAgents();
  const region = await screen.findByRole("region", { name: "Agents" });
  page.createBroadcast.mockRejectedValue(
    new ApiError(503, { code: "UNAVAILABLE", error: "the server is down" })
  );
  jest.useFakeTimers();
  const user = userOnFakeClock();

  try {
    await broadcastToPlanner(region, "Status?");
    const sends = screen.getByRole("region", { name: "Sends" });
    expect(within(sends).queryByRole("button", { name: "Stop trying" })).not.toBeInTheDocument();
    for (const wait of [1_000, 2_000, 4_000, 8_000, 15_000]) await jump(wait);
    expect(page.createBroadcast).toHaveBeenCalledTimes(5);
    expect(within(sends).getByText(broadcastLate)).toBeTruthy();

    await user.click(within(sends).getByRole("button", { name: "Stop trying" }));
    await tick(0);
    expect(
      within(sends).getByText(`Stopped sending to 1 agent: ${new SendStoppedError().message}`)
    ).toBeTruthy();
    expect(within(sends).getByRole("button", { name: "Restore draft" })).toBeTruthy();
    await jump(30 * 60_000);
    expect(page.createBroadcast).toHaveBeenCalledTimes(5);

    page.createBroadcast.mockImplementation(async (input) => ({
      author: { id: "alice", kind: "user" },
      body: input.body,
      created_at: "2026-10-25T00:00:00Z",
      delivery: input.delivery,
      excluded: [],
      id: "broadcast-retried",
      recipients: [{ message: message(input.body), replies: [], session_id: "planner-session" }],
    }));
    await user.click(within(sends).getByRole("button", { name: "Retry" }));
    await tick(0);
    expect(page.createBroadcast).toHaveBeenCalledTimes(6);
    expect(within(sends).getByRole("link", { name: "Sent to 1 agent" })).toBeTruthy();
    expect(new Set(page.createBroadcast.mock.calls.map(([, bounds]) => bounds.key)).size).toBe(1);
  } finally {
    realClock();
    page.view.unmount();
    page.restore();
  }
});

/** A reload, as far as kept sends go: the page's code stops, so nothing it still runs keeps
 *  anything more, and what it kept is there for the page after it. */
function reloadTab(): void {
  const tab = window.sessionStorage;
  const kept = Array.from({ length: tab.length }, (_, index) => tab.key(index)).flatMap((name) =>
    name === null ? [] : [[name, tab.getItem(name) ?? ""] as const]
  );
  resetWriteStorage();
  for (const [name, value] of kept) tab.setItem(name, value);
}

// W1. A broadcast out when the page reloads goes on after it under its key, and a refused one
// shows again with Retry and Restore draft: the reloaded app takes both up as it signs in.
test("a broadcast out or refused when the page reloads is there again after it", async () => {
  const user = userEvent.setup();
  const before = renderAgents();
  before.createBroadcast
    .mockImplementationOnce(refuseBroadcast)
    .mockReturnValueOnce(Promise.withResolvers<BroadcastCreated>().promise);
  let out: CreateBroadcastInput | undefined;
  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    for (const body of ["Refused.", "Out."]) {
      await user.click(
        within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
      );
      const field = within(region).getByRole("textbox", { name: "Broadcast message" });
      await type(user, field, body);
      await user.click(within(region).getByRole("button", { name: "Send to 1" }));
      await screen.findByTitle(body);
    }
    await waitFor(() => expect(before.createBroadcast).toHaveBeenCalledTimes(2));
    out = posted(before, 1);
  } finally {
    before.view.unmount();
    before.restore();
  }

  reloadTab();
  const after = renderAgents();
  try {
    const sends = await screen.findByRole("region", { name: "Sends" });
    await within(sends).findByRole("link", { name: "Sent to 1 agent" });
    expect(within(sends).getByText(`Could not send to 1 agent: ${BROADCAST_REFUSED}`)).toBeTruthy();
    expect(after.createBroadcast).toHaveBeenCalledTimes(1);
    expect(posted(after, 0)).toEqual(out ?? {});

    await user.click(within(sends).getByRole("button", { name: "Restore draft" }));
    const region = screen.getByRole("region", { name: "Agents" });
    expect(
      within(region).getByRole<HTMLTextAreaElement>("textbox", { name: "Broadcast message" }).value
    ).toBe("Refused.");
  } finally {
    after.view.unmount();
    after.restore();
  }
});

// W1. A message to one session out when the page reloads is made again after it under the key it
// was pressed with, and its live view shows it again as its own turn, Sending….
test("a live-view send out when the page reloads is sent again under its key and shown again", async () => {
  const user = userEvent.setup();
  const createAgentMessage = api.createAgentMessage.bind(api);
  const answer = Promise.withResolvers<Message>();
  answerAgentMessages()
    .mockReturnValueOnce(Promise.withResolvers<Message>().promise)
    .mockReturnValueOnce(answer.promise);
  const send = spyOn(api, "send");
  const before = await renderPlannerLiveView();
  // Let the client report the wire request to the store before the reply hangs.
  before.createAgentMessage.mockImplementationOnce(createAgentMessage);
  let pressed: (typeof before.createAgentMessage.mock.calls)[number] | undefined;
  try {
    await sendFromLiveView(user, "Status please");
    expect(before.createAgentMessage).toHaveBeenCalledTimes(1);
    pressed = before.createAgentMessage.mock.calls[0];
    expect(pressed?.[3]).toBe(DISPATCH_LIVE_VIEW_MESSAGE_SOURCE);
  } finally {
    before.view.unmount();
    before.restore();
  }

  reloadTab();
  send.mockClear();
  const after = renderAgents({ initialEntry: "/agents/planner-session/live" });
  try {
    const held = await screen.findByTestId("agent-send-held");
    expect(within(held).getByText("Your message")).toBeTruthy();
    expect(within(held).getByText("Status please")).toBeTruthy();
    expect(within(held).getByRole("status").textContent).toBe("Sending…");
    const path = `/api/v1/agents/${pressed?.[0]}/messages`;
    expect(send.mock.calls.filter(([request]) => request.path === path)).toEqual([
      [
        { body: pressed?.[1], messageSource: pressed?.[3], method: "POST", path },
        expect.objectContaining({ deadlineMs: KEYED_SEND_ATTEMPT_MS, key: pressed?.[2].key }),
      ],
    ]);

    await act(async () => answer.resolve(message("Status please")));
    await waitFor(() => expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument());
    expect(window.sessionStorage.getItem(`dispatch.write:${pressed?.[2].key}`)).toBeNull();
  } finally {
    after.view.unmount();
    after.restore();
  }
});

test("Send says which of its reasons stops it, where that reason is shown, and the mode that would reach a selection this one reaches none of", () => {
  const [planner, reviewer] = agents;
  const deaf = { ...reviewer, capabilities: [], session_id: "deaf-session", title: "Deaf" };
  const state = (
    selected: readonly string[],
    live: readonly Agent[],
    delivery: MessageDeliveryMode,
    body = "Report status."
  ) =>
    broadcastSendState(
      broadcastPlan(new Set(selected), currentList(live), delivery),
      delivery,
      body
    );
  const both = [planner.session_id, reviewer.session_id];
  const tail = ". Nothing is sent to them, and no other mode is substituted.";
  // The line keeps each excluded session as an agent part, for `AgentName` to draw, by its
  // registry title.
  const listed = (agent: Agent) => ({ sessionId: agent.session_id, storedTitle: agent.title });
  // Nobody reached: the label stops counting, and the Excluded line is the notice and the reason.
  const nobody = (line: AgentPart[]) => ({
    label: "No recipient",
    notice: line,
    refusal: line,
    refusalOnNotice: true,
  });

  // A selected session gone from the live list is still a recipient: Envoy may know it and it
  // may simply be stopped, which the server decides and the sent broadcast names (INFRA-626).
  expect(state(both, [], "btw")).toEqual({
    label: "Send to 2",
    notice: null,
    refusal: null,
    refusalOnNotice: false,
  });
  // One gone, one without the mode: only the mode excludes, and the gone one is reached.
  expect(state(both, [reviewer], "btw")).toEqual({
    label: "Send to 1",
    notice: ["Excluded: ", listed(reviewer), " (does not advertise BTW)", tail],
    refusal: null,
    refusalOnNotice: false,
  });
  // The hint picks the mode that reaches the most: Aside reaches both, BTW only the Planner.
  expect(state(both, agents, "steer").refusal?.at(-1)).toMatch(
    / Sending as Aside would reach 2 of them\.$/
  );
  // One session alone is "it"; a session advertising nothing gets no hint at all.
  expect(state([reviewer.session_id], [reviewer], "btw").refusal?.at(-1)).toMatch(
    / Sending as Aside would reach it\.$/
  );
  expect(state([deaf.session_id], [deaf], "btw")).toEqual(
    nobody(["Excluded: ", listed(deaf), " (does not advertise BTW)", tail])
  );

  // Someone reached: the label counts, and an Excluded line is context beside Send, never its
  // reason, with no hint since the mode reaches someone.
  const reviewerLeftOut = ["Excluded: ", listed(reviewer), " (does not advertise BTW)", tail];
  expect(state(both, agents, "btw")).toEqual({
    label: "Send to 1",
    notice: reviewerLeftOut,
    refusal: null,
    refusalOnNotice: false,
  });
  // An empty message is Send's own reason, beside the same line.
  expect(state(both, agents, "btw", "  ")).toEqual({
    label: "Send to 1",
    notice: reviewerLeftOut,
    refusal: ["Type a message first."],
    refusalOnNotice: false,
  });
  expect(state([planner.session_id], agents, "btw")).toEqual({
    label: "Send to 1",
    notice: null,
    refusal: null,
    refusalOnNotice: false,
  });

  // The limit outranks an empty message and the Excluded line alike.
  const crowd = Array.from({ length: 101 }, (_, index) => ({
    ...planner,
    session_id: `crowd-${index}`,
  }));
  const limit = "At most 100 recipients per broadcast; this one would reach 101.";
  expect(
    state(
      [...crowd.map((agent) => agent.session_id), reviewer.session_id],
      [...crowd, reviewer],
      "btw",
      ""
    )
  ).toEqual({
    label: "Send to 101",
    notice: [limit],
    refusal: [limit],
    refusalOnNotice: true,
  });
});

test("the header checkbox follows the filters and its count never hides a selected row the filter hides", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    expect(within(region).queryByRole("button", { name: /^Select all/ })).not.toBeInTheDocument();
    const header = within(region).getByRole("checkbox", {
      name: "Select all matching agents",
    }) as HTMLInputElement;
    const search = within(region).getByRole("searchbox", { name: "Search agents" });
    expect(within(region).getByText("2 matching")).toBeTruthy();

    // Everything, then narrow: the header counts the matching row and names the other one.
    await user.click(header);
    expect(within(region).getByText("2 of 2 matching selected")).toBeTruthy();
    // Picked, so the Aside-only Reviewer is left out of the count below.
    const mode = within(within(region).getByRole("region", { name: "Broadcast" })).getByRole(
      "button",
      { name: pickNamed("Delivery mode") }
    );
    await pickIn(user, () => mode, "BTW");
    await type(user, search, "PLANNER");
    await waitFor(() =>
      expect(
        within(region).queryByRole("heading", { level: 2, name: "Reviewer" })
      ).not.toBeInTheDocument()
    );
    expect(
      within(region).getByText("1 of 1 matching selected · 1 more selected outside the filter")
    ).toBeTruthy();
    expect(header.checked).toBe(true);
    const broadcast = within(region).getByRole("region", { name: "Broadcast" });
    expect(
      within(broadcast).getByRole("heading", { name: "Broadcast to 1 of 2 selected" })
    ).toBeTruthy();

    // Clearing the matching row leaves a selection wholly outside the filter, which must not
    // read like an empty one.
    await user.click(header);
    expect(within(region).getByText("1 matching · 1 selected outside the filter")).toBeTruthy();
    expect(header.checked).toBe(false);
    expect(header.indeterminate).toBe(false);
    const chips = within(broadcast).getByRole("list", { name: "Selected agents" });
    expect(
      within(chips)
        .getAllByRole("button")
        .map((chip) => chip.textContent)
    ).toEqual(["Reviewer · does not advertise BTW ✕"]);

    // Widening the filter shows the unticked row beside the ticked one: the header turns mixed.
    await user.clear(search);
    await waitFor(() => expect(within(region).getByText("1 of 2 matching selected")).toBeTruthy());
    expect(header.checked).toBe(false);
    expect(header.indeterminate).toBe(true);

    // Clear selection empties the whole selection, the header with it.
    await user.click(within(region).getByRole("button", { name: "Clear selection" }));
    expect(within(region).getByText("2 matching")).toBeTruthy();
    expect(header.indeterminate).toBe(false);
    expect(header.checked).toBe(false);
    expect(within(region).queryByRole("region", { name: "Broadcast" })).not.toBeInTheDocument();
    expect(
      within(region).queryByRole("button", { name: "Clear selection" })
    ).not.toBeInTheDocument();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A press that takes its own control away hands the focus on, and never into a field that takes
// typed text: Clear selection goes with the selection it empties, and its focus goes to the
// select-all checkbox before it. While no row matches, that checkbox is disabled and the header
// holds no other control, so the header's own hand-off walks back over the main content: past the
// disabled checkbox to the Filter button, and never onto the search box, which takes typed text. In
// the control bar's look the Filter button says its count only while a narrowing is on.
test("Clear selection hands its focus to the select-all checkbox, and never to the search box while no row matches", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const header = within(region).getByRole("checkbox", { name: "Select all matching agents" });
    const search = within(region).getByRole("searchbox", { name: "Search agents" });
    const clear = () => within(region).getByRole("button", { name: "Clear selection" });

    await user.click(header);
    act(() => {
      clear().focus();
    });
    await user.keyboard("{Enter}");
    expect(
      within(region).queryByRole("button", { name: "Clear selection" })
    ).not.toBeInTheDocument();
    expect(header).toHaveFocus();

    // Every row selected, then a search that matches none of them: the checkbox is disabled.
    await user.click(header);
    await type(user, search, "nothing matches this");
    await waitFor(() => expect(header).toBeDisabled());
    act(() => {
      clear().focus();
    });
    await user.keyboard("{Enter}");
    expect(
      within(region).queryByRole("button", { name: "Clear selection" })
    ).not.toBeInTheDocument();
    await waitFor(() =>
      expect(within(region).getByRole("button", { name: "Filter" })).toHaveFocus()
    );
    expect(search).not.toHaveFocus();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("the header checkbox selects a row a collapsed group hides, and the group says how many", async () => {
  const user = userEvent.setup();
  // Planner spoke a minute before this row runs, so it is Active, outside the group it folds.
  const planner: Agent = { ...agents[0], last_activity: minutesAgo(1) };
  // Seen half a minute ago and never heard from by Dispatch: Idle.
  const silent: Agent = {
    ...agents[0],
    last_activity: null,
    open_asks: 0,
    session_id: "silent-session",
    title: "Silent",
  };
  const page = renderAgents({ inboxRows: [], listedAgents: [planner, silent] });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await user.click(groupToggle(region, "idle"));
    expect(
      within(region).queryByRole("heading", { level: 2, name: "Silent" })
    ).not.toBeInTheDocument();
    expect(groupCount(region, "idle")).toBe("(1)");
    await user.click(within(region).getByRole("checkbox", { name: "Select all matching agents" }));
    expect(within(region).getByText("2 of 2 matching selected")).toBeTruthy();
    expect(groupCount(region, "idle")).toBe("(1, 1 selected)");
    const chips = within(within(region).getByRole("region", { name: "Broadcast" })).getByRole(
      "list",
      { name: "Selected agents" }
    );
    expect(
      within(chips)
        .getAllByRole("button")
        .map((chip) => chip.textContent)
    ).toEqual(["Planner ✕", "Silent ✕"]);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// LEGION-540. A send's row in the Sends strip names the message it carries, which is Markdown
// its author wrote: formatted on the row's one line, with all of its words on hover - the row is
// the only copy of a refused message, so the hover keeps every word, and never shows its syntax.
test("a refused send's row shows its message formatted on one line, with its whole text on hover", async () => {
  const user = userEvent.setup();
  const page = renderAgents();
  page.createBroadcast.mockImplementationOnce(refuseBroadcast);
  const body = "**Stop** the deploy\n\n1. check `main`\n2. report back";
  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await user.click(
      within(region).getByRole("checkbox", { name: "Select Planner for broadcast" })
    );
    await type(
      user,
      within(within(region).getByRole("region", { name: "Broadcast" })).getByRole("textbox", {
        name: "Broadcast message",
      }),
      body
    );
    await user.click(screen.getByRole("button", { name: "Send to 1" }));
    const sends = await screen.findByRole("region", { name: "Sends" });
    await within(sends).findByText(`Could not send to 1 agent: ${BROADCAST_REFUSED}`);
    await waitFor(() => expect(sends.querySelector("strong")?.textContent).toBe("Stop"));
    const preview = sends.querySelector<HTMLElement>("[data-markdown-preview]");
    if (preview === null) throw new Error("the send's row shows no preview of its message");
    expect(preview.querySelector("code")?.textContent).toBe("main");
    expect(preview.textContent?.replace(/\s+/g, " ").trim()).toBe(
      "Stop the deploy check main report back"
    );
    expect(preview.querySelector("ol, li, p")).toBeNull();
    // The hover text is the shared projection, which writes an ordered list's item with its
    // number as a rendered body draws it (issue page decisions 66 and 88): `1. check` keeps `1.`.
    await waitFor(() =>
      expect(preview).toHaveAttribute("title", "Stop the deploy 1. check main 2. report back")
    );
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A collapsed group keeps its rows mounted, hidden, so a row the reader had open is still
// expanded in there. Nobody can see it, so a reply that arrives then must stay unread - in the
// navigation and on the row - until the group opens and puts the conversation back on screen.
test("an open row a collapsed group hides marks nothing read, and opening the group reads it", async () => {
  // A body is Markdown (`MarkdownBody`), empty until the lazy Markdown engine loads in real time.
  await warmMarkdownRenderer();
  jest.useFakeTimers();
  const user = userOnFakeClock();
  const asked = exchange("m1", "Still there?", "2026-09-14T01:00:00Z");
  // The session's own question waits on the reader, so it is under Needs you before the reply
  // arrives and after it: the group holding it does not change under the hidden row.
  const page = renderAgents({
    inboxRows: [{ ...inbox[0], author: { id: "stale-session", kind: "session" }, id: "ask-stale" }],
    listedAgents: [staleAgent(), ...agents],
    messages: [asked],
  });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const staleCard = card(region, "Stale");
    await expand(user, staleCard, "Stale");
    await within(staleCard).findByText("Still there?");
    const fold = groupToggle(region, "needs-you");
    await user.click(fold);
    expectKeptHidden(region, "Stale");

    const answered = exchange("m1", "Still there?", "2026-09-14T01:00:00Z", {
      body: "Yes, still here.",
      createdAt: "2026-09-14T01:05:00Z",
      unread: true,
    });
    page.listAgentMessages.mockResolvedValue([
      {
        ...answered,
        replies: (answered.replies ?? []).map((reply) => ({
          ...reply,
          author: { id: "stale-session", kind: "session" as const },
        })),
      },
    ]);
    page.getMyAgentState.mockResolvedValue({ "stale-session": { unread_replies: 1 } });
    await act(async () => {
      await page.queryClient.invalidateQueries();
    });
    await within(staleCard).findByText("Yes, still here.");
    // A mark the hidden row sent would go out from an effect a few microtasks on; give it a
    // task, so the assertion below is not merely early.
    await tick(20);
    expect(page.putAgentState).not.toHaveBeenCalled();
    expect(screen.getByRole("link", { name: "New reply 1" })).toBeTruthy();

    await user.click(fold);
    await waitFor(() =>
      expect(page.putAgentState).toHaveBeenCalledWith(
        "stale-session",
        { read_through: "2026-09-14T01:05:00Z" },
        markAttempt
      )
    );
  } finally {
    realClock();
    page.view.unmount();
    page.restore();
  }
});

// LEGION-540. A session's answer on the Agents page is Markdown it wrote, shown whole: a list in
// it reads as a list (the `inline` rendering this row used before ran it onto one line and
// dropped every item's formatting after the first block).
test("an agent's answer on its row renders as a Markdown block, lists included", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    messages: [
      exchange("m1", "Status?", "2026-09-14T01:00:00Z", {
        body: "Two things:\n\n1. **Stopped** the deploy\n2. `main` is green",
        createdAt: "2026-09-14T01:05:00Z",
      }),
    ],
  });
  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    const conversation = await within(planner).findByRole("list", {
      name: "Conversation with Planner",
    });
    await waitFor(() =>
      expect(
        Array.from(
          conversation.querySelectorAll(".dispatch-markdown ol > li"),
          (item) => item.textContent
        )
      ).toEqual(["Stopped the deploy", "main is green"])
    );
    // Scoped to the rendered body: the conversation is itself a list of turns.
    expect(conversation.querySelector(".dispatch-markdown ol > li > strong")?.textContent).toBe(
      "Stopped"
    );
    expect(conversation.querySelector(".dispatch-markdown ol > li > code")?.textContent).toBe(
      "main"
    );
    expect(conversation.textContent).not.toContain("**");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// `i` opens the Issue list rather than toggling it: a list the reader left open - opened before its
// issues came, so it took no focus, and left for the row - is still open, and the key goes into
// its text box instead of clicking it shut.
test("i on a row whose Issue list is open goes into its text box rather than shutting it", async () => {
  const user = userEvent.setup();
  const page = renderAgents({ issues: [coreIssue] });
  const held = Promise.withResolvers<IssueSummary[]>();
  page.listIssues.mockImplementation(() => held.promise);

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    const toggle = within(planner).getByRole("button", { name: pickNamed("Choose issue") });
    await user.click(toggle);
    expect(toggle).toHaveAttribute("aria-expanded", "true");

    act(() => {
      planner.focus();
    });
    // The key goes to the focused row; clicking it would be a press outside the list.
    await user.keyboard("i");
    const box = within(issueList(planner)).getByRole("combobox", { name: "Issue" });
    await waitFor(() => expect(box).toHaveFocus());
    expect(toggle).toHaveAttribute("aria-expanded", "true");
  } finally {
    held.resolve([coreIssue]);
    page.view.unmount();
    page.restore();
  }
});

// One failed poll of the registry is not the agents leaving: each row keeps what it holds - here
// a draft - and the page says the list could not be refreshed.
test("a registry poll that fails keeps every row and what it holds, and says so", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    const field = within(planner).getByRole("textbox", { name: "Comment" }) as HTMLTextAreaElement;
    await type(user, field, "Half a thought");

    page.listAgents.mockRejectedValue(new Error("Envoy listener unreachable"));
    await refetchAgents(page.queryClient);
    expect((await screen.findByRole("alert")).textContent).toBe(
      "Could not refresh agents: Envoy listener unreachable"
    );
    expect(card(region, "Planner")).toBe(planner);
    expect(field.isConnected).toBe(true);
    expect(field.value).toBe("Half a thought");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

/** The 503 Dispatch answers `/agents` with while the Envoy listener refills its agent list. */
function refillingError(): ApiError {
  return new ApiError(503, { code: "ENVOY_REFILLING", error: AGENT_LIST_REFILLING });
}

// A refilling list is no failure and no departure: the rows an earlier read gave stay, the page
// says the list is refilling (as status, not alert), and no session is called ended from it.
test("a refilling registry keeps every row, says it is refilling, and ends no session", async () => {
  const ended = "01a0e52e00000000";
  const page = renderAgents({ agentState: { [ended]: { unread_replies: 1 } } });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await screen.findByRole("region", { name: "Replied, no longer connected" });

    page.listAgents.mockRejectedValue(refillingError());
    await refetchAgents(page.queryClient);
    expect((await screen.findByTestId("agent-list-refilling")).textContent).toBe(
      AGENT_LIST_REFILLING
    );
    expect(screen.getByTestId("agent-list-refilling").getAttribute("role")).toBe("status");
    expect(screen.queryByRole("alert")).toBeNull();
    expect(card(region, "Planner")).toBe(planner);
    expect(screen.queryByRole("region", { name: "Replied, no longer connected" })).toBeNull();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// An empty list from an earlier read says nothing about now: while the registry refills the page
// shows the refilling notice and no "No agents are connected.", and it says so from the start too.
test("a refilling registry never says no agents are connected", async () => {
  const page = renderAgents({ listedAgents: [] });

  try {
    await screen.findByText("No agents are connected.");
    page.listAgents.mockRejectedValue(refillingError());
    await refetchAgents(page.queryClient);
    await screen.findByTestId("agent-list-refilling");
    expect(screen.queryByText("No agents are connected.")).toBeNull();
    expect(screen.queryByText(/Could not (load|refresh) agents/)).toBeNull();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("a registry refilling from the first read shows the refilling notice, not an error", async () => {
  const page = renderAgents();
  page.listAgents.mockRejectedValue(refillingError());

  try {
    await screen.findByTestId("agent-list-refilling");
    expect(screen.getByRole("region", { name: "Agents" })).toBeTruthy();
    expect(screen.queryByText("No agents are connected.")).toBeNull();
    expect(screen.queryByText(/Could not (load|refresh) agents/)).toBeNull();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A list that has only failed goes back to pending, with no error of its own, while a poll's read
// is out. The page keeps what the first read settled through such a poll, one that never answers
// here: the refilling note, the header and the Agents region, and no loading skeleton.
test("a registry refused as refilling at its first read keeps the note, the header and the region through a poll that never answers", async () => {
  const page = renderAgents();
  page.listAgents.mockRejectedValue(refillingError());

  try {
    await screen.findByTestId("agent-list-refilling");
    page.listAgents.mockReturnValue(new Promise<Agent[]>(() => undefined));
    act(() => {
      void page.queryClient.refetchQueries({ exact: true, queryKey: ["agents"] });
    });
    await waitFor(() =>
      expect(page.queryClient.getQueryState(["agents"])?.fetchStatus).toBe("fetching")
    );
    expect(page.queryClient.getQueryState(["agents"])?.status).toBe("pending");
    expect(page.queryClient.getQueryState(["agents"])?.error).toBeNull();
    await afterFrameAndTasks();
    expect(screen.queryByRole("status", { name: "Loading agents" })).toBeNull();
    expect(screen.getByTestId("agent-list-refilling").textContent).toBe(AGENT_LIST_REFILLING);
    expect(screen.getByRole("heading", { level: 1, name: "Agents" })).toBeTruthy();
    expect(screen.getByRole("region", { name: "Agents" })).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("before a first read of the agent list settles the page draws the loading skeleton", async () => {
  const page = renderAgents();
  page.listAgents.mockReturnValue(new Promise<Agent[]>(() => undefined));

  try {
    await waitFor(() => expect(page.listAgents).toHaveBeenCalled());
    expect(await screen.findByRole("status", { name: "Loading agents" })).toBeTruthy();
    expect(screen.queryByRole("region", { name: "Agents" })).toBeNull();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A row whose session leaves the registry unmounts; the send it had out is the held-send store's,
// which holds it for the session. The row that comes back shows that send, held - its picker and
// its draft - until it lands, and then they are the reader's.
test("a row back after its session left mid-send holds the send it left until it lands", async () => {
  const user = userEvent.setup();
  const sent = Promise.withResolvers<Message>();
  const page = renderAgents({ issues: [coreIssue] });
  page.createAgentMessage.mockImplementationOnce(() => sent.promise);

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    const comment = within(planner).getByRole("textbox", { name: "Comment" });
    await type(user, comment, "Status please");
    // The composer's own form submit, which user-event has no form for.
    fireEvent.submit(within(planner).getByRole("form", { name: "Comment composer" }));
    await waitFor(() =>
      expect(
        (
          within(planner).getByRole("button", {
            name: pickNamed("Choose issue"),
          }) as HTMLButtonElement
        ).disabled
      ).toBe(true)
    );

    page.listAgents.mockResolvedValue([agents[1]]);
    await refetchAgents(page.queryClient);
    await waitFor(() =>
      expect(within(region).queryByRole("heading", { name: "Planner" })).not.toBeInTheDocument()
    );
    page.listAgents.mockResolvedValue(agents);
    await refetchAgents(page.queryClient);
    const back = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    expect(back).not.toBe(planner);
    // A new row for the same session, open where the reader left it: the page holds which rows
    // are open, not the row, because the window decides which rows are mounted.
    expect(within(back).getByRole("button", { name: "Planner" })).toHaveAttribute(
      "aria-expanded",
      "true"
    );
    const choose = () =>
      within(back).getByRole("button", { name: pickNamed("Choose issue") }) as HTMLButtonElement;
    const field = () =>
      within(back).getByRole("textbox", { name: "Comment" }) as HTMLTextAreaElement;
    // The composer holds its draft through its control fieldset: `aria-disabled`, never
    // `disabled`, while the send is out.
    const held = () => field().closest("fieldset")?.getAttribute("aria-disabled") === "true";
    expect(choose().disabled).toBe(true);
    expect(held()).toBe(true);
    expect(field().value).toBe("Status please");

    await act(async () => {
      sent.resolve(message("Status please"));
      await sent.promise;
    });
    await waitFor(() => expect(choose().disabled).toBe(false));
    expect(held()).toBe(false);
    expect(field().value).toBe("");
  } finally {
    sent.resolve(message("Status please"));
    page.view.unmount();
    page.restore();
  }
});

// A filter hides the rows it excludes rather than dropping them, as a closed fold does, so
// narrowing the list and widening it again loses nothing a row holds.
test("a row a filter hides keeps its draft and comes back as the reader left it", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    const field = within(planner).getByRole("textbox", { name: "Comment" }) as HTMLTextAreaElement;
    await type(user, field, "Half a thought");
    const search = within(region).getByRole("searchbox", { name: "Search agents" });

    await type(user, search, "REVIEWER");
    expectKeptHidden(region, "Planner");
    await user.clear(search);

    expect(card(region, "Planner")).toBe(planner);
    expect(within(planner).getByRole("button", { name: "Planner" })).toHaveAttribute(
      "aria-expanded",
      "true"
    );
    expect(field.value).toBe("Half a thought");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("the search box reads its query from the page's address and writes back to it as the reader types", async () => {
  const user = userEvent.setup();
  const page = renderAgents({ initialEntry: "/agents?q=planner" });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const search = within(region).getByRole("searchbox", {
      name: "Search agents",
    }) as HTMLInputElement;
    // A reload lands on this address, so the box opens already narrowed to what it last held.
    expect(search.value).toBe("planner");
    expect(
      within(region).queryByRole("heading", { level: 2, name: "Reviewer" })
    ).not.toBeInTheDocument();

    await type(user, search, "reviewer");
    await waitFor(() =>
      expect(screen.getByTestId("location-search").textContent).toBe("?q=reviewer")
    );
    await waitFor(() =>
      expect(
        within(region).queryByRole("heading", { level: 2, name: "Planner" })
      ).not.toBeInTheDocument()
    );

    await user.clear(search);
    await waitFor(() => expect(screen.getByTestId("location-search").textContent).toBe(""));
    await screen.findByRole("heading", { level: 2, name: "Planner" });
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// `dispatch://role/<token>` opens `/agents?role=<token>`, so the role filter lives
// in the address as the machine filter does: that link reads as one role picked, and unticking
// it brings the other rows back and empties the parameter.
test("the role filter reads the page's address, so a role reference opens the sessions holding it", async () => {
  const user = userEvent.setup();
  const page = renderAgents({ initialEntry: "/agents?role=planner" });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const role = await filterTrigger(user, region, "role");
    expect(role.textContent).toContain("1");
    expect(screen.getByTestId("location-search").textContent).toBe("?role=planner");
    await within(region).findByRole("heading", { level: 2, name: "Planner" });
    expect(
      within(region).queryByRole("heading", { level: 2, name: "Reviewer" })
    ).not.toBeInTheDocument();

    await user.click(role);
    await user.click(filterOption("role", "planner"));

    await screen.findByRole("heading", { level: 2, name: "Reviewer" });
    await waitFor(() => expect(screen.getByTestId("location-search").textContent).toBe(""));
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("a role no live session holds says so, and says what this list outside an issue holds", async () => {
  const user = userEvent.setup();
  const page = renderAgents({ initialEntry: "/agents?role=merger" });

  try {
    const empty = await screen.findByRole("region", { name: "Agents filtered empty state" });
    expect(empty.textContent).toBe(
      "No live session holds merger. Outside an issue, this list holds only the roles a live session carries; Dispatch keeps no list of every role."
    );
    // The option stays in the control, so the reader can clear the filter that hides every row.
    const region = screen.getByRole("region", { name: "Agents" });
    await user.click(await filterTrigger(user, region, "role"));
    expect(filterOption("role", "merger")).toBeInTheDocument();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The machines page of dispatch://INFRA-883 links here as `/agents?machine=<host>`. The address
// is where the machine filter lives, so that link reads as one machine picked - a host with no
// live session, which that link can name, included - the rows it does not name are hidden, and
// unticking it brings them back and empties the parameter.
test("a link naming a machine opens the page filtered to it, and the filter can be cleared", async () => {
  const user = userEvent.setup();
  const page = renderAgents({ initialEntry: "/agents?machine=deploy-host" });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    // The row's one trigger counts the narrowing, and a chip beside it names the machine it is
    // on: the three controls themselves are in the panel that trigger opens.
    expect(within(region).getByRole("button", { name: "Filter · 1" })).toBeTruthy();
    expect(
      within(region).getByRole("button", { name: "Remove Machine: deploy-host filter" })
    ).toBeTruthy();
    expect(screen.getByTestId("location-search").textContent).toBe("?machine=deploy-host");
    expect(
      within(region).queryByRole("heading", { level: 2, name: "Planner" })
    ).not.toBeInTheDocument();

    const machine = await filterTrigger(user, region, "machine");
    expect(machine.textContent).toContain("1");

    await user.click(machine);
    const picked = await screen.findByRole("option", { name: /deploy-host/u });
    await user.click(picked);

    await screen.findByRole("heading", { level: 2, name: "Planner" });
    await waitFor(() => expect(screen.getByTestId("location-search").textContent).toBe(""));
  } finally {
    page.view.unmount();
    page.restore();
  }
});

/** A session on its own machine, so the machine filter has more than two rows to narrow. It
 *  spoke a minute before the row that builds it, so a row reads it as Active. */
function deployerAgent(): Agent {
  return {
    ...agents[1],
    host: "deploy-host",
    last_activity: minutesAgo(1),
    last_seen: ago(10_000),
    roles: ["deployer"],
    session_id: "deploy-session",
    title: "Deployer",
  };
}

/** The three filters of the row, by the concept each picks from. */
const FILTER_LABELS = { group: "Group", machine: "Machine", role: "Role" } as const;

/** A narrowing's control, in the panel the row's one trigger opens: that panel is portalled out
 *  of the page, so its controls are found in the document rather than in the row. */
async function filterTrigger(
  user: UserEvent,
  region: HTMLElement,
  filter: keyof typeof FILTER_LABELS
): Promise<HTMLElement> {
  const panel = within(region).getByRole("button", { name: /^Filter/u });
  if (panel.getAttribute("aria-expanded") !== "true") await user.click(panel);
  return screen.getByRole("button", { name: `Filter by ${filter}` });
}

/** The options of one filter's open panel, which is portalled out of the page, so it is found
 *  by its own listbox rather than among every option in the document. */
function optionTexts(filter: keyof typeof FILTER_LABELS): (string | null)[] {
  const panel = screen.getByRole("listbox", { name: `${FILTER_LABELS[filter]} options` });
  return within(panel)
    .getAllByRole("option")
    .map((option) => option.textContent);
}

/** One option of a filter's open panel, by its text. */
function filterOption(filter: keyof typeof FILTER_LABELS, name: string): HTMLElement {
  const panel = screen.getByRole("listbox", { name: `${FILTER_LABELS[filter]} options` });
  return within(panel).getByRole("option", { name });
}

// R7: never a dropdown. Each of the three filters opens a panel with a text box that narrows
// its own options, takes more than one, says how many are picked, and clears them.
test("the machine filter is a searchable multi-select that keeps the rows of every machine picked", async () => {
  const user = userEvent.setup();
  const page = renderAgents({ listedAgents: [...agents, deployerAgent()] });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const titles = () =>
      within(region)
        .getAllByRole("heading", { hidden: false, level: 2 })
        .map((heading) => heading.textContent);
    // No dropdown in the row: its search box, its one filter trigger and its chips are all it
    // draws, and the three filters are buttons over panels inside that trigger's panel.
    const row = controlBar("the Agents page", region);
    expect(within(row).queryAllByRole("combobox").length).toBe(0);

    const machine = await filterTrigger(user, region, "machine");
    expect(machine.textContent).toBe("Machine");
    await user.click(machine);
    // Only the machines the live sessions occupy, in order.
    expect(optionTexts("machine")).toEqual(["build-host", "deploy-host", "review-host"]);

    // The text box narrows this panel's own options as the reader types.
    const search = screen.getByRole("combobox", { name: "Search machines" });
    await type(user, search, "DEPLOY");
    expect(optionTexts("machine")).toEqual(["deploy-host"]);
    await user.clear(search);

    // Two picked, and the list keeps the rows of either.
    await user.click(filterOption("machine", "build-host"));
    await user.click(filterOption("machine", "deploy-host"));
    expect(machine.textContent).toBe("Machine · 2");
    expect(titles()).toEqual(["Planner", "Deployer"]);

    // And one control empties them.
    await user.click(screen.getByRole("button", { name: "Clear machine" }));
    expect(machine.textContent).toBe("Machine");
    expect(titles()).toEqual(["Planner", "Deployer", "Reviewer"]);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("the group and role filters are searchable multi-selects of their own", async () => {
  const user = userEvent.setup();
  const page = renderAgents({ listedAgents: [...agents, deployerAgent()] });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const titles = () =>
      within(region)
        .getAllByRole("heading", { hidden: false, level: 2 })
        .map((heading) => heading.textContent);

    const group = await filterTrigger(user, region, "group");
    await user.click(group);
    expect(optionTexts("group")).toEqual(["Needs you", "Active", "Idle", "Quiet"]);
    await type(user, screen.getByRole("combobox", { name: "Search groups" }), "act");
    expect(optionTexts("group")).toEqual(["Active"]);
    await user.click(filterOption("group", "Active"));
    expect(group.textContent).toBe("Group · 1");
    // The Deployer spoke a minute ago; the Planner's asks wait on the reader and the Reviewer
    // was last heard from ten minutes ago.
    expect(titles()).toEqual(["Deployer"]);
    expect(groupCount(region, "needs-you")).toBe("(0)");
    expect(groupCount(region, "active")).toBe("(1)");
    await user.click(screen.getByRole("button", { name: "Clear group" }));
    await user.click(screen.getByRole("combobox", { name: "Search groups" }));
    await user.keyboard("{Escape}");

    const role = await filterTrigger(user, region, "role");
    await user.click(role);
    expect(optionTexts("role")).toEqual(["deployer", "planner"]);
    await type(user, screen.getByRole("combobox", { name: "Search roles" }), "plan");
    expect(optionTexts("role")).toEqual(["planner"]);
    await user.click(filterOption("role", "planner"));
    expect(role.textContent).toBe("Role · 1");
    expect(titles()).toEqual(["Planner"]);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// R5: the group and the role ride in the page's address beside the machine, each absent until
// the reader picks a value, so what the row shows is what a shared link or a reload opens.
test("the group and the role are written to the address, and are absent until they are picked", async () => {
  const user = userEvent.setup();
  const page = renderAgents({ listedAgents: [...agents, deployerAgent()] });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    expect(screen.getByTestId("location-search").textContent).toBe("");

    const group = await filterTrigger(user, region, "group");
    await user.click(group);
    await user.click(filterOption("group", "Active"));
    await waitFor(() =>
      expect(screen.getByTestId("location-search").textContent).toBe("?group=active")
    );
    await user.keyboard("{Escape}");

    const role = await filterTrigger(user, region, "role");
    await user.click(role);
    await user.click(filterOption("role", "deployer"));
    await waitFor(() =>
      expect(screen.getByTestId("location-search").textContent).toBe("?group=active&role=deployer")
    );

    // Unticking the last value of a filter takes its parameter out again, so a reload does not
    // bring a narrowing back that the reader switched off.
    await user.click(filterOption("role", "deployer"));
    await waitFor(() =>
      expect(screen.getByTestId("location-search").textContent).toBe("?group=active")
    );
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The page cuts `q` at 1,000 characters when it writes it, and writes a machine list whole. A
// longer value a link carried stays as it came until the reader changes that field itself:
// ticking a group keeps the whole search, and a search keeps every machine the link named.
test("a filter change leaves the longer search and machine list a link carried whole", async () => {
  const user = userEvent.setup();
  const query = "p".repeat(1200);
  const machines = Array.from(
    { length: 120 },
    (_, index) => `host-${String(index).padStart(4, "0")}`
  ).join(",");
  const page = renderAgents({ initialEntry: `/agents?machine=${machines}&q=${query}` });
  const address = () =>
    new URLSearchParams(screen.getByTestId("location-search").textContent ?? "");

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const group = await filterTrigger(user, region, "group");
    await user.click(group);
    await user.click(filterOption("group", "Active"));
    await waitFor(() => expect(address().get("group")).toBe("active"));
    expect(address().get("q")).toBe(query);
    expect(address().get("machine")).toBe(machines);

    await type(user, within(region).getByRole("searchbox", { name: "Search agents" }), "plan");
    await waitFor(() => expect(address().get("q")).toBe("plan"));
    expect(address().get("machine")).toBe(machines);
    expect(address().get("group")).toBe("active");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The page writes a machine or a role list whole, so it keeps one within the 1,000 characters
// of the address a list may take by refusing the pick that would pass them: the refusal is said
// under the list, and the address keeps the list it had. A pick that ends exactly on the bound
// is taken.
test("a machine pick that would take the list past 1,000 characters is refused, in words under the list", async () => {
  const user = userEvent.setup();
  // Ninety-nine names of nine characters and their commas: 989 characters of the address.
  const hosts = Array.from({ length: 99 }, (_, index) => `host-${String(index).padStart(4, "0")}`);
  const page = renderAgents({
    initialEntry: `/agents?machine=${hosts.join(",")}`,
    listedAgents: [...agents, deployerAgent()],
  });
  const machineList = () =>
    new URLSearchParams(screen.getByTestId("location-search").textContent ?? "").get("machine");
  const words =
    "Not added: the address keeps at most 1,000 characters of machines, and this pick would make 1,012.";

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const machine = await filterTrigger(user, region, "machine");
    await user.click(machine);

    // A comma and ten characters: 1,000 exactly, which the address takes.
    await user.click(filterOption("machine", "build-host"));
    const kept = [...hosts, "build-host"].join(",");
    await waitFor(() => expect(machineList()).toBe(kept));

    // A comma and eleven more would make 1,012: refused, and said under the list.
    await user.click(filterOption("machine", "deploy-host"));
    await waitFor(() =>
      expect(within(panelOf(machine)).queryByText(words)?.textContent).toBe(words)
    );
    expect(machineList()).toBe(kept);
    expect(machine.textContent).toBe("Machine · 100");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("a link naming a group and a role opens the page narrowed to them, and its chips take them off", async () => {
  const user = userEvent.setup();
  const page = renderAgents({
    initialEntry: "/agents?group=active&role=deployer",
    listedAgents: [...agents, deployerAgent()],
  });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const titles = () =>
      within(region)
        .getAllByRole("heading", { hidden: false, level: 2 })
        .map((heading) => heading.textContent);
    // The Deployer alone is active and holds the deployer role; the row says so twice over, in
    // the count on its one trigger and in a chip for each value.
    expect(titles()).toEqual(["Deployer"]);
    expect(within(region).getByRole("button", { name: "Filter · 2" })).toBeTruthy();

    await user.click(within(region).getByRole("button", { name: "Remove Group: Active filter" }));
    await waitFor(() =>
      expect(screen.getByTestId("location-search").textContent).toBe("?role=deployer")
    );
    expect(titles()).toEqual(["Deployer"]);

    await user.click(within(region).getByRole("button", { name: "Remove Role: deployer filter" }));
    await waitFor(() => expect(screen.getByTestId("location-search").textContent).toBe(""));
    expect(titles()).toEqual(["Planner", "Deployer", "Reviewer"]);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("/ focuses the Agents search box instead of opening the Dispatch-wide search dialog", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const search = within(region).getByRole("searchbox", { name: "Search agents" });
    expect(search).not.toBe(document.activeElement);

    // The keymap listens on the document, so the key with nothing focused reaches it.
    await user.keyboard("/");

    expect(search).toHaveFocus();
    expect(screen.queryByRole("dialog", { name: "Search" })).not.toBeInTheDocument();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

test("/ falls through to the Dispatch-wide search dialog when no agents are connected, since no box is there to focus", async () => {
  const user = userEvent.setup();
  const page = renderAgents({ listedAgents: [] });

  try {
    await screen.findByText("No agents are connected.");
    expect(screen.queryByRole("searchbox", { name: "Search agents" })).not.toBeInTheDocument();

    await user.keyboard("/");

    expect(screen.getByRole("dialog", { name: "Search" })).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

const keyedStopped = new SendStoppedError().message;

/** Opens `name`'s live view from its Agents row, by the row's own live link (`AgentName`'s). */
async function openLiveView(user: UserEvent, name: string): Promise<void> {
  const region = screen.getByRole("region", { name: "Agents" });
  await user.click(
    within(card(region, name)).getByRole("link", { name: `Open live conversation with ${name}` })
  );
}

/** Leaves a live view for the Agents page, by the view's own link. */
async function backToAgents(user: UserEvent): Promise<void> {
  await user.click(screen.getByRole("link", { name: "← Agents" }));
}

/** The app with Planner's live view open, both lazy pages loaded once on the real clock, so every
 *  move between them on the fake clock that follows renders at once. A message to a session is
 *  answered 503 until a test says otherwise: Dispatch is down. `listedAgents` are the live
 *  sessions, Planner among them. */
async function renderPlannerLiveView(listedAgents: Agent[] = agents) {
  const page = renderAgents({ listedAgents });
  page.createAgentMessage.mockRejectedValue(
    new ApiError(503, { code: "UNAVAILABLE", error: "the server is down" })
  );
  await screen.findByRole("region", { name: "Agents" });
  // Both pages are opened on the real clock, before any test holds it still.
  await openLiveView(userEvent.setup(), "Planner");
  await screen.findByRole("combobox", { name: "Delivery mode" });
  return page;
}

/** Sends `body` from the open live view. */
async function sendFromLiveView(user: UserEvent, body: string): Promise<void> {
  await type(user, screen.getByPlaceholderText(/delivered as Aside/), body);
  await user.click(
    within(screen.getByTestId("agent-composer")).getByRole("button", { name: "Send" })
  );
}

// A send belongs to its session, not to the view that made it: one the live view made during an
// outage is still being tried while the reader looks at another session and at the Agents page,
// under the key it was pressed with, and the view shows it again on return. It ends when the
// reader stops it.
test("a live-view send that keeps failing outlives the view, under one key, until Stop trying", async () => {
  const page = await renderPlannerLiveView();
  jest.useFakeTimers();
  const user = userOnFakeClock();

  try {
    await sendFromLiveView(user, "Status please");
    expect(page.createAgentMessage).toHaveBeenCalledTimes(1);
    await jump(1_000);
    expect(page.createAgentMessage).toHaveBeenCalledTimes(2);

    // Planner can linger while Reviewer is visible, but its pending send is not Reviewer's.
    const planner = screen.getByRole("region", { name: "Left pane" });
    await backToAgents(user);
    await openLiveView(user, "Reviewer");
    expect(planner).toHaveAttribute("aria-hidden", "true");
    expect(within(planner).getByTestId("agent-send-held")).toHaveTextContent("Status please");
    const reviewer = within(screen.getByRole("region", { name: "Left pane" }));
    expect(reviewer.getByPlaceholderText(/^Message Reviewer/)).toBeInTheDocument();
    expect(reviewer.queryByTestId("agent-send-held")).not.toBeInTheDocument();
    expect(
      within(reviewer.getByTestId("agent-composer")).getByRole("button", { name: "Send" })
    ).toHaveAttribute("title", "Type a message first.");
    await jump(2_000);
    expect(page.createAgentMessage).toHaveBeenCalledTimes(3);

    // Back on Planner: the same send, still out.
    await backToAgents(user);
    await openLiveView(user, "Planner");
    const held = screen.getByTestId("agent-send-held");
    expect(within(held).getByText("Your message")).toBeTruthy();
    expect(within(held).getByText("Status please")).toBeTruthy();
    expect(within(held).getByRole("status").textContent).toBe("Sending…");
    await jump(4_000);
    await jump(8_000);
    expect(page.createAgentMessage).toHaveBeenCalledTimes(5);
    await jump(15_000);
    expect(within(held).getByRole("status").textContent).toBe(KEYED_SEND_LATE_TEXT);

    await user.click(within(held).getByRole("button", { name: "Stop trying" }));
    await tick(0);
    expect(screen.getByTestId("agent-send-error").textContent).toBe(keyedStopped);
    await jump(30 * 60_000);
    expect(page.createAgentMessage).toHaveBeenCalledTimes(5);
    expect(
      new Set(
        page.createAgentMessage.mock.calls.map(
          ([session, input, bounds]) => `${session} ${input.body} ${bounds.key}`
        )
      ).size
    ).toBe(1);
    expect(page.createAgentMessage.mock.calls[0]?.[0]).toBe("planner-session");

    await user.click(within(held).getByRole("button", { name: "Discard" }));
    expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument();
  } finally {
    realClock();
    page.view.unmount();
    page.restore();
  }
});

// A send to a session belongs to the session, the write's target: the session's Agents row shows
// the send its live view made as a turn of its own, in the session's one press-order line, while
// the row's own composer stays the reader's - empty and free. The row's Stop trying ends that
// write, and the row's Retry sends it again under the same key, where it lands, and it leaves both
// surfaces.
test("the session's Agents row shows a live-view send as its own turn and can stop and retry it", async () => {
  const page = await renderPlannerLiveView();
  jest.useFakeTimers();
  const user = userOnFakeClock();

  try {
    await sendFromLiveView(user, "Status please");
    await jump(1_000);
    expect(page.createAgentMessage).toHaveBeenCalledTimes(2);

    await backToAgents(user);
    const region = screen.getByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    const held = within(planner).getByTestId("agent-send-held");
    expect(within(held).getByText("Your message")).toBeTruthy();
    expect(within(held).getByText("Status please")).toBeTruthy();
    expect(within(held).getByRole("status").textContent).toBe("Sending…");
    const field = within(planner).getByRole("textbox", { name: "Comment" }) as HTMLTextAreaElement;
    expect(field.value).toBe("");
    expect(field.closest("fieldset")?.disabled).toBe(false);

    for (const wait of [2_000, 4_000, 8_000, 15_000]) await jump(wait);
    expect(page.createAgentMessage).toHaveBeenCalledTimes(5);
    expect(within(held).getByRole("status").textContent).toBe(KEYED_SEND_LATE_TEXT);
    await user.click(within(held).getByRole("button", { name: "Stop trying" }));
    await tick(0);
    expect(within(planner).getByTestId("agent-send-error").textContent).toBe(keyedStopped);
    await jump(30 * 60_000);
    expect(page.createAgentMessage).toHaveBeenCalledTimes(5);

    // Retry from the row is the same message, so it goes under the same key, and lands.
    page.createAgentMessage.mockResolvedValueOnce(message("Status please"));
    await user.click(
      within(within(planner).getByTestId("agent-send-held")).getByRole("button", {
        name: "Retry",
      })
    );
    await tick(0);
    expect(page.createAgentMessage).toHaveBeenCalledTimes(6);
    expect(new Set(messageKeys(page.createAgentMessage)).size).toBe(1);
    expect(within(planner).queryByTestId("agent-send-held")).not.toBeInTheDocument();
  } finally {
    realClock();
    page.view.unmount();
    page.restore();
  }
});

// A message the live view sent in a mode the reader picked is that message, whoever retries it:
// the Agents row's Retry of a stopped live-view send re-sends the held request as it was - its
// body, the picked mode and its key - and not the row's own plain mode under a key of its own,
// which would reach the session a second time as a different message.
test("the Agents row's Retry of a live-view send re-sends it as it was", async () => {
  const both: Agent = { ...agents[0], capabilities: ["aside", "steer"] };
  const page = await renderPlannerLiveView([both, agents[1]]);
  const mode = screen.getByRole("combobox", { name: "Delivery mode" }) as HTMLSelectElement;
  await waitFor(() => expect(mode.value).toBe("steer"));
  // The pick is made before the clock is held still, so a plain user makes it.
  await userEvent.setup().selectOptions(mode, "aside");
  await screen.findByPlaceholderText(/delivered as Aside/);
  jest.useFakeTimers();
  const user = userOnFakeClock();

  try {
    await sendFromLiveView(user, "Status please");
    for (const wait of [1_000, 2_000, 4_000, 8_000, 15_000]) await jump(wait);
    expect(page.createAgentMessage).toHaveBeenCalledTimes(5);
    await user.click(screen.getByRole("button", { name: "Stop trying" }));
    await tick(0);
    const pressed = page.createAgentMessage.mock.calls[0]?.[1];
    const pressedKey = page.createAgentMessage.mock.calls[0]?.[2].key;
    expect(pressed).toEqual({ body: "Status please", delivery: "aside" });

    await backToAgents(user);
    const planner = card(screen.getByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    page.createAgentMessage.mockResolvedValueOnce(message("Status please"));
    await user.click(
      within(within(planner).getByTestId("agent-send-held")).getByRole("button", {
        name: "Retry",
      })
    );
    await tick(0);
    expect(page.createAgentMessage).toHaveBeenCalledTimes(6);
    expect(page.createAgentMessage.mock.calls[5]?.[1]).toEqual(pressed);
    // Stopped, so Dispatch gave no verdict: the Retry goes under the key the press had.
    expect(page.createAgentMessage.mock.calls[5]?.[2].key).toBe(pressedKey);
    expect(within(planner).queryByTestId("agent-send-held")).not.toBeInTheDocument();
  } finally {
    realClock();
    page.view.unmount();
    page.restore();
  }
});

// The session is the write's target: a refused live-view message shows on the Agents row too, and
// the row's Discard drops the one write, so the live view shows it no longer.
test("a refused live-view send shows on the Agents row, and Discard there drops it from both", async () => {
  const user = userEvent.setup();
  const page = await renderPlannerLiveView();
  try {
    page.createAgentMessage.mockRejectedValueOnce(
      new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused the message" })
    );
    await sendFromLiveView(user, "Status please");
    await screen.findByTestId("agent-send-error");

    await backToAgents(user);
    const planner = card(screen.getByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    const held = within(planner).getByTestId("agent-send-held");
    expect(within(held).getByText("Your message")).toBeTruthy();
    expect(within(held).getByText("Status please")).toBeTruthy();
    expect(within(held).getByTestId("agent-send-error").textContent).toBe(
      "Could not send: Dispatch refused the message"
    );
    const field = within(planner).getByRole("textbox", { name: "Comment" }) as HTMLTextAreaElement;
    expect(field.value).toBe("");

    await user.click(within(held).getByRole("button", { name: "Discard" }));
    expect(within(planner).queryByTestId("agent-send-held")).not.toBeInTheDocument();
    await openLiveView(user, "Planner");
    expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument();
    expect(page.createAgentMessage).toHaveBeenCalledTimes(1);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A live-view send's mode is that send's own: the Agents row shows a BTW the live view sent as a
// turn of its own, and its composer warns only about the row's own message, in the row's own
// plain mode, before and after the reader writes there.
test("the Agents row's composer warns about its own message, not a live-view send", async () => {
  const user = userEvent.setup();
  const page = await renderPlannerLiveView();
  const plainNotice = /does not advertise Send/;
  try {
    const mode = screen.getByRole("combobox", { name: "Delivery mode" }) as HTMLSelectElement;
    await user.selectOptions(mode, "btw");
    await screen.findByPlaceholderText(/delivered as BTW/);
    page.createAgentMessage.mockRejectedValueOnce(
      new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused the message" })
    );
    await type(user, screen.getByPlaceholderText(/delivered as BTW/), "Status please");
    await user.click(
      within(screen.getByTestId("agent-composer")).getByRole("button", { name: "Send" })
    );
    await screen.findByTestId("agent-send-error");
    expect(page.createAgentMessage.mock.calls[0]?.[1].delivery).toBe("btw");

    await backToAgents(user);
    const planner = card(screen.getByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    expect(within(planner).getByTestId("agent-send-held")).toBeTruthy();
    expect(within(planner).getByText(plainNotice)).toBeTruthy();

    const comment = within(planner).getByRole("textbox", { name: "Comment" });
    await type(user, comment, "Status please, now");
    expect(within(planner).getByText(plainNotice)).toBeTruthy();
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// W8. What the reader writes over a refusal is the only copy of that message, and a reload must
// keep it as last typed: the composer writes it back to the held send as the page goes, so the
// page after the reload shows the edit rather than the words the refusal was made with.
test("an edit typed over a refused row survives a reload", async () => {
  const user = userEvent.setup();
  const before = renderAgents();
  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    before.createAgentMessage.mockRejectedValueOnce(
      new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused the message" })
    );
    const field = within(planner).getByRole("textbox", { name: "Comment" });
    await type(user, field, "Status please");
    // The composer's own form submit, which user-event has no form for.
    await act(async () => {
      fireEvent.submit(within(planner).getByRole("form", { name: "Comment composer" }));
    });
    await within(planner).findByText("Couldn't send — Dispatch refused the message");

    await type(user, field, "Status please, now");
    act(() => {
      window.dispatchEvent(new Event("pagehide"));
    });
  } finally {
    before.view.unmount();
    before.restore();
  }

  reloadTab();
  const after = renderAgents();
  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    const field = within(planner).getByRole<HTMLTextAreaElement>("textbox", { name: "Comment" });
    expect(field.value).toBe("Status please, now");
    expect(within(planner).getByText("Couldn't send — Dispatch refused the message")).toBeTruthy();
    expect(after.createAgentMessage).not.toHaveBeenCalled();
  } finally {
    after.view.unmount();
    after.restore();
  }
});

// A refused reply is kept in the tab across a reload with the copy of its message that Reply
// took (`ReplyTarget.excerpt`, `held-sends.ts`), and the row's composer draws it again before the
// session's conversation is read. The message may have been deleted meanwhile, so the quote gives
// no word of it until that read answers, and then reads it as it stands: deleted, with no part of
// the body the reply took.
test("a reply refused before a reload quotes no word of its message until the conversation is read, then reads it as deleted", async () => {
  const user = userEvent.setup();
  const root = message("Can this ship?", { issue_key: "CORE-1" });
  const answer = message("Yes, it can.", {
    author: { id: "planner-session", kind: "session" },
    created_at: "2026-09-14T01:00:00Z",
    id: "message-2",
    in_reply_to: root.id,
    issue_key: "CORE-1",
  });
  const before = renderAgents({ messages: [{ message: root, replies: [answer] }] });
  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    const turn = (await within(planner).findByText("Yes, it can.")).closest("li");
    if (turn === null) throw new Error("answer turn missing");
    await user.click(within(turn).getByRole("button", { name: "Reply" }));
    const composer = within(planner).getByRole("form", { name: "Comment composer" });
    expect(
      within(composer).getByText(wholeText("Replying to Planner — Yes, it can."))
    ).toBeTruthy();
    before.createMessage.mockRejectedValueOnce(
      new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused the message" })
    );
    await type(user, within(planner).getByRole("textbox", { name: "Comment" }), "Ship it.");
    // The composer's own form submit, which user-event has no form for.
    await act(async () => {
      fireEvent.submit(composer);
    });
    await within(planner).findByText("Couldn't send — Dispatch refused the message");
    act(() => {
      window.dispatchEvent(new Event("pagehide"));
    });
  } finally {
    before.view.unmount();
    before.restore();
  }

  reloadTab();
  const after = renderAgents();
  // The session's conversation is read only once the row opens, and that read is held.
  const conversation = Promise.withResolvers<AgentConversationRead[]>();
  after.listAgentMessages.mockReturnValue(conversation.promise);
  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    const quoteWords = () =>
      within(planner).getByRole("form", { name: "Comment composer" }).textContent ?? "";
    await within(planner).findByText("Couldn't send — Dispatch refused the message");
    const unread = {
      author: quoteWords().includes("Replying to Planner"),
      excerpt: quoteWords().includes("Yes, it can."),
    };
    await act(async () => {
      conversation.resolve([
        {
          message: root,
          replies: [
            {
              ...answer,
              body: "",
              deleted_at: "2026-09-14T02:00:00Z",
              deleted_by: { id: "planner-session", kind: "session" },
            },
          ],
        },
      ]);
    });
    await waitFor(() => expect(quoteWords()).toContain("Deleted by"));
    expect({
      read: { excerpt: planner.textContent?.includes("Yes, it can.") },
      unread,
    }).toEqual({ read: { excerpt: false }, unread: { author: true, excerpt: false } });
  } finally {
    after.view.unmount();
    after.restore();
  }
});

// W6. A kept send belongs to the person who pressed it: a tab alice left a send in, that bob
// signs into, sends nothing of hers, shows no row for it, and drops what was kept.
test("a send alice left behind is not resumed for bob, and is dropped", async () => {
  const user = userEvent.setup();
  const alice = renderAgents();
  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    alice.createAgentMessage.mockReturnValueOnce(Promise.withResolvers<Message>().promise);
    const comment = within(planner).getByRole("textbox", { name: "Comment" });
    await type(user, comment, "Status please");
    // The composer's own form submit, which user-event has no form for.
    await act(async () => {
      fireEvent.submit(within(planner).getByRole("form", { name: "Comment composer" }));
    });
    await waitFor(() => expect(alice.createAgentMessage).toHaveBeenCalledTimes(1));
    // Her send is kept in the tab, so the check after the reload is of something that was there.
    expect(
      Array.from({ length: window.sessionStorage.length }, (_, index) =>
        window.sessionStorage.key(index)
      ).filter((name) => name?.startsWith("dispatch.write:"))
    ).toHaveLength(1);
  } finally {
    alice.view.unmount();
    alice.restore();
  }

  reloadTab();
  const bob = renderAgents();
  bob.whoAmI.mockResolvedValue({ event_head: "0", kind: "user", login: "bob" });
  act(() => {
    bob.queryClient.setQueryData(["whoami"], { event_head: "0", kind: "user", login: "bob" });
  });
  try {
    // The sign-in check `renderAgents` started still answers alice after the data above names
    // bob, and the page reads who is signed in again after that, so the shell is drawn for bob,
    // then alice, then bob, each person a shell of their own (`AuthGate`). The page asserted on is
    // the one drawn once the check has settled on bob, its card looked up there.
    await waitFor(() => {
      const check = bob.queryClient.getQueryState<{ login: string }>(["whoami"]);
      expect(check?.fetchStatus).toBe("idle");
      expect(check?.data?.login).toBe("bob");
    });
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    await expand(user, planner, "Planner");
    expect(bob.createAgentMessage).not.toHaveBeenCalled();
    expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument();
    expect(screen.queryByText("Status please")).not.toBeInTheDocument();
    expect(
      within(planner).getByRole<HTMLTextAreaElement>("textbox", { name: "Comment" }).value
    ).toBe("");
    // Alice's kept write is gone from the tab, not merely left unshown.
    await waitFor(() =>
      expect(
        Array.from({ length: window.sessionStorage.length }, (_, index) =>
          window.sessionStorage.key(index)
        ).filter((name) => name?.startsWith("dispatch.write:"))
      ).toEqual([])
    );
  } finally {
    bob.view.unmount();
    bob.restore();
  }
});

// W21. A send pressed while the browser is offline is tried, not parked: the attempt is made,
// the composer says Dispatch has not confirmed it once the deadline passes and offers Stop
// trying, and the message lands once the network is back. A mutation TanStack paused offline
// would make no attempt, start no deadline and offer no way out.
test("a send pressed offline goes late with Stop trying, and lands when the network returns", async () => {
  const online = onlineManager.isOnline();
  const page = await renderPlannerLiveView();
  page.createAgentMessage.mockRejectedValue(
    new NetworkError("/api/v1/agents/planner-session/messages", new TypeError("Failed to fetch"))
  );
  jest.useFakeTimers();
  const user = userOnFakeClock();

  try {
    onlineManager.setOnline(false);
    await sendFromLiveView(user, "Status please");
    expect(page.createAgentMessage).toHaveBeenCalledTimes(1);
    const held = screen.getByTestId("agent-send-held");
    expect(within(held).getByRole("status").textContent).toBe("Sending…");

    for (const wait of [1_000, 2_000, 4_000, 8_000, 15_000]) await jump(wait);
    expect(within(held).getByRole("status").textContent).toBe(KEYED_SEND_LATE_TEXT);
    expect(within(held).getByRole("button", { name: "Stop trying" })).toBeTruthy();
    expect(page.createAgentMessage.mock.calls.length).toBeGreaterThan(1);

    page.createAgentMessage.mockResolvedValueOnce(message("Status please"));
    onlineManager.setOnline(true);
    await tick(30_000);
    expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument();
    expect(new Set(messageKeys(page.createAgentMessage)).size).toBe(1);
  } finally {
    realClock();
    onlineManager.setOnline(online);
    page.view.unmount();
    page.restore();
  }
});

test("the Agents page marks an edited message and reads a deleted one as deleted", async () => {
  const user = userEvent.setup();
  const edited = message("Can this ship?", {
    edited_at: "2026-09-14T00:30:00Z",
    issue_key: "CORE-1",
  });
  const deletedReply = message("", {
    author: { id: "planner-session", kind: "session" },
    created_at: "2026-09-14T01:00:00Z",
    deleted_at: "2026-09-14T01:05:00Z",
    deleted_by: { id: "planner-session", kind: "session" },
    id: "reply-1",
    in_reply_to: "message-1",
  });
  const page = renderAgents({ messages: [{ message: edited, replies: [deletedReply] }] });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    await within(planner).findByText("Can this ship?");
    await waitFor(() => expect(planner.textContent).toContain("edited"));
    await waitFor(() => expect(planner.textContent).toContain("Deleted by"));
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A reply's quote prints its parent, so a parent its author edited carries ` · edited` in the
// quote as on its own byline, and a parent nobody edited carries none.
test("the Agents page marks a reply's quote of an edited parent, and not of a standing one", async () => {
  const user = userEvent.setup();
  const root = message("Can this ship?", {
    edited_at: "2026-09-14T00:30:00Z",
    issue_key: "CORE-1",
  });
  const answer = message("Yes, it can.", {
    author: { id: "planner-session", kind: "session" },
    created_at: "2026-09-14T01:00:00Z",
    id: "reply-1",
    in_reply_to: "message-1",
    issue_key: "CORE-1",
  });
  const thanks = message("Thanks.", {
    created_at: "2026-09-14T01:10:00Z",
    id: "reply-2",
    in_reply_to: "reply-1",
    issue_key: "CORE-1",
  });
  const page = renderAgents({ messages: [{ message: root, replies: [answer, thanks] }] });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    const turn = (id: string) => planner.querySelector(`[data-turn="message:${id}"]`);
    await waitFor(() =>
      expect(turn("reply-1")?.textContent).toContain("· edited — Can this ship?")
    );
    await waitFor(() => expect(turn("reply-2")?.textContent).toContain("— Yes, it can."));
    expect(turn("reply-2")?.textContent).not.toContain("edited");
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// A post its author deleted takes no reply (409 POST_DELETED), so the Agents row offers no Reply
// on one - the exchange's message, or a reply under it - and a standing reply keeps its own.
test("the Agents page offers no Reply on a deleted message, and a standing one keeps it", async () => {
  const user = userEvent.setup();
  const deleted = {
    deleted_at: "2026-09-14T02:00:00Z",
    deleted_by: { id: "alice", kind: "user" } as const,
  };
  const root = message("", { ...deleted, issue_key: "CORE-1" });
  const answer = message("Yes, it can.", {
    author: { id: "planner-session", kind: "session" },
    created_at: "2026-09-14T01:00:00Z",
    id: "reply-1",
    in_reply_to: "message-1",
    issue_key: "CORE-1",
  });
  const thanks = message("", {
    ...deleted,
    created_at: "2026-09-14T01:10:00Z",
    id: "reply-2",
    in_reply_to: "reply-1",
    issue_key: "CORE-1",
  });
  const page = renderAgents({ messages: [{ message: root, replies: [answer, thanks] }] });

  try {
    const planner = card(await screen.findByRole("region", { name: "Agents" }), "Planner");
    await expand(user, planner, "Planner");
    await within(planner).findByText("Yes, it can.");
    const turn = (id: string) => planner.querySelector(`[data-turn="message:${id}"]`);
    expect({
      answer: ownReplies(turn("reply-1")),
      exchange: ownReplies(turn("message-1")),
      thanks: ownReplies(turn("reply-2")),
    }).toEqual({ answer: 1, exchange: 0, thanks: 0 });
  } finally {
    page.view.unmount();
    page.restore();
  }
});

/** A long list of listed sessions, every one Idle and named in order, so the page's order is the
 *  fixture's own and what the window drew can be read off it. */
function manySessions(count: number): Agent[] {
  return Array.from({ length: count }, (_, index) => ({
    ...agents[1],
    last_activity: null,
    last_seen: now,
    session_id: `session-${String(index).padStart(2, "0")}`,
    title: `Session ${String(index).padStart(2, "0")}`,
  }));
}

/**
 * happy-dom has no layout engine: every box is zero and nothing scrolls. The windowed list reads
 * one box, its own top edge against the viewport, so this answers that one and leaves every
 * other at zero, where each row stands at the window's estimate (44 px) under a 768 px viewport.
 */
function scrollingList(): { restore: () => void; scrollTo: (offset: number) => void } {
  let listTop = 0;
  const boxes = spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(function box(
    this: Element
  ) {
    const top = this.matches("[data-agents-list]") ? listTop : 0;
    return {
      bottom: top,
      height: 0,
      left: 0,
      right: 0,
      toJSON: () => ({}),
      top,
      width: 0,
      x: 0,
      y: top,
    } as DOMRect;
  });
  return {
    restore: () => boxes.mockRestore(),
    scrollTo: (offset: number) => {
      listTop = -offset;
      // A scroll of the window, which user-event has no form for.
      act(() => {
        fireEvent.scroll(window);
      });
    },
  };
}

/** The rows the window has drawn, in the order the page draws them. */
function drawnRows(region: HTMLElement): HTMLElement[] {
  return [...region.querySelectorAll<HTMLElement>("[data-agent-row]:not([hidden])")];
}

// R7: the list draws the rows the screen holds and twelve either side, so a page of 600 sessions
// is the same work as one of 20. A row the window has not drawn is in no part of the page, which
// is what makes the saving; the scrollbar still measures the whole list.
test("the Agents page draws part of a long list, with its scrollbar measuring the whole", async () => {
  const listed = manySessions(60);
  const layout = scrollingList();
  const page = renderAgents({ listedAgents: listed });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await within(region).findByText("Session 00", { exact: true });
    expect(drawnRows(region).length).toBeGreaterThan(10);
    expect(drawnRows(region).length).toBeLessThan(listed.length);
    expect(region.querySelector('[data-agent-row="session-59"]')).toBeNull();
    // Sixty rows and four group headings at the estimate: the box the rows sit in is as tall as
    // the list, so the scrollbar reaches the last session rather than the last drawn row.
    expect(region.querySelector<HTMLElement>("[data-agents-list]")?.style.height).toBe(
      `${64 * 44}px`
    );
  } finally {
    layout.restore();
    page.view.unmount();
    page.restore();
  }
});

// INFRA-3135's review round 1, R10: the window draws a part of the list, so a screen reader that
// counted the drawn items would hear a list of twenty-odd where the page holds sixty-four, and no
// item would say where it sits. The box is a list, and each drawn item - a group's heading or a
// session's card - says how many items the whole list holds and its own place among them, drawn
// or not, before a scroll and after one.
test("the windowed list tells a screen reader how many items it holds and where each drawn one sits", async () => {
  const listed = manySessions(60);
  const layout = scrollingList();
  const page = renderAgents({ listedAgents: listed });
  // The page's order: each group's heading, with the sixty Idle sessions under theirs.
  const order = [
    "group:needs-you",
    "group:active",
    "group:idle",
    ...listed.map((agent) => agent.session_id),
    "group:quiet",
  ];
  /** The list's own items, as each says its place - its key, `aria-posinset`, `aria-setsize` -
   *  read by the roles a screen reader reads them by, which leave a hidden item out. */
  const places = () => {
    const region = screen.getByRole("region", { name: "Agents" });
    const list = within(region)
      .getAllByRole("list")
      .find((each) => each.matches("[data-agents-list]"));
    expect(list).toBeDefined();
    return within(list as HTMLElement)
      .getAllByRole("listitem")
      .filter((item) => item.parentElement === list)
      .map((item) => [
        item.getAttribute("data-row-key"),
        item.getAttribute("aria-posinset"),
        item.getAttribute("aria-setsize"),
      ]);
  };
  const expected = () =>
    places().map(([key]) => [key, String(order.indexOf(key ?? "") + 1), String(order.length)]);

  try {
    await within(await screen.findByRole("region", { name: "Agents" })).findByText("Session 00", {
      exact: true,
    });
    expect(places().length).toBeLessThan(order.length);
    expect(places()[0]).toEqual(["group:needs-you", "1", "64"]);
    expect(places()).toEqual(expected());
    layout.scrollTo(2_000);
    expect(places()[0]?.[1]).not.toBe("1");
    expect(places()).toEqual(expected());
  } finally {
    layout.restore();
    page.view.unmount();
    page.restore();
  }
});

// D1: an open row holds the reply target, the unread set and the composer's draft, so the window
// draws it wherever it has scrolled to. A plain window would unmount it with the scroll and the
// draft would be gone when the reader scrolled back.
test("a row the reader opened keeps its draft when the window scrolls past it", async () => {
  const user = userEvent.setup();
  const layout = scrollingList();
  const page = renderAgents({ listedAgents: manySessions(60) });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await within(region).findByText("Session 00", { exact: true });
    const opened = card(region, "Session 00");
    await expand(user, opened, "Session 00");
    const field = within(opened).getByRole("textbox", { name: "Comment" }) as HTMLTextAreaElement;
    await type(user, field, "Half a thought");

    layout.scrollTo(2_000);
    // A row nobody opened is gone once it scrolls out; the opened one is still there.
    expect(region.querySelector('[data-agent-row="session-05"]')).toBeNull();
    expect(region.querySelector('[data-agent-row="session-00"]')).not.toBeNull();

    layout.scrollTo(0);
    expect(card(region, "Session 00")).toBe(opened);
    expect(field.value).toBe("Half a thought");
  } finally {
    layout.restore();
    page.view.unmount();
    page.restore();
  }
});

// The Layout rule (`web/src/AGENTS.md`), point 6: a row's roles the reader opened past their
// "+N" stay open when the window stops drawing the row and draws it again. The row is not opened,
// so the window unmounts it with the scroll; the page, not the row, holds the roles' state.
test("a row's opened roles are still open when the window scrolls past the row and back", async () => {
  const user = userEvent.setup();
  const roles = Array.from({ length: 14 }, (_, index) => `role-${index + 1}`);
  const listed = manySessions(60).map((session, index) =>
    index === 5 ? { ...session, roles } : session
  );
  const layout = scrollingList();
  const page = renderAgents({ listedAgents: listed });
  const rolesOf = (region: HTMLElement) =>
    region.querySelector<HTMLElement>('[data-agent-row="session-05"] [data-layout-group="roles"]');

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await within(region).findByText("Session 05", { exact: true });
    await user.click(
      within(card(region, "Session 05")).getByRole("button", { name: "+4, show all 14 roles" })
    );
    expect(rolesOf(region)).toHaveAttribute("data-layout-open");
    // The press left the focus in the row, and the window keeps the focused row drawn: the focus
    // goes to another row's box first, so this row is one the window lets go of.
    act(() => {
      card(region, "Session 00").focus();
    });

    layout.scrollTo(2_000);
    // The row is gone from the page: nothing of it can hold the reader's choice.
    expect(region.querySelector('[data-agent-row="session-05"]')).toBeNull();

    layout.scrollTo(0);
    const group = rolesOf(region);
    expect(group).toHaveAttribute("data-layout-open");
    expect(within(group as HTMLElement).getByText("role-14")).toBeTruthy();
    expect(
      within(card(region, "Session 05")).getByRole("button", { name: "Show fewer roles" })
    ).toBeTruthy();
  } finally {
    layout.restore();
    page.view.unmount();
    page.restore();
  }
});

// The keys walk the page's list of sessions, not the rows in the DOM: at the bottom of the drawn
// range a walk over `[data-agent-row]` would stop dead, with no row left to step to.
test("j from the bottom of the drawn range reaches the next session and focuses its row", async () => {
  const user = userEvent.setup();
  const listed = manySessions(60);
  const layout = scrollingList();
  const page = renderAgents({ listedAgents: listed });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    await within(region).findByText("Session 00", { exact: true });
    const bottom = drawnRows(region).at(-1);
    const at = listed.findIndex((agent) => agent.session_id === bottom?.dataset.agentRow);
    const next = listed[at + 1]?.session_id;
    expect(next).toBeDefined();
    expect(region.querySelector(`[data-agent-row="${next}"]`)).toBeNull();

    act(() => bottom?.focus());
    expect(document.activeElement).toBe(bottom ?? null);
    await user.keyboard("j");

    const landed = region.querySelector(`[data-agent-row="${next}"]`);
    expect(landed).not.toBeNull();
    expect(document.activeElement).toBe(landed);
  } finally {
    layout.restore();
    page.view.unmount();
    page.restore();
  }
});

// A focus inside a row names that row as the one in hand, and a focus outside the list leaves the
// name standing (the page's `onFocus`). `j` asking for that same row then changed no state, so
// nothing re-rendered and nothing focused it: the reader pressed the key and stayed where they
// were.
test("j focuses the row it steps to when a focus inside that row named it last", async () => {
  const user = userEvent.setup();
  const page = renderAgents();

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const planner = card(region, "Planner");
    act(() => within(planner).getByRole("button", { name: "Pin Planner" }).focus());
    const search = within(region).getByRole("searchbox", { name: "Search agents" });
    act(() => search.focus());
    act(() => search.blur());
    expect(document.activeElement).toBe(document.body);

    await user.keyboard("j");

    expect(document.activeElement).toBe(planner);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// F2 item 3: the grouping, the group headings' counts and the row pills read `inbox.data ?? []`
// and the agent state `?? {}`, so a page whose agents had answered counted every session as
// needing nothing. A heading says how many rows it holds only once the reads that place a row
// in its group have answered.
test("a group heading draws no count until the reads that place a row in its group answer", async () => {
  const held = Promise.withResolvers<InboxRow[]>();
  const page = renderAgents({ inboxRows: held.promise });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    // The rows are listed: the agents read answered, and it is the inbox that is out.
    await within(region).findByRole("heading", { level: 2, name: "Planner" });
    for (const group of ["needs-you", "active", "idle", "quiet"]) {
      expect(screen.getByTestId(`agents-group-name-${group}`)).toBeDefined();
      expect(
        screen.queryByTestId(`agents-group-count-${group}`),
        `${group} counted before its reads answered`
      ).toBeNull();
    }

    held.resolve(inbox);
    await waitFor(() => expect(screen.getByTestId("agents-group-count-needs-you")).toBeDefined());
    expect(screen.getByTestId("agents-group-count-active").textContent).toMatch(/^\(\d+\)$/);
  } finally {
    page.view.unmount();
    page.restore();
  }
});

// The page's own agent row is a row of its list, as an Inbox row is of the Inbox. A session that
// ends takes its row away with no press of the reader's, a loss they did not cause, so the focus
// goes into no other agent's row, and the reader's next Space marks no agent they did not pick for
// broadcast.
test("an agent's session ending under the focus hands it to no other agent's row, and Space marks nobody", async () => {
  const user = userEvent.setup();
  const [alpha, bravo, charlie] = ["Alpha", "Bravo", "Charlie"].map((title) =>
    session({ last_seen: Date.now(), session_id: `${title.toLowerCase()}-session`, title })
  ) as [Agent, Agent, Agent];
  const page = renderAgents({ inboxRows: [], listedAgents: [alpha, bravo, charlie] });

  try {
    const region = await screen.findByRole("region", { name: "Agents" });
    const mark = within(region).getByRole("checkbox", { name: "Select Bravo for broadcast" });
    act(() => mark.focus());

    page.listAgents.mockResolvedValue([alpha, charlie]);
    await refetchAgents(page.queryClient);
    await waitFor(() => expect(mark).not.toBeInTheDocument());
    await afterFrameAndTasks();

    expect(document.activeElement?.closest("[data-agent-row]") ?? null).toBeNull();
    await user.keyboard(" ");
    const marks = within(region).getAllByRole("checkbox", { name: /^Select .* for broadcast$/ });
    expect(marks).toHaveLength(2);
    for (const each of marks) expect(each).not.toBeChecked();
  } finally {
    page.view.unmount();
    page.restore();
  }
});
