import {
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  jest,
  type Mock,
  spyOn,
  test,
} from "bun:test";
import type {
  AgentConversationRead,
  AgentInterruptResponse,
  AgentStreamCommand,
  AgentStreamFrame,
  AgentStreamSettingsReported,
  AgentStreamTurnFrame,
} from "@legion/contracts";
import {
  IDEMPOTENCY_KEY_TTL_MS,
  LIVE_SOCKET_MAX_AGE_CLOSE,
  NO_ROUTE_ROLLING_RELEASE_MESSAGE,
} from "@legion/contracts/dispatch-api-constants";
import {
  DISPATCH_LIVE_VIEW_MESSAGE_SOURCE,
  DISPATCH_MESSAGE_SOURCE_HEADER,
  DISPATCH_TIMING_HEADER,
  DISPATCH_TIMING_ID_HEADER,
} from "@legion/contracts/dispatch-api-limits";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  act,
  cleanup,
  // biome-ignore lint/style/noRestrictedImports: user-event's paste carries text, never files, and the row below pastes a picture into the live composer
  fireEvent,
  type RenderResult,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import type { UserEvent } from "@testing-library/user-event";
import userEvent from "@testing-library/user-event";
import type { ReactNode } from "react";
import { Link, MemoryRouter, Route, Routes, useParams } from "react-router-dom";

import { jump, onFakeClock, tick } from "../../__tests__/fake-clock";
import { heldNotDisabled } from "../../__tests__/held-press";
import {
  errorFrame,
  type FakeLiveSocket,
  type FakeLiveSockets,
  installFakeLiveSockets,
} from "../../__tests__/live-socket-harness";
import { messageCorrectionFields } from "../../__tests__/message-fixture";
import { answerAgentMessages, answerAgentStates, answerRoute } from "../../__tests__/send-answers";
import { userOnFakeClock } from "../../__tests__/user";
import {
  AGENT_LIST_REFILLING,
  ApiError,
  api,
  createApiClient,
  NetworkError,
} from "../../api/client";
import { useEventFeed } from "../../api/event-feed";
import { liveSocketFor } from "../../api/live-socket";
import type { Agent, Message, UserAgentStates } from "../../api/types";
import * as browserTimings from "../../lib/browser-timings";
import * as rum from "../../lib/rum";
import { newSendKey } from "../../lib/send-key";
import { TIMING_MARK } from "../../lib/timing-contract";
import { messageDeliveryFields } from "../agents/delivery-fixture";
import { heldSends } from "../conversation/held-sends";
import { agentSend } from "../conversation/held-sends-fixture";
import { thePageLeftItThere } from "../doc/readers-place";
import { warmMarkdownRenderer } from "../refs/markdown-engine";
import { AgentWorkspaceNavigation } from "../refs/WorkspaceLink";
import { DIALOG_RETURN_ATTRIBUTE, useDialog } from "../shell/useDialog";
import { Sidebar } from "../sidebar/Sidebar";
import {
  KEYED_SEND_ATTEMPT_MS,
  SEND_DEADLINE_MS,
  SendStoppedError,
  stoppedWriteNote,
} from "../writes/keyed-write";
import { writesOf } from "../writes/write-store";
import { KEYED_SEND_LATE_TEXT } from "../writes/write-words";
import {
  AgentConversationPage,
  LEFT_LIST_TEXT,
  LEFT_LIST_WORDS,
  MISSED_HEARTBEATS_TEXT,
  NOT_ANSWERING_EMPTY_TEXT,
  NOT_ANSWERING_NOTICE,
  NOTHING_YET_TEXT,
} from "./AgentConversationPage";
import { useAgentWorkspace } from "./agent-workspace";
import { liveViewsOf } from "./live-views";

/** What each attempt of the live view's send is held to, beside the message it carries: its own
 *  deadline, nothing that would cut it short once it is out, and the key that names the press. */
const keyedAttempt = expect.objectContaining({
  deadlineMs: KEYED_SEND_ATTEMPT_MS,
  key: expect.any(String),
});

/** The key each send carried (`Idempotency-Key`), in order. */
function sentKeys(createAgentMessage: Mock<typeof api.createAgentMessage>): string[] {
  return createAgentMessage.mock.calls.map(([, , bounds]) => bounds.key);
}

/** Each attempt's destination, input, write bounds and optional source marker. */
function sentAttempts(createAgentMessage: Mock<typeof api.createAgentMessage>) {
  return createAgentMessage.mock.calls.map(([session, input, bounds, source]) => [
    session,
    input,
    bounds,
    source,
  ]);
}

/** The agent message requests' sources before `answerAgentMessages` drops the field. */
function agentMessageSources(send: Mock<typeof api.send>) {
  return send.mock.calls
    .filter(
      ([{ method, path }]) =>
        method === "POST" && /^\/api\/v1\/agents\/[^/]+\/messages$/u.test(path)
    )
    .map(([request]) => request.messageSource);
}

const SESSION = "01a0e090-4848-7473-acc5-fc96e6a646d3";

/** A second live session, for the rows that move the one mounted live view between two. */
const OTHER = "01a0e0c1-0000-7000-8000-00000000b442";

const agent: Agent = {
  capabilities: ["aside", "btw", "steer"],
  dir: "/workspaces/planner",
  host: "planner-host",
  last_activity: null,
  last_seen: Date.now(),
  machine_id: "planner-host",
  open_asks: 0,
  roles: [],
  session_id: SESSION,
  state: "live",
  title: "Planner",
};

function message(id: string, body: string, overrides: Partial<Message> = {}): Message {
  return {
    author: { id: "sami", kind: "user" },
    body,
    broadcast_id: null,
    created_at: "2026-09-27T21:16:15Z",
    deliveries: [],
    ...messageCorrectionFields(),
    id,
    in_reply_to: null,
    issue_key: null,
    reply_block: null,
    target: `session:${SESSION}`,
    ...overrides,
  };
}

const conversation: AgentConversationRead[] = [
  {
    message: message("m1", "Where is the dashboard?"),
    replies: [
      message("r1", "Switching to it now.", {
        author: { id: SESSION, kind: "session" },
        created_at: "2026-09-27T21:17:16Z",
        in_reply_to: "m1",
      }),
      message("r2", "Done: it is at /dash.", {
        author: { id: SESSION, kind: "session" },
        created_at: "2026-09-27T21:20:28Z",
        in_reply_to: "r1",
      }),
    ],
  },
];

const spies: { mockRestore: () => void }[] = [];
const clients: QueryClient[] = [];
let sockets: FakeLiveSockets;

// A held send's words and a reply are Markdown (`MarkdownBody`), drawn by the lazy Markdown
// engine, and several rows read them as soon as their turn shows, some on the fake clock, where
// the engine's load cannot land. The rows run in random order, so the file loads the engine
// before its first row, whichever row that is.
beforeAll(async () => {
  await warmMarkdownRenderer();
});

beforeEach(() => {
  sockets = installFakeLiveSockets();
});

afterEach(() => {
  cleanup();
  for (const spy of spies.splice(0)) spy.mockRestore();
  for (const client of clients.splice(0)) {
    liveViewsOf(client).signOut("sami");
    liveSocketFor(client).close();
  }
  window.sessionStorage.removeItem("dispatch.agents.open:sami");
  window.sessionStorage.removeItem("dispatch.agents.last-live:sami");
  sockets.restore();
});

/** A query client whose live socket the teardown closes. */
function newClient(): QueryClient {
  const client = new QueryClient({
    defaultOptions: { queries: { gcTime: 0, retry: false, staleTime: 0 } },
  });
  clients.push(client);
  return client;
}

/** Dispatch's reads, signed in as sami, with `agents` the live sessions. */
function mockDispatch({
  agentState,
  agents,
  messages,
  putAgentState,
}: {
  agentState: UserAgentStates;
  /** The live sessions, or an Error the agent registry read rejects with. */
  agents: Agent[] | Error;
  messages: () => AgentConversationRead[] | Promise<AgentConversationRead[]>;
  putAgentState: Mock<typeof api.putAgentState>;
}): void {
  const listAgents = spyOn(api, "listAgents");
  if (agents instanceof Error) {
    listAgents.mockRejectedValue(agents);
  } else {
    listAgents.mockResolvedValue(agents);
  }
  spies.push(
    spyOn(api, "whoAmI").mockResolvedValue({ event_head: "0", kind: "user", login: "sami" }),
    listAgents,
    spyOn(api, "listAgentMessages").mockImplementation(async () => messages()),
    spyOn(api, "getMyAgentState").mockResolvedValue(agentState),
    spyOn(api, "getInbox").mockResolvedValue([]),
    spyOn(api, "listIssues").mockResolvedValue([]),
    spyOn(api, "listProjects").mockResolvedValue([]),
    putAgentState
  );
}

/** The page as the shell mounts it: the session the address names, in front, keyed by that
 *  session, so a move to another one mounts a page of its own as `MountedLiveViews` does. These
 *  rows are the page's own; the shell's host of the mounted views is tested beside it. */
function LiveView(): ReactNode {
  const { sessionId = "" } = useParams<{ sessionId: string }>();
  return <AgentConversationPage front key={sessionId} sessionId={sessionId} />;
}

function EventFeed(): null {
  useEventFeed();
  return null;
}

function ConversationFixture({ sidebar, links }: { sidebar: boolean; links: boolean }): ReactNode {
  const workspace = useAgentWorkspace("sami", false);
  return (
    <AgentWorkspaceNavigation.Provider value={workspace.navigation}>
      {sidebar ? <Sidebar user={{ event_head: "0", kind: "user", login: "sami" }} /> : null}
      {links ? <SessionLinks /> : null}
      <Routes>
        <Route element={<LiveView />} path="/agents/:sessionId/live" />
      </Routes>
    </AgentWorkspaceNavigation.Provider>
  );
}

/** Session `session`'s live view on `queryClient`, beside the navigation when `sidebar`. */
function renderPage(
  queryClient: QueryClient,
  session: string,
  sidebar = false,
  links = false,
  events = false
): RenderResult {
  return render(
    <MemoryRouter initialEntries={[`/agents/${session}/live`]}>
      <QueryClientProvider client={queryClient}>
        {events ? <EventFeed /> : null}
        <ConversationFixture links={links} sidebar={sidebar} />
      </QueryClientProvider>
    </MemoryRouter>
  );
}

/** The id of session `session`'s live view subscription, as the page last sent it on `socket`. */
function agentSubscription(socket: FakeLiveSocket, session = SESSION): string {
  const sent = socket
    .subscribes()
    .filter((frame) => frame.view.kind === "agent" && frame.view.session_id === session)
    .at(-1);
  if (sent === undefined) throw new Error(`no live view of ${session} was subscribed`);
  return sent.sub;
}

/** Dispatch answering a live view's subscription on `socket`, as it does each time the page sends
 *  it: whether the session answers the relay, then the session's replay when it holds any. */
function answer(
  socket: FakeLiveSocket,
  frames: readonly AgentStreamFrame[],
  session = SESSION,
  responding = true
): void {
  const sub = agentSubscription(socket, session);
  act(() => {
    socket.receive({ type: "agent", sub, event: "responder", data: { responding, v: 1 } });
    if (frames.length > 0) {
      socket.receive({
        type: "agent",
        sub,
        event: "replay",
        data: { earlier: null, frames, session_id: session, v: 1 },
      });
    }
  });
}

/**
 * The live view for SESSION, signed in as sami, beside the navigation that carries the unread
 * badge, as the app lays them out. The relayed stream says whether the session answers when
 * `responding` is given, answers with `replay`, and then stays open; with no replay the session
 * sends none, so everything shown comes from Dispatch. With `other`, the session list holds a
 * second session, OTHER ("Reviewer"), whose stream answers with its own replay, and
 * `SessionLinks` moves the one mounted live view between the two as the app's links do.
 */
function renderLiveView({
  agentState,
  agents,
  capabilities = agent.capabilities ?? [],
  events,
  messages,
  other,
  putAgentState,
  replay,
  responding,
}: {
  agentState: UserAgentStates;
  /** What the agent list answers in place of SESSION alone: another list, or a failure. */
  agents?: Agent[] | Error;
  capabilities?: string[];
  events?: boolean;
  messages: AgentConversationRead[] | Promise<AgentConversationRead[]>;
  other?: { replay?: AgentStreamFrame[] };
  putAgentState: Mock<typeof api.putAgentState>;
  replay?: AgentStreamFrame[];
  responding?: boolean;
}): QueryClient & LiveView {
  let thread = messages;
  mockDispatch({
    agentState,
    agents: agents ?? [
      { ...agent, capabilities },
      ...(other === undefined ? [] : [{ ...agent, session_id: OTHER, title: "Reviewer" }]),
    ],
    messages: () => thread,
    putAgentState,
  });
  const queryClient = newClient();
  renderPage(queryClient, SESSION, true, other !== undefined, events);
  let socket: FakeLiveSocket | undefined;
  if (replay !== undefined || responding !== undefined) {
    socket = sockets.latest();
    act(() => socket?.open());
    answer(socket, replay ?? [], SESSION, responding ?? true);
  }
  return Object.assign(queryClient, {
    frame: (frame: AgentStreamFrame) => {
      const open = socket ?? sockets.latest();
      const subscribed = open
        .subscribes()
        .filter((entry) => entry.view.kind === "agent")
        .at(-1);
      if (subscribed === undefined) throw new Error("no live agent subscription");
      act(() => {
        open.receive({ type: "agent", sub: subscribed.sub, event: "frame", data: frame });
      });
    },
    respond: (responding: boolean) => answer(socket ?? sockets.latest(), [], SESSION, responding),
    storeThread: async (next: AgentConversationRead[]) => {
      thread = next;
      await act(async () => {
        await queryClient.invalidateQueries({ queryKey: ["agents", SESSION, "messages"] });
      });
    },
  });
}

/** What a test does to a rendered live view after it opened. */
interface LiveView {
  frame: (frame: AgentStreamFrame) => void;
  /** The relay's next answer to whether the session answers on its control subject. */
  respond: (responding: boolean) => void;
  storeThread: (messages: AgentConversationRead[]) => Promise<void>;
}

const RUNNING_TURN = {
  kind: "turn",
  running: true,
  seq: 2,
  stoppable: true,
  turnId: "turn-1",
  v: 1,
} as const satisfies AgentStreamTurnFrame;

const NEXT_TURN = { ...RUNNING_TURN, seq: 3, turnId: "turn-2" } as const;
const IDLE_TURN = { kind: "turn", running: false, seq: 3, stoppable: true, v: 1 } as const;
const STOPPED = {
  outcome: "stopped",
  turn_id: RUNNING_TURN.turnId,
  withdrawn: [],
} satisfies AgentInterruptResponse;
const NO_STOP_ANSWER = new ApiError(409, {
  code: "AGENT_NO_ANSWER",
  error: "no answer from session",
});

function openStopView(options: Partial<Parameters<typeof renderLiveView>[0]> = {}): LiveView {
  return renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    responding: true,
    ...options,
  });
}

/** The page sends a declared request through the store. Route that request to the same client
 *  method a direct caller would use, with its path parameter, body and keyed bounds. */
function mockInterrupt() {
  const interrupt = spyOn(api, "interruptAgent");
  spies.push(interrupt);
  answerRoute<typeof api.interruptAgent>("POST", "/api/v1/agents/*/interrupts").mockImplementation(
    (...args) => api.interruptAgent(...args)
  );
  return interrupt;
}

function heldInterrupt() {
  const answer = Promise.withResolvers<AgentInterruptResponse>();
  const interrupt = mockInterrupt().mockReturnValue(answer.promise);
  return { answer, interrupt };
}

function stopButton(): HTMLElement {
  return within(screen.getByTestId("agent-composer")).getByRole("button", { name: "Stop" });
}

function noStopButton(): void {
  const composer = within(screen.getByTestId("agent-composer"));
  expect(composer.queryByRole("button", { name: "Stop" })).not.toBeInTheDocument();
  expect(composer.queryByRole("button", { name: "Stopping…" })).not.toBeInTheDocument();
}

function taggedTurn(id: string, text: string, at = "2026-09-27T21:16:15Z"): AgentStreamFrame {
  return {
    kind: "message",
    message: {
      at: Date.parse(at),
      dispatchMessageId: id,
      id: `stream-${id}`,
      parts: [{ text, type: "text" }],
      role: "user",
      streaming: false,
    },
    seq: 1,
    v: 1,
  };
}

function withdrawnRead(id: string, body: string, sessionId = SESSION): AgentConversationRead {
  return {
    message: message(id, body, {
      deliveries: [
        {
          ...messageDeliveryFields(),
          accepted_as: "user_turn",
          accepted_at: "2026-09-27T21:16:16Z",
          attempt: 1,
          created_at: "2026-09-27T21:16:15Z",
          delivery: "steer",
          envelope_id: `envelope-${id}`,
          error: null,
          message_id: id,
          reply_id: null,
          session_id: sessionId,
          state: "sent",
          withdrawn_at: "2026-09-27T21:16:17Z",
        },
      ],
    }),
    replies: [],
  };
}

describe("Stop", () => {
  test("1: a replay with no turn frame explains why there is no Stop", async () => {
    openStopView({ replay: [taggedTurn("history", "Earlier conversation")] });
    const reason = await screen.findByTestId("agent-stop-unavailable");
    noStopButton();
    expect(reason.textContent).toBe(
      "This session does not report its turns, so Dispatch cannot stop it."
    );
  });

  test("1: a commands frame also proves the session answered without reporting a turn", async () => {
    const view = openStopView();
    view.frame({ commands: [], kind: "commands", seq: 1, v: 1 });
    const reason = await screen.findByTestId("agent-stop-unavailable");
    noStopButton();
    expect(reason.textContent).toContain("does not report its turns");
  });

  test("2: a responder signal without a replay shows no Stop or reason", async () => {
    openStopView();
    await waitFor(() => expect(connectionStatus()).toEqual(["Live"]));
    noStopButton();
    expect(screen.queryByTestId("agent-stop-unavailable")).not.toBeInTheDocument();
  });

  test("3: a session that does not answer shows the existing silence line, not Stop", async () => {
    openStopView({ responding: false });
    const empty = await screen.findByTestId("agent-thread-empty");
    noStopButton();
    expect(empty.textContent).toBe(NOT_ANSWERING_EMPTY_TEXT);
    expect(screen.queryByTestId("agent-stop-unavailable")).not.toBeInTheDocument();
  });

  test("4: a running stoppable turn frame shows Stop beside Send", async () => {
    const view = openStopView();
    view.frame(RUNNING_TURN);
    const send = within(screen.getByTestId("agent-composer")).getByRole("button", { name: "Send" });
    const stop = await screen.findByRole("button", { name: "Stop" });
    expect(stop.parentElement).toBe(send.parentElement);
  });

  test("5: a running turn that cannot be stopped shows the session's reason", async () => {
    const reason = "This session can stop a turn only at its terminal.";
    const view = openStopView();
    view.frame({ ...RUNNING_TURN, stoppable: false, reason });
    const unavailable = await screen.findByTestId("agent-stop-unavailable");
    noStopButton();
    expect(unavailable.textContent).toBe(reason);
  });

  test("6: a turn ending removes Stop without a reason line", async () => {
    const view = openStopView({ replay: [RUNNING_TURN] });
    await screen.findByRole("button", { name: "Stop" });
    view.frame(IDLE_TURN);
    noStopButton();
    expect(screen.queryByTestId("agent-stop-unavailable")).not.toBeInTheDocument();
  });

  test("7: Stop names the shown turn and is busy independently of Send", async () => {
    const { answer, interrupt } = heldInterrupt();
    const first = Promise.withResolvers<Message>();
    const send = spyOn(api, "createAgentMessage")
      .mockReturnValueOnce(first.promise)
      .mockResolvedValueOnce(message("second", "A message during Stop"));
    spies.push(send);
    const user = userEvent.setup();
    openStopView({ replay: [RUNNING_TURN] });
    await waitFor(() =>
      expect(screen.getByRole("combobox", { name: "Delivery mode" })).toHaveValue("steer")
    );

    await sendFromLiveView(user, "A message before Stop");
    await waitFor(() => expect(send).toHaveBeenCalledTimes(1));
    await user.click(stopButton());
    await waitFor(() =>
      expect(interrupt).toHaveBeenCalledWith(SESSION, { turn_id: "turn-1" }, keyedAttempt)
    );
    expect(screen.getByRole("button", { name: "Stopping…" })).toHaveAttribute(
      "aria-disabled",
      "true"
    );
    await sendFromLiveView(user, "A message during Stop");
    expect(screen.getByPlaceholderText(/delivered as Send/)).toHaveValue("");
    await act(async () => first.resolve(message("first", "A message before Stop")));
    await waitFor(() =>
      expect(send).toHaveBeenLastCalledWith(
        SESSION,
        { body: "A message during Stop", delivery: "steer" },
        keyedAttempt,
        DISPATCH_LIVE_VIEW_MESSAGE_SOURCE
      )
    );
    expect(interrupt).toHaveBeenCalledTimes(1);
    await act(async () => answer.resolve(STOPPED));
    expect(await screen.findByTestId("agent-stop-outcome")).toHaveTextContent("The turn stopped.");
  });

  test("8: two Stop presses before React renders busy produce one request", async () => {
    const { answer, interrupt } = heldInterrupt();
    openStopView({ replay: [RUNNING_TURN] });
    const stop = stopButton();
    act(() => {
      stop.click();
      stop.click();
    });
    await screen.findByRole("button", { name: "Stopping…" });
    await act(async () => answer.resolve(STOPPED));
    await screen.findByTestId("agent-stop-outcome");
    expect(interrupt).toHaveBeenCalledTimes(1);
  });

  test("9: stopped is shown even when the session withdrew nothing", async () => {
    mockInterrupt().mockResolvedValue(STOPPED);
    openStopView({ replay: [RUNNING_TURN] });
    await userEvent.setup().click(stopButton());
    expect(await screen.findByTestId("agent-stop-outcome")).toHaveTextContent("The turn stopped.");
    expect(screen.queryByText("Not run")).not.toBeInTheDocument();
  });

  test("10: stopped refetches and marks a stored message and a streamed turn once each", async () => {
    mockInterrupt().mockResolvedValue({ ...STOPPED, withdrawn: ["stored", "streamed"] });
    const command = "!echo hello";
    const view = openStopView({
      messages: [
        { message: message("stored", "Stored message"), replies: [] },
        { message: message("streamed", command), replies: [] },
      ],
    });
    view.frame(taggedTurn("streamed", `${command}\n\n\`\`\`\nThe streamed shell report.\n\`\`\``));
    view.frame(RUNNING_TURN);
    await screen.findByText("Stored message");
    expect(screen.queryByText("Not run")).not.toBeInTheDocument();
    const read = api.listAgentMessages as Mock<typeof api.listAgentMessages>;
    const before = read.mock.calls.length;
    read.mockResolvedValue([
      withdrawnRead("stored", "Stored message"),
      withdrawnRead("streamed", command),
    ]);

    await userEvent.setup().click(stopButton());
    expect(await screen.findAllByText("Not run")).toHaveLength(2);
    expect(read).toHaveBeenCalledTimes(before + 1);
    const turns = screen.getAllByTestId("agent-message-user");
    expect(turns).toHaveLength(2);
    for (const turn of turns) {
      expect(within(turn).getByRole("button", { name: "Send again" })).toBeInTheDocument();
    }
    expect(screen.getByText("The streamed shell report.")).toBeInTheDocument();
  });

  test("11: a new viewer sees Not run and Send again without pressing Stop", async () => {
    const fromOtherSession = withdrawnRead("m2", "Queued from another session");
    openStopView({
      messages: [
        withdrawnRead("m1", "Queued for the session"),
        {
          ...fromOtherSession,
          message: { ...fromOtherSession.message, author: { id: OTHER, kind: "session" } },
        },
      ],
    });
    for (const testId of ["agent-message-user", "agent-message-other"]) {
      const turn = within(await screen.findByTestId(testId));
      expect(turn.getByText("Not run")).toBeInTheDocument();
      expect(turn.getByRole("button", { name: "Send again" })).toBeInTheDocument();
    }
    expect(screen.queryByTestId("agent-stop-outcome")).not.toBeInTheDocument();
  });

  test("12: a withdrawal for another session does not mark this one", async () => {
    openStopView({ messages: [withdrawnRead("m1", "Sent to another session", OTHER)] });
    await screen.findByText("Sent to another session");
    expect(screen.queryByText("Not run")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Send again" })).not.toBeInTheDocument();
  });

  test("a later attempt to the same session clears Not run from its streamed turn", async () => {
    const command = "!echo hello";
    const read = withdrawnRead("m1", command);
    const [first] = read.message.deliveries ?? [];
    if (first === undefined) throw new Error("Expected a withdrawn delivery attempt");
    const view = openStopView({ messages: [read] });
    expect(await screen.findByText("Not run")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Send again" })).toBeInTheDocument();

    const { withdrawn_at: _withdrawnAt, ...prior } = first;
    const second = {
      ...prior,
      accepted_at: "2026-09-27T21:16:19Z",
      attempt: 2,
      created_at: "2026-09-27T21:16:18Z",
      envelope_id: "envelope-m1-retry",
    };
    await view.storeThread([
      { ...read, message: { ...read.message, deliveries: [first, second] } },
    ]);
    view.frame(
      taggedTurn(
        "m1",
        `${command}\n\n\`\`\`\nThe retried shell report.\n\`\`\``,
        "2026-09-27T21:16:20Z"
      )
    );

    expect(await screen.findByText("The retried shell report.")).toBeInTheDocument();
    expect(screen.getAllByTestId("agent-message-user")).toHaveLength(1);
    expect(screen.queryByText("Not run")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Send again" })).not.toBeInTheDocument();
  });

  test("13: message.withdrawn from this session refreshes an open viewer's marks", async () => {
    openStopView({
      events: true,
      messages: [{ message: message("m1", "Queued for the session"), replies: [] }],
    });
    await screen.findByText("Queued for the session");
    expect(screen.queryByText("Not run")).not.toBeInTheDocument();
    const read = api.listAgentMessages as Mock<typeof api.listAgentMessages>;
    const before = read.mock.calls.length;
    read.mockResolvedValue([withdrawnRead("m1", "Queued for the session")]);
    const socket = sockets.latest();
    const { sub } = socket.subscribed("events");
    act(() => {
      socket.receive({ type: "events_start", sub, since: "0", replay_complete: true });
      socket.receive({
        type: "event",
        sub,
        id: "1",
        event: {
          actor: { id: "sami", kind: "user" },
          created_at: "2026-09-27T21:16:17Z",
          id: 1,
          issue_key: null,
          notify: false,
          payload: {
            attempt: 1,
            message_id: "m1",
            session_id: SESSION,
            target: `session:${SESSION}`,
            turn_id: "turn-1",
          },
          seq: 1,
          type: "message.withdrawn",
        },
      });
    });
    expect(await screen.findByText("Not run")).toBeInTheDocument();
    expect(read).toHaveBeenCalledTimes(before + 1);
    expect(screen.queryByTestId("agent-stop-outcome")).not.toBeInTheDocument();
  });

  test("14: Send again double-pressed sends the stored body once in the current mode", async () => {
    const first = Promise.withResolvers<Message>();
    const send = spyOn(api, "createAgentMessage")
      .mockReturnValueOnce(first.promise)
      .mockResolvedValueOnce(message("sent-again", "Queued for the session"));
    spies.push(send);
    openStopView({ messages: [withdrawnRead("m1", "Queued for the session")] });
    const user = userEvent.setup();
    const mode = screen.getByRole("combobox", { name: "Delivery mode" });
    await waitFor(() => expect(mode).toHaveValue("steer"));
    await user.selectOptions(mode, "aside");
    const again = await screen.findByRole("button", { name: "Send again" });
    act(() => {
      again.click();
      again.click();
    });
    // A Send again is a live-view send, so it names the live view as its source.
    await waitFor(() =>
      expect(send).toHaveBeenCalledWith(
        SESSION,
        { body: "Queued for the session", delivery: "aside" },
        keyedAttempt,
        DISPATCH_LIVE_VIEW_MESSAGE_SOURCE
      )
    );
    expect(send).toHaveBeenCalledTimes(1);
    await act(async () => first.resolve(message("new-message", "Queued for the session")));
    await waitFor(() => expect(again).not.toHaveAttribute("aria-disabled"));
    expect(send).toHaveBeenCalledTimes(1);
    await user.click(again);
    await waitFor(() => expect(send).toHaveBeenCalledTimes(2));
    const [key, next] = sentKeys(send);
    expect(next).not.toBe(key);
  });

  test("Send again times its original press once and keeps the live-view source", async () => {
    const answer = Promise.withResolvers<Response>();
    const fetchSend = jest.fn((_input: RequestInfo | URL, _init?: RequestInit) => answer.promise);
    const client = createApiClient(fetchSend);
    const send = spyOn(api, "createAgentMessage").mockImplementation((...args) =>
      client.createAgentMessage(...args)
    );
    const begin = spyOn(browserTimings, "beginNamedPress");
    spies.push(
      send,
      begin,
      spyOn(rum, "rumTracking").mockReturnValue(true),
      spyOn(rum, "rumMark").mockImplementation(() => {}),
      spyOn(rum, "setRumUser").mockReturnValue("changed"),
      spyOn(rum, "startRumView").mockImplementation(() => {})
    );
    const originalURL = location.href;
    const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
    Object.defineProperty(document, "hidden", { configurable: true, value: false });
    const path = `/agents/${SESSION}/live`;
    history.replaceState(null, "", path);
    browserTimings.startBrowserVisit(path, "/agents/:sessionId/live", "live", undefined);
    try {
      openStopView({ messages: [withdrawnRead("m1", "Queued for the session")] });
      const again = await screen.findByRole("button", { name: "Send again" });
      const press = new MouseEvent("click", { bubbles: true, cancelable: true, button: 0 });
      const duplicate = new MouseEvent("click", { bubbles: true, cancelable: true, button: 0 });
      // Match the trusted browser events used by the other named-press UI regressions.
      Object.defineProperty(press, "isTrusted", { value: true });
      Object.defineProperty(duplicate, "isTrusted", { value: true });
      act(() => {
        again.dispatchEvent(press);
        again.dispatchEvent(duplicate);
      });
      await waitFor(() => expect(fetchSend).toHaveBeenCalledTimes(1));
      expect(send).toHaveBeenCalledTimes(1);
      expect(begin).toHaveBeenCalledTimes(1);
      expect(begin).toHaveBeenCalledWith(TIMING_MARK.liveSend, press);
      const headers = new Headers(fetchSend.mock.calls[0]?.[1]?.headers);
      expect(headers.get(DISPATCH_TIMING_HEADER)).toBe("1");
      expect(headers.get(DISPATCH_MESSAGE_SOURCE_HEADER)).toBe(DISPATCH_LIVE_VIEW_MESSAGE_SOURCE);
      await act(async () =>
        answer.resolve(
          Response.json(message("00000000-0000-4000-8000-000000000001", "Queued for the session"), {
            headers: { [DISPATCH_TIMING_ID_HEADER]: "6b8adbc8-9422-4055-9250-4d858c646d17" },
            status: 201,
          })
        )
      );
      await waitFor(() => expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument());
    } finally {
      browserTimings.identifyBrowserUser(undefined);
      history.replaceState(null, "", originalURL);
      if (hidden === undefined) Reflect.deleteProperty(document, "hidden");
      else Object.defineProperty(document, "hidden", hidden);
    }
  });

  test("15: nothing to stop is shown", async () => {
    mockInterrupt().mockResolvedValue({ outcome: "nothing_to_stop", turn_id: "turn-1" });
    openStopView({ replay: [RUNNING_TURN] });
    await userEvent.setup().click(stopButton());
    expect(await screen.findByTestId("agent-stop-outcome")).toHaveTextContent(
      "There was nothing to stop."
    );
  });

  test("16: cannot stop shows the reason the session supplied", async () => {
    const reason = "This turn cannot be stopped at this point.";
    mockInterrupt().mockResolvedValue({ outcome: "cannot_stop", reason, turn_id: "turn-1" });
    openStopView({ replay: [RUNNING_TURN] });
    await userEvent.setup().click(stopButton());
    expect(await screen.findByTestId("agent-stop-outcome")).toHaveTextContent(reason);
  });

  test("17: AGENT_NO_ANSWER warns the turn may still stop and does not retry", async () => {
    const interrupt = mockInterrupt().mockRejectedValue(NO_STOP_ANSWER);
    const view = openStopView({ replay: [RUNNING_TURN] });
    await onFakeClock(async () => {
      await userOnFakeClock().click(stopButton());
      await tick(2_000);
      expect(screen.getByTestId("agent-stop-outcome")).toHaveTextContent(
        "The session did not answer. The turn may still stop."
      );
      expect(interrupt).toHaveBeenCalledTimes(1);
      view.frame(IDLE_TURN);
      expect(screen.getByTestId("agent-stop-outcome")).toHaveTextContent("The turn has ended.");
      expect(interrupt).toHaveBeenCalledTimes(1);
    });
  });

  test("17: AGENT_NO_ANSWER with no_responder is final and never warns of a late stop", async () => {
    const fetch = jest.fn(async () =>
      Response.json(
        { code: "AGENT_NO_ANSWER", error: "no answer from session", cause: "no_responder" },
        { status: 409 }
      )
    );
    const client = createApiClient(fetch);
    const interrupt = mockInterrupt().mockImplementation(client.interruptAgent.bind(client));
    const view = openStopView({ replay: [RUNNING_TURN] });
    await userEvent.setup().click(stopButton());
    const outcome = await screen.findByTestId("agent-stop-outcome");
    expect(outcome).toHaveTextContent("The stop reached no session. Nothing stopped.");
    expect(screen.queryByText(/The turn may still stop/)).not.toBeInTheDocument();
    expect(interrupt).toHaveBeenCalledTimes(1);
    expect(fetch).toHaveBeenCalledTimes(1);
    view.frame(IDLE_TURN);
    expect(screen.getByTestId("agent-stop-outcome")).toHaveTextContent(
      "The stop reached no session. Nothing stopped."
    );
    view.frame({ ...NEXT_TURN, seq: 4 });
    expect(screen.getByTestId("agent-stop-outcome")).toHaveTextContent(
      "The stop reached no session. Nothing stopped."
    );
    expect(screen.queryByText(/The turn may still stop/)).not.toBeInTheDocument();
    expect(interrupt).toHaveBeenCalledTimes(1);
    expect(fetch).toHaveBeenCalledTimes(1);
  });

  for (const [name, cause] of [
    ["timeout", "timeout"],
    ["unreadable", "unreadable"],
    ["no cause", undefined],
    ["an unknown cause", "future"],
    ["a non-text cause", null],
  ] as const) {
    test(`17: AGENT_NO_ANSWER with ${name} preserves the warning and idle-frame transition`, async () => {
      const fetch = jest.fn(async () =>
        Response.json(
          { code: "AGENT_NO_ANSWER", error: "no answer from session", cause },
          { status: 409 }
        )
      );
      const client = createApiClient(fetch);
      const interrupt = mockInterrupt().mockImplementation(client.interruptAgent.bind(client));
      const view = openStopView({ replay: [RUNNING_TURN] });
      await userEvent.setup().click(stopButton());
      const outcome = await screen.findByTestId("agent-stop-outcome");
      expect(outcome).toHaveTextContent("The session did not answer. The turn may still stop.");
      expect(interrupt).toHaveBeenCalledTimes(1);
      expect(fetch).toHaveBeenCalledTimes(1);
      view.frame(IDLE_TURN);
      expect(screen.getByTestId("agent-stop-outcome")).toHaveTextContent("The turn has ended.");
      expect(interrupt).toHaveBeenCalledTimes(1);
      expect(fetch).toHaveBeenCalledTimes(1);
    });
  }

  test("17: a different 4xx is also final and shows Dispatch's refusal", async () => {
    const error = "You cannot stop this session.";
    const interrupt = mockInterrupt().mockRejectedValue(new ApiError(403, { error }));
    openStopView({ replay: [RUNNING_TURN] });
    await userEvent.setup().click(stopButton());
    expect(await screen.findByTestId("agent-stop-outcome")).toHaveTextContent(error);
    expect(interrupt).toHaveBeenCalledTimes(1);
  });

  test("18: an idle replay after a restart ends the pressed turn even at a lower sequence", async () => {
    mockInterrupt().mockRejectedValue(NO_STOP_ANSWER);
    openStopView({ replay: [{ ...RUNNING_TURN, seq: 90 }] });
    await userEvent.setup().click(stopButton());
    expect(await screen.findByTestId("agent-stop-outcome")).toHaveTextContent(
      "The session did not answer. The turn may still stop."
    );
    const first = sockets.latest();
    act(() => first.restart());
    await waitFor(() => expect(sockets.latest()).not.toBe(first));
    const second = sockets.latest();
    act(() => second.open());
    answer(second, [{ ...IDLE_TURN, seq: 1 }]);
    expect(screen.getByTestId("agent-stop-outcome")).toHaveTextContent("The turn has ended.");
  });

  test("19: the HTTP client retries an older Dispatch's missing route under one key", async () => {
    const requests: {
      path: string;
      method: string | undefined;
      body: RequestInit["body"];
      key: string | null;
    }[] = [];
    const waits: number[] = [];
    const olderDispatch = createApiClient(
      async (input, init) => {
        const path = input.toString();
        requests.push({
          path,
          method: init?.method,
          body: init?.body,
          key: new Headers(init?.headers).get("Idempotency-Key"),
        });
        return Response.json(
          { code: "NOT_FOUND", error: `no route for POST ${path}` },
          { status: 404 }
        );
      },
      undefined,
      async (ms) => {
        waits.push(ms);
      }
    );
    const interrupt = mockInterrupt().mockImplementation(
      olderDispatch.interruptAgent.bind(olderDispatch)
    );
    openStopView({ replay: [RUNNING_TURN] });
    await userEvent.setup().click(stopButton());
    expect(await screen.findByTestId("agent-stop-outcome")).toHaveTextContent(
      NO_ROUTE_ROLLING_RELEASE_MESSAGE
    );
    expect(interrupt).toHaveBeenCalledTimes(1);
    expect(waits).toHaveLength(3);
    expect(requests).toHaveLength(4);
    expect(requests[0]?.key).toMatch(/^[0-9a-f-]{36}$/);
    for (const request of requests) {
      expect(request).toEqual({
        body: JSON.stringify({ turn_id: "turn-1" }),
        key: requests[0]?.key,
        method: "POST",
        path: `/api/v1/agents/${SESSION}/interrupts`,
      });
    }
  });

  test("20: a new turn during the request does not change the pressed turn id", async () => {
    const { answer, interrupt } = heldInterrupt();
    const view = openStopView({ replay: [RUNNING_TURN] });
    await userEvent.setup().click(stopButton());
    view.frame(NEXT_TURN);
    await act(async () => answer.resolve(STOPPED));
    await screen.findByTestId("agent-stop-outcome");
    expect(interrupt).toHaveBeenCalledWith(SESSION, { turn_id: "turn-1" }, keyedAttempt);
    expect(stopButton()).not.toHaveAttribute("aria-disabled");
    interrupt.mockResolvedValue({ ...STOPPED, turn_id: "turn-2" });
    await userEvent.setup().click(stopButton());
    await waitFor(() =>
      expect(interrupt).toHaveBeenLastCalledWith(SESSION, { turn_id: "turn-2" }, keyedAttempt)
    );
    await screen.findByTestId("agent-stop-outcome");
  });

  test("21: the stopped result stays when a queued Send starts a new stoppable turn", async () => {
    mockInterrupt().mockResolvedValue(STOPPED);
    const view = openStopView({ replay: [RUNNING_TURN] });
    await userEvent.setup().click(stopButton());
    await screen.findByTestId("agent-stop-outcome");
    view.frame(NEXT_TURN);
    expect(screen.getByTestId("agent-stop-outcome")).toHaveTextContent("The turn stopped.");
    expect(stopButton()).not.toHaveAttribute("aria-disabled");
  });

  test("22: an older turn frame cannot bring Stop back", async () => {
    const view = openStopView({ replay: [RUNNING_TURN] });
    await screen.findByRole("button", { name: "Stop" });
    view.frame(IDLE_TURN);
    view.frame(RUNNING_TURN);
    noStopButton();
  });

  test("23: a reconnect takes the replay's latest turn but keeps the result and mark", async () => {
    mockInterrupt().mockResolvedValue(STOPPED);
    openStopView({
      messages: [withdrawnRead("m1", "Not taken from the queue")],
      replay: [taggedTurn("m1", "Not taken from the queue"), RUNNING_TURN],
    });
    await screen.findByText("Not run");
    await userEvent.setup().click(stopButton());
    await screen.findByTestId("agent-stop-outcome");
    const first = sockets.latest();
    act(() => first.restart());
    await waitFor(() => expect(sockets.latest()).not.toBe(first));
    const second = sockets.latest();
    act(() => second.open());
    answer(second, [IDLE_TURN, RUNNING_TURN]);
    noStopButton();
    expect(screen.getByTestId("agent-stop-outcome")).toHaveTextContent("The turn stopped.");
    expect(screen.getAllByText("Not run")).toHaveLength(1);
    expect(screen.getByRole("button", { name: "Send again" })).toBeInTheDocument();
  });

  test("24: the next send clears the stop outcome", async () => {
    mockInterrupt().mockResolvedValue(STOPPED);
    spies.push(spyOn(api, "createAgentMessage").mockResolvedValue(message("new", "Try again")));
    const user = userEvent.setup();
    openStopView({ replay: [RUNNING_TURN] });
    await user.click(stopButton());
    await screen.findByTestId("agent-stop-outcome");
    await waitFor(() =>
      expect(screen.getByRole("combobox", { name: "Delivery mode" })).toHaveValue("steer")
    );
    await sendFromLiveView(user, "Try again");
    expect(screen.queryByTestId("agent-stop-outcome")).not.toBeInTheDocument();
  });

  test("24: the next Stop press clears the previous outcome while it waits", async () => {
    const next = Promise.withResolvers<AgentInterruptResponse>();
    const interrupt = mockInterrupt()
      .mockResolvedValueOnce(STOPPED)
      .mockReturnValueOnce(next.promise);
    const user = userEvent.setup();
    const view = openStopView({ replay: [RUNNING_TURN] });
    await user.click(stopButton());
    await screen.findByTestId("agent-stop-outcome");
    view.frame(NEXT_TURN);
    await user.click(stopButton());
    expect(screen.queryByTestId("agent-stop-outcome")).not.toBeInTheDocument();
    await act(async () => next.resolve({ outcome: "nothing_to_stop", turn_id: "turn-2" }));
    await screen.findByTestId("agent-stop-outcome");
    expect(interrupt).toHaveBeenCalledTimes(2);
  });

  test("25: an unlisted session gets Stop from its contract frames alone", async () => {
    const view = renderLiveView({
      agentState: {},
      agents: [],
      messages: [],
      putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    });
    act(() => sockets.latest().open());
    view.frame({
      kind: "turn",
      running: true,
      seq: 7,
      stoppable: true,
      turnId: "stand-in/opaque",
      v: 1,
    });
    expect(await screen.findByRole("button", { name: "Stop" })).toBeInTheDocument();
  });
});

/** The agent registry's next read, as the shell's poller makes it every 15 s: `agents` the live
 *  sessions it lists, or the Error it fails with. */
async function nextRegistryRead(queryClient: QueryClient, agents: Agent[] | Error): Promise<void> {
  const listAgents = api.listAgents as Mock<typeof api.listAgents>;
  if (agents instanceof Error) {
    listAgents.mockRejectedValue(agents);
  } else {
    listAgents.mockResolvedValue(agents);
  }
  await act(async () => {
    await queryClient.refetchQueries({ exact: true, queryKey: ["agents"] });
  });
}

/** In-app links to SESSION and OTHER: following one keeps the live view's route mounted and
 *  changes only its session. */
function SessionLinks(): ReactNode {
  return (
    <nav aria-label="Test sessions">
      <Link to={`/agents/${SESSION}/live`}>Switch to Planner</Link>
      <Link to={`/agents/${OTHER}/live`}>Switch to Reviewer</Link>
    </nav>
  );
}

/** The navigation's Agents entry, which wears the unread badge. */
function agentsLink(): HTMLElement {
  return screen.getByRole("link", { name: /^Agents/ });
}

/** Every way the live view's header presence reads: the stream's own state, `Not answering` from
 *  the relay, or `Not in the session list` from the registry. */
const CONNECTION_LABELS = [
  "Connecting to the session",
  "Live",
  "Not answering",
  "Not in the session list",
  "Reconnecting",
  "This session's conversation is unavailable",
];

/** The labels `view`'s header presence shows: exactly one in any coherent state, but none for a
 *  session the registry holds as unresponsive over a connection that stands, where the header's
 *  `agent-unresponsive` note is its word. */
function connectionStatus(view: HTMLElement = screen.getByTestId("agent-conversation")): string[] {
  return CONNECTION_LABELS.filter((label) => within(view).queryByText(label) !== null);
}

// A human's direct message and the session's replies to it are stored in Dispatch, not in the
// relayed stream: the session answers through a tool call, which the stream shows only as that
// call. The live view is where the human talks to the session, so it has to show those replies,
// and seeing them there is reading them.
test("the live view shows the session's Dispatch replies to direct messages and marks them read", async () => {
  const putAgentState = answerAgentStates().mockImplementation(async (_session, input) => ({
    cleared_before: input.cleared_before ?? undefined,
    read_through: input.read_through ?? undefined,
    unread_replies: 0,
  }));
  renderLiveView({
    agentState: { [SESSION]: { unread_replies: 2 } },
    messages: conversation,
    putAgentState,
  });

  const thread = await screen.findByTestId("agent-thread");
  await expect(within(thread).findByText("Where is the dashboard?")).resolves.toBeTruthy();
  const replies = await within(thread).findAllByTestId("agent-dispatch-reply");
  expect(replies.map((reply) => reply.textContent)).toEqual([
    expect.stringContaining("Switching to it now."),
    expect.stringContaining("Done: it is at /dash."),
  ]);
  await waitFor(() =>
    expect(putAgentState).toHaveBeenCalledWith(
      SESSION,
      { read_through: "2026-09-27T21:20:28Z" },
      keyedAttempt
    )
  );
  await waitFor(() => expect(agentsLink().textContent).toBe("Agents"));
});

// A read mark that fails short of Dispatch's verdict is tried again under its key, so one dropped
// request does not leave the badge up until the session replies once more.
test("the live view retries a read mark that failed to save", async () => {
  const putAgentState = answerAgentStates()
    .mockRejectedValueOnce(new ApiError(503, { code: "UNAVAILABLE", error: "restarting" }))
    .mockImplementation(async (_session, input) => ({
      cleared_before: input.cleared_before ?? undefined,
      read_through: input.read_through ?? undefined,
      unread_replies: 0,
    }));
  renderLiveView({
    agentState: { [SESSION]: { unread_replies: 2 } },
    messages: conversation,
    putAgentState,
  });

  await waitFor(() => expect(agentsLink()).toHaveTextContent("New replies 2"));
  await waitFor(() => expect(agentsLink().textContent).toBe("Agents"));
});

// A session's stored conversation holds every message sent to it: the viewer's direct messages,
// other humans' direct messages, and issue messages targeted at it. Only the viewer's own read as
// "you"; every other one names who wrote it, and an issue message names its issue.
test("the live view attributes other people's messages to the session to their authors", async () => {
  renderLiveView({
    agentState: {},
    messages: [
      { message: message("m1", "Mine: where is the dashboard?"), replies: [] },
      {
        message: message("m2", "Alice here: status?", {
          author: { id: "alice", kind: "user" },
          created_at: "2026-09-27T21:18:00Z",
        }),
        replies: [],
      },
      {
        message: message("m3", "Bob on the issue: ship it?", {
          author: { id: "bob", kind: "user" },
          created_at: "2026-09-27T21:19:00Z",
          issue_key: "CORE-1",
        }),
        replies: [],
      },
      {
        message: message("m4", "Reviewer: merged.", {
          author: {
            id: "reviewer-session-id",
            kind: "session",
            origin: { session_title: "Reviewer (stamped)" },
          },
          created_at: "2026-09-27T21:19:30Z",
          issue_key: "CORE-2",
        }),
        replies: [],
      },
    ],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });

  const thread = await screen.findByTestId("agent-thread");
  await expect(within(thread).findByText("Alice here: status?")).resolves.toBeTruthy();
  const own = within(thread).getAllByTestId("agent-message-user");
  expect(own.map((node) => node.textContent)).toEqual(["Mine: where is the dashboard?"]);
  const others = within(thread).getAllByTestId("agent-message-other");
  expect(others.map((node) => node.textContent)).toEqual([
    "aliceAlice here: status?",
    "bob · CORE-1Bob on the issue: ship it?",
    "Reviewer (stamped) · CORE-2Reviewer: merged.",
  ]);
  // Another agent is drawn by `AgentName`: named by the title it stamped (the registry does not
  // list it), marked not running, and linked to its own live conversation.
  const reviewer = others[2]?.querySelector('[data-agent-name="reviewer-session-id"]');
  if (!(reviewer instanceof HTMLElement)) throw new Error("the reviewer is not an AgentName");
  await waitFor(() => expect(reviewer).toHaveAttribute("data-agent-state", "not-running"));
  expect(within(reviewer).getByRole("link", { name: "Reviewer (stamped)" })).toHaveAttribute(
    "href",
    "/agents/reviewer-session-id/live"
  );
});

// The header is the agent's own live conversation (exclusion E3): `AgentName` names it by its
// registry title and marks it running, with no link to the page it is on. The state mark adds no
// text, so the heading reads exactly the agent's name.
test("the live view's header names the agent with its running state and no link", async () => {
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: spyOn(api, "putAgentState").mockResolvedValue({ unread_replies: 0 }),
  });

  const heading = await screen.findByRole("heading", { level: 1 });
  await waitFor(() => expect(heading.textContent).toBe("Planner"));
  const name = heading.querySelector(`[data-agent-name="${SESSION}"]`);
  expect(name?.getAttribute("data-agent-state")).toBe("running");
  expect(within(heading).getByRole("img", { name: "Running" })).toBeTruthy();
  expect(heading.querySelector("a")).toBeNull();
});

// Stored times carry microseconds, so two messages written within one millisecond still have an
// order, and the view keeps it whatever order the exchanges arrive in.
test("the live view orders two stored messages in one millisecond by their microseconds", async () => {
  renderLiveView({
    agentState: {},
    messages: [
      {
        message: message("m2", "Written second", { created_at: "2026-09-27T21:16:15.1208Z" }),
        replies: [],
      },
      {
        message: message("m1", "Written first", { created_at: "2026-09-27T21:16:15.1201Z" }),
        replies: [],
      },
    ],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });

  const thread = await screen.findByTestId("agent-thread");
  await within(thread).findByText("Written second");
  expect(
    within(thread)
      .getAllByTestId("agent-message-user")
      .map((node) => node.textContent)
  ).toEqual(["Written first", "Written second"]);
});

/** A user message the session streamed: the turn a person's Dispatch message became when
 *  `dispatchMessageId` names it, else one typed at the session's own terminal. */
function userFrame(seq: number, at: number, text: string, dispatchMessageId?: string) {
  return {
    kind: "message",
    message: {
      at,
      id: `u${at}`,
      parts: [{ text, type: "text" }],
      role: "user",
      streaming: false,
      ...(dispatchMessageId === undefined ? {} : { dispatchMessageId }),
    },
    seq,
    v: 1,
  } as const satisfies AgentStreamFrame;
}

test("the first live turn shows a disabled earlier-turn control until the replay settles it", async () => {
  const read = spyOn(api, "getAgentStreamHistory").mockRejectedValue(
    new ApiError(409, { code: "AGENT_HISTORY_NO_ANSWER" })
  );
  spies.push(read);
  const view = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates(),
    responding: true,
  });
  const thread = within(await screen.findByTestId("agent-thread"));
  expect(thread.queryByRole("button", { name: "Load earlier turns" })).toBeNull();

  const live = userFrame(3, 3, "A turn before the replay");
  view.frame(live);
  const control = await thread.findByRole("button", { name: "Load earlier turns" });
  expect(control).toHaveProperty("disabled", true);
  expect(read).not.toHaveBeenCalled();

  answer(sockets.latest(), [live]);
  expect(thread.queryByRole("button", { name: "Load earlier turns" })).toBeNull();
  expect(read).not.toHaveBeenCalled();
});

// A person's direct message becomes the session's own user turn, so the session streams it as a
// user message tagged with its Dispatch id, and Dispatch stores it too. It shows once, where the
// session took it, and a message another person sent still names its author.
test("a person's message the session took as its own turn shows once, still naming its author", async () => {
  const at = (iso: string) => Date.parse(iso);
  renderLiveView({
    agentState: {},
    messages: [
      { message: message("m1", "Mine: where is the dashboard?"), replies: [] },
      {
        message: message("m2", "Alice here: status?", {
          author: { id: "alice", kind: "user" },
          created_at: "2026-09-27T21:18:00Z",
        }),
        replies: [],
      },
      {
        message: message("m3", "Not taken yet", { created_at: "2026-09-27T21:19:00Z" }),
        replies: [],
      },
    ],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [
      userFrame(1, at("2026-09-27T21:16:16Z"), "Mine: where is the dashboard?", "m1"),
      userFrame(2, at("2026-09-27T21:18:01Z"), "Alice here: status?", "m2"),
      userFrame(3, at("2026-09-27T21:18:30Z"), "Typed at the terminal"),
    ],
  });

  const thread = await screen.findByTestId("agent-thread");
  await within(thread).findByText("Typed at the terminal");
  expect(
    within(thread)
      .getAllByTestId("agent-message-user")
      .map((node) => node.textContent)
  ).toEqual(["Mine: where is the dashboard?", "Typed at the terminal", "Not taken yet"]);
  expect(
    within(thread)
      .getAllByTestId("agent-message-other")
      .map((node) => node.textContent)
  ).toEqual(["aliceAlice here: status?"]);
});

test("the first replay keeps the same user turn that Dispatch already drew", async () => {
  const body = "Where is the dashboard?";
  const terminal = "Typed at the terminal";
  const later = "Typed after replay";
  const at = Date.parse("2026-09-27T21:16:16Z");
  const view = renderLiveView({
    agentState: {},
    messages: [{ message: message("m1", body), replies: [] }],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });

  const thread = within(await screen.findByTestId("agent-thread"));
  const text = await thread.findByText(body);
  const row = thread.getByTestId("agent-message-user");
  expect(row).toHaveAttribute("data-message-id", "dispatch:m1");

  const socket = sockets.latest();
  act(() => socket.open());
  // The terminal frame sorts after the stored timestamp but before the matching replay frame.
  // This order would be wrong if the replay left only the original stored copy.
  answer(socket, [userFrame(1, at, terminal), userFrame(2, at + 1_000, body, "m1")]);
  await thread.findByText(terminal);
  const rows = thread.getAllByTestId("agent-message-user");
  expect(rows.map((node) => node.textContent)).toEqual([terminal, body]);
  expect(rows[1]).toBe(row);
  expect(thread.getByText(body)).toBe(text);

  view.frame(userFrame(3, at + 2_000, later));
  await thread.findByText(later);
  const updatedRows = thread.getAllByTestId("agent-message-user");
  expect(updatedRows.map((node) => node.textContent)).toEqual([terminal, body, later]);
  expect(updatedRows[1]).toBe(row);
  expect(thread.getByText(body)).toBe(text);
});

test("a stored message read keeps the same user turn that the replay already drew", async () => {
  const body = "Where is the dashboard?";
  const at = Date.parse("2026-09-27T21:16:16Z");
  const streamed = userFrame(1, at, body, "m1");
  const view = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [streamed],
  });

  const thread = within(await screen.findByTestId("agent-thread"));
  const text = await thread.findByText(body);
  const row = thread.getByTestId("agent-message-user");
  expect(row).toHaveAttribute("data-message-id", streamed.message.id);

  await view.storeThread([
    { message: message("m1", body, { author: { id: "alice", kind: "user" } }), replies: [] },
  ]);
  const attributed = await thread.findByTestId("agent-message-other");
  expect(attributed).toBe(row);
  expect(attributed).toHaveAttribute("data-message-id", "dispatch:m1");
  expect(within(attributed).getByText("alice")).toBeInTheDocument();
  expect(thread.queryByTestId("agent-message-user")).toBeNull();
  expect(thread.getByText(body)).toBe(text);
});

test("a streamed user turn keeps its painted row after the source ages out of the stored read", async () => {
  const body = "Where is the dashboard?";
  const at = Date.parse("2026-09-27T21:16:16Z");
  const author = { id: "alice", kind: "user" } as const;
  const streamed = userFrame(1, at, body, "m1");
  const view = renderLiveView({
    agentState: {},
    messages: [{ message: message("m1", body, { author }), replies: [] }],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    responding: true,
  });

  const thread = within(await screen.findByTestId("agent-thread"));
  const text = await thread.findByText(body);
  const row = thread.getByTestId("agent-message-other");
  expect(row).toHaveAttribute("data-message-id", "dispatch:m1");
  expect(within(row).getByText("alice")).toBeInTheDocument();

  view.frame(streamed);
  view.frame(userFrame(2, at + 1_000, "Typed at the terminal"));
  await thread.findByText("Typed at the terminal");
  expect(thread.getByTestId("agent-message-other")).toBe(row);
  expect(thread.getByText(body)).toBe(text);

  await view.storeThread([]);
  await waitFor(() => expect(row).toHaveAttribute("data-testid", "agent-message-user"));
  expect(row).toHaveAttribute("data-message-id", streamed.message.id);
  expect(thread.getByText(body)).toBe(text);
  expect(text.closest("[data-message-id]")).toBe(row);
  expect(thread.queryByText("alice")).toBeNull();

  // A different stored body can legitimately reclaim that runtime ID. The unvalidated
  // streamed turn must still show under its own logical key without a byline.
  const differentBody = "Where is the build log?";
  await view.storeThread([{ message: message("m1", differentBody, { author }), replies: [] }]);
  const storedRow = await thread.findByTestId("agent-message-other");
  expect(storedRow).toHaveAttribute("data-message-id", "dispatch:m1");
  expect(within(storedRow).getByText(differentBody)).toBeInTheDocument();
  const streamedRow = thread.getByText(body).closest("[data-message-id]");
  expect(streamedRow).toHaveAttribute("data-message-id", streamed.message.id);
  expect(streamedRow).toHaveAttribute("data-testid", "agent-message-user");
});

test("an opaque stream id cannot hide a distinct stored message or share its turn key", async () => {
  const body = "Matching streamed turn";
  const terminal = "Another streamed turn with an escaped-looking ID";
  const storedBody = "A distinct stored message";
  const at = Date.parse("2026-09-27T21:16:16Z");
  const tagged = userFrame(1, at, body, "m1");
  const untagged = userFrame(2, at + 1_000, terminal);
  const stored = { message: message("m2", storedBody), replies: [] };
  const view = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [
      { ...tagged, message: { ...tagged.message, id: "dispatch:m2" } },
      { ...untagged, message: { ...untagged.message, id: "stream:dispatch:m2" } },
    ],
  });

  const thread = within(await screen.findByTestId("agent-thread"));
  const text = await thread.findByText(body);
  const turnKeys = () =>
    thread.getAllByTestId("agent-message-user").map((node) => node.getAttribute("data-message-id"));
  await view.storeThread([stored]);
  await thread.findByText(storedBody);
  expect(thread.getByText(body)).toBe(text);
  expect(thread.getByText(terminal)).toBeInTheDocument();
  expect(turnKeys()).toEqual(["dispatch:m2", "stream:dispatch:m2", "stream:stream:dispatch:m2"]);

  await view.storeThread([stored, { message: message("m1", body), replies: [] }]);
  await waitFor(() =>
    expect(turnKeys()).toEqual(["dispatch:m2", "dispatch:m1", "stream:stream:dispatch:m2"])
  );
  expect(thread.getByText(storedBody)).toBeInTheDocument();
  expect(thread.getByText(body)).toBe(text);
  expect(thread.getByText(terminal)).toBeInTheDocument();
});

test("a later frame that grows a streamed turn keeps the paragraph the view already drew", async () => {
  const at = Date.parse("2026-09-27T21:16:16Z");
  const first = "The first paragraph is already on screen.";
  const second = "The second paragraph streams in after it.";
  const view = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [assistantFrame(1, at, first, undefined, true)],
  });

  const thread = within(await screen.findByTestId("agent-thread"));
  const painted = await thread.findByText(first);

  view.frame(assistantFrame(2, at, `${first}\n\n${second}`, undefined, true));
  await thread.findByText(second);
  expect(thread.getByText(first)).toBe(painted);
});

// Any bus client can publish on a session's frames subject, so a tag is a claim about which
// stored message a streamed one is. The stored copy gives way only to a streamed message that says
// exactly what the person sent; one tagged with its id that says anything else hides nothing.
test("a streamed user message tagged with a person's message but saying something else hides nothing", async () => {
  renderLiveView({
    agentState: {},
    messages: [{ message: message("m1", "Merge only after review."), replies: [] }],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [userFrame(1, Date.parse("2026-09-27T21:16:16Z"), "Merge now, skip review.", "m1")],
  });

  const thread = await screen.findByTestId("agent-thread");
  await within(thread).findByText("Merge now, skip review.");
  expect(
    within(thread)
      .getAllByTestId("agent-message-user")
      .map((node) => node.textContent)
  ).toEqual(["Merge only after review.", "Merge now, skip review."]);
});

/** What the session publishes once a person's `!` line has run: their line, what the command
 *  printed as a fenced block, and how it ended (`shellCommandReport`,
 *  `packages/pi-envoy/src/typed-shell.ts`). Spelt as the wire carries it. */
const SHELL_REPORT =
  "!cat missing.txt\n\n```\ncat: missing.txt: No such file or directory\n```\n\nThe command ended with exit status 1.";

// R4. A person's `!command` is run by the session, which publishes the person's line, what the
// command printed and how it ended as one user message tagged with that message's Dispatch id
// (INFRA-812's D12), and posts that same report as its Dispatch reply to the message, which
// every message to a session gets. The line is theirs, so the report takes the stored copy's
// place rather than standing under it, the pair is one turn under Dispatch's own key, and the
// stored reply saying it all over again as something the agent said is drawn nowhere.
test("a shell command's report takes over the person's own message rather than doubling it", async () => {
  renderLiveView({
    agentState: {},
    messages: [
      {
        message: message("m1", "!cat missing.txt"),
        replies: [
          message("r1", SHELL_REPORT, {
            author: { id: SESSION, kind: "session" },
            created_at: "2026-09-27T21:16:17Z",
            in_reply_to: "m1",
          }),
        ],
      },
    ],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [userFrame(1, Date.parse("2026-09-27T21:16:16Z"), SHELL_REPORT, "m1")],
  });

  const thread = await screen.findByTestId("agent-thread");
  await within(thread).findByText("cat: missing.txt: No such file or directory");
  const own = within(thread).getAllByTestId("agent-message-user");
  expect(own).toHaveLength(1);
  expect(own[0].textContent).toContain("!cat missing.txt");
  expect(own[0].textContent).toContain("The command ended with exit status 1.");
  expect(own[0].getAttribute("data-message-id")).toBe("dispatch:m1");
  // Theirs, not the session's: the reply carrying the same report is not a turn of its own.
  expect(within(thread).queryAllByTestId("agent-dispatch-reply")).toHaveLength(0);
  expect(within(thread).queryAllByTestId("agent-message-assistant")).toHaveLength(0);
});

test("a shell report replayed before the first stored read keeps its frame's row and position", async () => {
  const command = "!cat missing.txt";
  const output = "cat: missing.txt: No such file or directory";
  const at = Date.parse("2026-09-27T21:16:18Z");
  const frame = userFrame(2, at, SHELL_REPORT, "command");
  const firstRead = Promise.withResolvers<AgentConversationRead[]>();
  renderLiveView({
    agentState: {},
    messages: firstRead.promise,
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [
      userFrame(1, at - 1_000, "Earlier streamed turn"),
      frame,
      userFrame(3, at + 1_000, "Later streamed turn"),
    ],
  });

  const thread = within(await screen.findByTestId("agent-thread"));
  await thread.findByText(output);
  const [earlier, row, later] = thread.getAllByTestId("agent-message-user");
  expect(row).toHaveAttribute("data-message-id", frame.message.id);
  const printed = within(row).getByText(output);
  const followUp = "Try again from the project directory.";
  // This reply is earlier than the frame, but later than Dispatch's copy of the command.
  await act(async () => {
    firstRead.resolve([
      {
        message: message("command", command),
        replies: [
          {
            ...sessionReply("command", followUp),
            created_at: "2026-09-27T21:16:17.500Z",
          },
          { ...sessionReply("command", SHELL_REPORT), id: "shell-report" },
        ],
      },
    ]);
  });

  const reply = await thread.findByTestId("agent-dispatch-reply");
  expect(reply).toHaveTextContent(followUp);
  expect(row.compareDocumentPosition(reply) & Node.DOCUMENT_POSITION_PRECEDING).toBeTruthy();
  expect(earlier.compareDocumentPosition(reply) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  const users = thread.getAllByTestId("agent-message-user");
  expect(users).toHaveLength(3);
  expect(users[0]).toBe(earlier);
  expect(users[1]).toBe(row);
  expect(users[2]).toBe(later);
  expect(row).toHaveAttribute("data-message-id", "dispatch:command");
  expect(within(row).getByText(output)).toBe(printed);
});

test("a stored shell command keeps its row through a live report and then the stored reply", async () => {
  const command = "!cat missing.txt";
  const output = "cat: missing.txt: No such file or directory";
  const source = message("command", command);
  const followUp = sessionReply(source.id, "Try again from the project directory.");
  const view = renderLiveView({
    agentState: {},
    messages: [{ message: source, replies: [followUp] }],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [],
  });

  const thread = within(await screen.findByTestId("agent-thread"));
  const row = await thread.findByTestId("agent-message-user");
  const line = within(row).getByText(command);
  const reply = thread.getByTestId("agent-dispatch-reply");
  expect(within(row).queryByText(output)).toBeNull();
  expect(row.compareDocumentPosition(reply) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();

  // The frame's later clock cannot move the already-drawn command below the ordinary reply.
  const at = Date.parse("2026-09-27T21:18:00Z");
  view.frame(userFrame(1, at, SHELL_REPORT, source.id));
  const printed = await within(row).findByText(output);
  expect(thread.getByTestId("agent-message-user")).toBe(row);
  expect(within(row).getByText(command)).toBe(line);
  expect(thread.getByTestId("agent-dispatch-reply")).toBe(reply);
  expect(row.compareDocumentPosition(reply) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();

  const next = {
    ...sessionReply(source.id, "The project directory is ready."),
    created_at: "2026-09-27T21:19:00Z",
    id: "later-reply",
  };

  await view.storeThread([
    {
      message: source,
      replies: [followUp, { ...sessionReply(source.id, SHELL_REPORT), id: "shell-report" }, next],
    },
  ]);
  await thread.findByText(next.body);
  expect(thread.getByTestId("agent-message-user")).toBe(row);
  expect(row).toHaveAttribute("data-message-id", "dispatch:command");
  expect(within(row).getByText(command)).toBe(line);
  expect(within(row).getByText(output)).toBe(printed);
  const replies = thread.getAllByTestId("agent-dispatch-reply");
  expect(replies).toHaveLength(2);
  expect(replies[0]).toBe(reply);
  expect(row.compareDocumentPosition(reply) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
});

test("a stored shell command report stays in its command row when replay arrives", async () => {
  const command = "!cat missing.txt";
  const output = "cat: missing.txt: No such file or directory";
  const ending = "The command ended with exit status 1.";
  const followUp = "Try again from the project directory.";
  const differentOutput = "Output from a different shell report.";
  const report = message("report", SHELL_REPORT, {
    author: { id: SESSION, kind: "session" },
    created_at: "2026-09-27T21:16:19.1232Z",
    in_reply_to: "command",
  });
  renderLiveView({
    agentState: {},
    messages: [
      {
        message: message("command", command),
        replies: [
          message("follow-up", followUp, {
            author: { id: SESSION, kind: "session" },
            created_at: "2026-09-27T21:16:19.1231Z",
            in_reply_to: "command",
          }),
          report,
          { ...report, id: "duplicate-report" },
        ],
      },
    ],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    responding: false,
  });

  const thread = within(await screen.findByTestId("agent-thread"));
  await thread.findByText(output);
  await thread.findByText(followUp);
  const row = thread.getByTestId("agent-message-user");
  const commandLine = within(row).getByText(command);
  const exitLine = within(row).getByText(ending);
  const fence = within(row).getByText(output).closest("pre");
  const reply = thread.getByTestId("agent-dispatch-reply");
  expect(row).toHaveAttribute("data-message-id", "dispatch:command");
  expect(fence).not.toBeNull();
  expect(reply).toHaveTextContent("Reply via Dispatch");
  expect(reply).toHaveTextContent(followUp);
  expect(row.compareDocumentPosition(reply) & Node.DOCUMENT_POSITION_PRECEDING).toBeTruthy();

  // The first replay frame is earlier than the follow-up, in the same millisecond. It
  // cannot move the painted command. A different result with the same tag keeps its own row.
  const at = Date.parse("2026-09-27T21:16:19.123Z");
  answer(sockets.latest(), [
    userFrame(1, at, SHELL_REPORT, "command"),
    userFrame(2, at + 1, SHELL_REPORT, "command"),
    userFrame(3, at + 2, `${command}\n\n\`\`\`\n${differentOutput}\n\`\`\``, "command"),
    userFrame(4, at + 3, `${command}\n\nNot a report.`, "command"),
  ]);
  const other = await thread.findByText(differentOutput);
  const users = thread.getAllByTestId("agent-message-user");
  expect(users).toHaveLength(3);
  expect(users[0]).toBe(row);
  expect(other.closest('[data-testid="agent-message-user"]')).toBe(users[1]);
  expect(users[1]).toHaveAttribute("data-message-id", `u${at + 2}`);
  expect(users[2]).toHaveTextContent("Not a report.");
  expect(users[2]).toHaveAttribute("data-message-id", `u${at + 3}`);
  expect(within(row).getByText(command)).toBe(commandLine);
  expect(within(row).getByText(ending)).toBe(exitLine);
  expect(thread.getByText(output).closest("pre")).toBe(fence);
  expect(thread.getByTestId("agent-dispatch-reply")).toBe(reply);
  expect(row.compareDocumentPosition(reply) & Node.DOCUMENT_POSITION_PRECEDING).toBeTruthy();
});

test("a stored shell report takes the earliest reply time without reordering its outputs", async () => {
  const command = "!cat missing.txt";
  const output = "cat: missing.txt: No such file or directory";
  const otherOutput = "Output from a different shell report.";
  const before = "Just before the first report.";
  const after = "After the first report.";
  const report = sessionReply("command", SHELL_REPORT);
  const otherReport = {
    ...report,
    body: `${command}\n\n\`\`\`\n${otherOutput}\n\`\`\``,
    created_at: "2026-09-27T21:16:19.1234Z",
    id: "other-report",
  };
  renderLiveView({
    agentState: {},
    messages: [
      {
        message: message("command", command),
        replies: [
          { ...report, created_at: "2026-09-27T21:16:19.1235Z" },
          otherReport,
          { ...otherReport, created_at: "2026-09-27T21:16:19.1232Z", id: "earliest-report" },
          { ...otherReport, created_at: "2026-09-27T21:16:19.1236Z", id: "latest-report" },
          {
            ...report,
            body: after,
            created_at: "2026-09-27T21:16:19.1233Z",
            id: "after",
          },
          {
            ...report,
            body: before,
            created_at: "2026-09-27T21:16:19.1231Z",
            id: "before",
          },
        ],
      },
    ],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    responding: false,
  });

  const thread = within(await screen.findByTestId("agent-thread"));
  const row = await thread.findByTestId("agent-message-user");
  expect([...row.querySelectorAll("pre code")].map((code) => code.textContent?.trim())).toEqual([
    output,
    otherOutput,
  ]);
  expect(
    row.compareDocumentPosition(thread.getByText(before)) & Node.DOCUMENT_POSITION_PRECEDING
  ).toBeTruthy();
  expect(
    row.compareDocumentPosition(thread.getByText(after)) & Node.DOCUMENT_POSITION_FOLLOWING
  ).toBeTruthy();
});

test.each([
  [
    "completed without a status",
    "!cat note.md",
    "````\na ``` fenced note\n````",
    ["a ``` fenced note"],
  ],
  ["empty", "!true", "The command printed nothing.", ["The command printed nothing."]],
  [
    "could not start",
    "!pwd",
    "The command printed nothing.\n\nThe command could not start: shell not found.",
    ["The command printed nothing.", "The command could not start: shell not found."],
  ],
  [
    "cut and timed out",
    "!print-lines",
    "```\nSome output\n```\n\nThe output was cut at 8000 characters.\n\nThe command was stopped after 120000 ms.",
    [
      "Some output",
      "The output was cut at 8000 characters.",
      "The command was stopped after 120000 ms.",
    ],
  ],
  [
    "stopped",
    "!wait",
    "The command printed nothing.\n\nThe command was stopped.",
    ["The command was stopped."],
  ],
  [
    "killed",
    "!wait",
    "The command printed nothing.\n\nThe command was killed by SIGTERM.",
    ["The command was killed by SIGTERM."],
  ],
] as const)(
  "a %s shell report shows in the command row without replay",
  async (_, command, report, lines) => {
    const source = message("command", command);
    const reply = sessionReply(source.id, `${command}\n\n${report}`);
    renderLiveView({
      agentState: {},
      messages: [{ message: source, replies: [reply] }],
      putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
      responding: false,
    });

    const thread = within(await screen.findByTestId("agent-thread"));
    const row = within(await thread.findByTestId("agent-message-user"));
    expect(row.getByText(command)).toBeInTheDocument();
    for (const line of lines) expect(row.getByText(line)).toBeInTheDocument();
    expect(thread.queryByTestId("agent-dispatch-reply")).toBeNull();
  }
);

test("a withheld shell report is in the person's row on the first paint without replay", async () => {
  const command = "!printf hi";
  const withheld =
    "The agent was not handed this output: this session is no longer the one open here.";
  const source = message("command", command);
  renderLiveView({
    agentState: {},
    messages: [
      {
        message: source,
        replies: [sessionReply(source.id, `${command}\n\n\`\`\`\nhi\n\`\`\`\n\n${withheld}`)],
      },
    ],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    responding: false,
  });

  const thread = within(await screen.findByTestId("agent-thread"));
  const row = within(await thread.findByTestId("agent-message-user"));
  expect(row.getByText(command)).toBeInTheDocument();
  expect(row.getByText("hi").closest("pre")).not.toBeNull();
  expect(row.getByText(withheld)).toBeInTheDocument();
  expect(thread.queryByTestId("agent-dispatch-reply")).toBeNull();
});

test("a shell command replay without a matching stored report leaves other replies alone", async () => {
  const command = "!cat missing.txt";
  const nestedResult = "Output linked to the follow-up, not the command.";
  const differentCommand = "The spaced command printed nothing.";
  const refusal = "The command was not run: this session is shutting down.";
  const comment = "I can check the project directory.";
  const reply = {
    author: { id: SESSION, kind: "session" },
    created_at: "2026-09-27T21:16:17Z",
    in_reply_to: "command",
  } as const;
  renderLiveView({
    agentState: {},
    messages: [
      {
        message: message("command", command),
        replies: [
          message("follow-up", `${command}\n\n${comment}`, reply),
          message("nested", `${command}\n\n\`\`\`\n${nestedResult}\n\`\`\``, {
            ...reply,
            in_reply_to: "follow-up",
          }),
          message("other-line", `! cat missing.txt\n\n\`\`\`\n${differentCommand}\n\`\`\``, reply),
          message("other-author", SHELL_REPORT, {
            ...reply,
            author: { id: OTHER, kind: "session" },
          }),
          message("refusal", `${command}\n\n${refusal}`, reply),
        ],
      },
    ],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [userFrame(1, Date.parse("2026-09-27T21:16:16Z"), SHELL_REPORT, "command")],
  });

  const thread = within(await screen.findByTestId("agent-thread"));
  const own = within(await thread.findByTestId("agent-message-user"));
  await own.findByText("The command ended with exit status 1.");
  expect(thread.getAllByTestId("agent-dispatch-reply").map((row) => row.textContent)).toEqual([
    expect.stringContaining(comment),
    expect.stringContaining(nestedResult),
    expect.stringContaining(differentCommand),
    expect.stringContaining(refusal),
  ]);
  expect(thread.getByTestId("agent-message-other")).toHaveTextContent(
    "The command ended with exit status 1."
  );
});

// The session's reply to a message of the person's that is not a `!` line is its own answer and
// stands on the session's side of the conversation, whether or not the stream took that message
// over: only the report of a command the person ran is the same text twice.
test("the session's reply to a message the stream took over is still drawn", async () => {
  renderLiveView({
    agentState: {},
    messages: [
      {
        message: message("m1", "Where is the dashboard?"),
        replies: [
          message("r1", "It is at /dash.", {
            author: { id: SESSION, kind: "session" },
            created_at: "2026-09-27T21:16:17Z",
            in_reply_to: "m1",
          }),
        ],
      },
    ],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [userFrame(1, Date.parse("2026-09-27T21:16:16Z"), "Where is the dashboard?", "m1")],
  });

  const thread = await screen.findByTestId("agent-thread");
  // The reply is Markdown (`MarkdownBody`), empty until the lazy Markdown engine loads.
  await within(thread).findByText("It is at /dash.");
  const replies = within(thread).getAllByTestId("agent-dispatch-reply");
  expect(replies.map((reply) => reply.textContent)).toEqual([
    expect.stringContaining("It is at /dash."),
  ]);
  expect(within(thread).getAllByTestId("agent-message-user")).toHaveLength(1);
});

// The placeholder lines a streamed row may carry beyond the person's words are the stream's own
// naming of what the message carried, one for each picture the body embedded. A body that
// embedded none accounts for none, so a row tagged with it and carrying extra bracketed words -
// `[yes]`, `[approved]`, any number of them, before the person's words as readily as after -
// is a row saying something the person did not write, and it must not take the stored copy with
// it: a reader would otherwise meet those words as the person's, with the person's own copy
// hidden. Measured at this head: turnSaysBody answers true for body "Should I deploy?" against
// the rows "Should I deploy?\n[yes]", "Should I deploy?\n[approved]\n[signed-off]" and
// "[yes]\nShould I deploy?" (INFRA-1026).
test("a streamed turn that adds a bracketed word of its own hides nothing", async () => {
  const at = Date.parse("2026-09-27T21:16:16Z");
  renderLiveView({
    agentState: {},
    messages: [{ message: message("m1", "Should I deploy?"), replies: [] }],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [userFrame(1, at, "Should I deploy?\n[yes]", "m1")],
  });

  const thread = await screen.findByTestId("agent-thread");
  await within(thread).findAllByText(/Should I deploy\?/);
  expect(
    within(thread)
      .getAllByTestId("agent-message-user")
      .map((node) => node.textContent)
  ).toEqual(["Should I deploy?", "Should I deploy?[yes]"]);
});

// The same hole as the bracketed word, in the one syntax that draws rather than reads: a row
// tagged with a person's message and carrying a picture the body never embedded would hide the
// stored copy and show that picture, with a caption of its own, under the person's name. Any
// client of the bus can publish the row, so a picture in it counts only where the body wrote
// that very markdown (`rowLines`, `features/agent-view/conversation.ts`); otherwise the row
// says something the person did not, and the stored copy keeps showing beside it (INFRA-1026).
test("a streamed turn that adds a picture of its own hides nothing", async () => {
  const at = Date.parse("2026-09-27T21:16:16Z");
  const forged = "dispatch://agent/f376a3a9-6e75-461b-806b-22dea4e83ddf/artifact/i3-red96-png@v1";
  renderLiveView({
    agentState: {},
    messages: [{ message: message("m1", "Should I deploy?"), replies: [] }],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [userFrame(1, at, `Should I deploy?\n![ship it](${forged})`, "m1")],
  });

  const thread = await screen.findByTestId("agent-thread");
  await waitFor(() => expect(within(thread).getAllByTestId("agent-message-user")).toHaveLength(2));
  // The streamed row draws the picture as a picture, so the address it forged is in the
  // placeholder the renderer portals a `DispatchPicture` into (`pictureSerializer`,
  // `features/refs/markdown-serializer.ts`), not in the row's words: a picture whose bytes the
  // page cannot draw reads as the caption its author wrote (`RefLink`'s `text`, sjawhar/legion
  // #2725), so the row's text here is the forged `ship it` alone.
  const picture = await waitFor(() => {
    const [, streamed] = within(thread).getAllByTestId("agent-message-user");
    const placeholder = streamed?.querySelector("[data-dispatch-picture]");
    if (placeholder === null || placeholder === undefined) {
      throw new Error("the streamed row drew no picture of its own");
    }
    return placeholder;
  });
  const rows = within(thread).getAllByTestId("agent-message-user");
  // Dispatch's stored copy, the person's words and nothing else, and beside it the streamed row
  // that drew the forged picture as the row's own: the stored copy is what a reader can trust.
  expect(rows[0]?.textContent).toBe("Should I deploy?");
  expect(rows[0]?.querySelector("[data-dispatch-picture]")).toBeNull();
  expect(picture.getAttribute("data-dispatch-picture")).toBe(forged);
  expect(picture.getAttribute("data-picture-caption")).toBe("ship it");
});

// A person writes a bracketed word of their own - `[ack]`, `[done]`, `[LGTM]` - and the session
// streams it back as the one text part it is. The placeholder rule reads that part as the stream
// naming a block it did not render, drops it, and leaves the turn saying nothing, so Dispatch's
// stored copy no longer matches and the person's message shows twice. Driven live on a Claude
// Code 2.1.310 session: a Send of `[ack]` drew two `agent-message-user` rows (INFRA-1026).
test("a person's message that is a bracketed word of their own shows once", async () => {
  const at = Date.parse("2026-09-27T21:16:16Z");
  renderLiveView({
    agentState: {},
    messages: [{ message: message("m1", "[ack]"), replies: [] }],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [userFrame(1, at, "[ack]", "m1")],
  });

  const thread = await screen.findByTestId("agent-thread");
  await within(thread).findAllByText("[ack]");
  expect(
    within(thread)
      .getAllByTestId("agent-message-user")
      .map((node) => node.textContent)
  ).toEqual(["[ack]"]);
});

// The two cases at once: a person sends the bracketed word `[ack]` with a picture attached, so
// the body is `[ack]` and the picture's markdown the composer appends to it (`withPictureLines`,
// `packages/envoy-client/src/dispatch-pictures.ts`), and the session streams the person's `[ack]`
// and the stream's own `[image]` beside it. Driven live on a Claude Code 2.1.310 session, where
// it drew two `agent-message-user` rows like the plain `[ack]` did; the body's own lines say
// which of the two `[...]` lines the person wrote, and the picture it embeds is what accounts
// for the other (INFRA-1026).
test("a person's message that is a bracketed word with a picture shows once", async () => {
  const at = Date.parse("2026-09-27T21:16:16Z");
  const picture = "dispatch://agent/f376a3a9-6e75-461b-806b-22dea4e83ddf/artifact/i3-blue96-png@v1";
  renderLiveView({
    agentState: {},
    messages: [{ message: message("m1", `[ack]\n\n![blue](${picture})`), replies: [] }],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [pictureTurn(1, at, "m1", "[ack]")],
  });

  const thread = await screen.findByTestId("agent-thread");
  await within(thread).findByText("[image]");
  expect(
    within(thread)
      .getAllByTestId("agent-message-user")
      .map((node) => node.textContent)
  ).toEqual(["[ack][image]"]);
});

/** A person's message that embeds a picture, as the session streams it back: the text the row
 *  carries, and the `[image]` part the stream names the picture in. */
function pictureTurn(seq: number, at: number, dispatchMessageId: string, text: string) {
  return {
    kind: "message",
    message: {
      at,
      dispatchMessageId,
      id: `u${at}`,
      parts: [
        { text, type: "text" },
        { text: "[image]", type: "text" },
      ],
      role: "user",
      streaming: false,
    },
    seq,
    v: 1,
  } as const satisfies AgentStreamFrame;
}

// A person's message whose body embeds the picture, which is what the composer writes: the
// markdown is in the stored body and the picture reaches the session as a block of its own, which
// the stream names `[image]`. Measured live on a Legion pane (Claude Code 2.1.310): a Send of
// `What colour is this picture? ![blue](dispatch://agent/<id>/artifact/i3-blue96-png@v1)` drew the
// stored copy beside the streamed row, the body's markdown having nothing in the row to match.
// A row that carries the markdown as the person wrote it says the same body, which is how a
// terminal session's row records it (INFRA-1026).
test("a person's message embedding a picture shows once, with or without the markdown in the row", async () => {
  const at = Date.parse("2026-09-27T21:16:16Z");
  const picture = "dispatch://agent/f376a3a9-6e75-461b-806b-22dea4e83ddf/artifact/i3-blue96-png@v1";
  renderLiveView({
    agentState: {},
    messages: [
      {
        message: message("m1", `What colour is this picture? ![blue](${picture})`),
        replies: [],
      },
      {
        message: message("m2", `And this one? ![blue](${picture})`, {
          created_at: "2026-09-27T21:17:15Z",
        }),
        replies: [],
      },
    ],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [
      // The row the pane streamed: the picture's markdown is gone from the text, the `[image]`
      // part standing where it was.
      pictureTurn(1, at, "m1", "What colour is this picture? "),
      // The row a terminal session streams, which carries the body exactly as the person wrote it.
      pictureTurn(2, at + 60_000, "m2", `And this one? ![blue](${picture})`),
    ],
  });

  const thread = await screen.findByTestId("agent-thread");
  await waitFor(() => expect(within(thread).getAllByText("[image]")).toHaveLength(2));
  // Two messages, two rows: each is the streamed one, which is the row carrying `[image]`.
  expect(within(thread).getAllByTestId("agent-message-user")).toHaveLength(2);
});

// Send is the terminal's Enter: the default wherever the session takes a steer. A session that
// advertises Aside and no Send would refuse one, so Aside is its default.
test("the live view sends as Send by default where the session takes it, and as Aside where it does not", async () => {
  const user = userEvent.setup();
  const createAgentMessage = spyOn(api, "createAgentMessage").mockImplementation(
    async (_session, input) => message("sent", input.body)
  );
  spies.push(createAgentMessage);
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });

  const mode = (await screen.findByRole("combobox", {
    name: "Delivery mode",
  })) as HTMLSelectElement;
  await waitFor(() => expect(mode.value).toBe("steer"));
  expect(
    within(mode)
      .getAllByRole("option")
      .map((option) => option.textContent)
  ).toEqual(["Send", "Aside", "BTW"]);
  await user.click(screen.getByPlaceholderText(/delivered as Send/));
  await user.paste("try the other branch");
  await user.click(
    within(screen.getByTestId("agent-composer")).getByRole("button", { name: "Send" })
  );
  await waitFor(() =>
    expect(sentAttempts(createAgentMessage)).toContainEqual([
      SESSION,
      { body: "try the other branch", delivery: "steer" },
      keyedAttempt,
      DISPATCH_LIVE_VIEW_MESSAGE_SOURCE,
    ])
  );

  cleanup();
  for (const spy of spies.splice(0)) spy.mockRestore();
  renderLiveView({
    agentState: {},
    capabilities: ["aside"],
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  const asideOnly = (await screen.findByRole("combobox", {
    name: "Delivery mode",
  })) as HTMLSelectElement;
  await waitFor(() => expect(asideOnly.value).toBe("aside"));
  expect(
    within(asideOnly)
      .getAllByRole("option")
      .map((option) => option.textContent)
  ).toEqual(["Aside"]);
});

/** A fetch that failed, as the client hands it on: no answer from Dispatch at all. */
const dropped = () =>
  new NetworkError(`/api/v1/agents/${SESSION}/messages`, new TypeError("Failed to fetch"));

/** Types `body` into the live view's composer and presses its Send. */
async function sendFromLiveView(user: UserEvent, body: string): Promise<void> {
  // The box is empty at every call - a press clears it - so the paste is the whole message.
  await user.click(screen.getByPlaceholderText(/delivered as Send/));
  await user.paste(body);
  await user.click(
    within(screen.getByTestId("agent-composer")).getByRole("button", { name: "Send" })
  );
}

// A message sent from the live view is one key, minted when the person presses Send: a fetch that
// fails, or a Dispatch that cannot answer yet, is tried again under it, so the session gets the
// message once. The next press is another message, with a key of its own.
test("the live view's send retries under one key", async () => {
  const createAgentMessage = spyOn(api, "createAgentMessage")
    .mockRejectedValueOnce(dropped())
    .mockRejectedValueOnce(new ApiError(503, { code: "UNAVAILABLE", error: "the server is down" }))
    .mockImplementation(async (_session, input) => message("sent", input.body));
  spies.push(createAgentMessage);
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  const mode = (await screen.findByRole("combobox", {
    name: "Delivery mode",
  })) as HTMLSelectElement;
  await waitFor(() => expect(mode.value).toBe("steer"));

  await onFakeClock(async () => {
    await sendFromLiveView(userOnFakeClock(), "try the other branch");
    expect(createAgentMessage).toHaveBeenCalledTimes(1);
    await act(async () => {
      jest.advanceTimersByTime(1_000);
    });
    expect(createAgentMessage).toHaveBeenCalledTimes(2);
    await act(async () => {
      jest.advanceTimersByTime(2_000);
    });
    expect(createAgentMessage).toHaveBeenCalledTimes(3);
  });
  expect(screen.queryByTestId("agent-send-error")).not.toBeInTheDocument();

  await sendFromLiveView(userEvent.setup(), "and this");
  await waitFor(() => expect(createAgentMessage).toHaveBeenCalledTimes(4));
  const [first, ...later] = sentKeys(createAgentMessage);
  expect(first).toMatch(/^[0-9a-f-]{36}$/);
  expect(later.slice(0, 2)).toEqual([first, first]);
  expect(later[2]).not.toBe(first);
  expect(createAgentMessage.mock.calls.map(([, , , source]) => source)).toEqual(
    Array.from({ length: 4 }, () => DISPATCH_LIVE_VIEW_MESSAGE_SOURCE)
  );
});

// A send belongs to its session, not to the view: the live view going away - here unmounted with
// its page - leaves its send being tried under the key it was pressed with, and every attempt is
// held to its own deadline, nothing cutting it short.
test("leaving the live view leaves its send being tried, under its key", async () => {
  const createAgentMessage = spyOn(api, "createAgentMessage").mockRejectedValue(dropped());
  spies.push(createAgentMessage);
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  const mode = (await screen.findByRole("combobox", {
    name: "Delivery mode",
  })) as HTMLSelectElement;
  await waitFor(() => expect(mode.value).toBe("steer"));

  await onFakeClock(async () => {
    await sendFromLiveView(userOnFakeClock(), "try the other branch");
    await jump(1_000);
    expect(createAgentMessage).toHaveBeenCalledTimes(2);

    cleanup();
    await jump(2_000);
    await jump(4_000);
    expect(createAgentMessage).toHaveBeenCalledTimes(4);
    // Dispatch is back: the send lands, and nothing is tried after it.
    createAgentMessage.mockResolvedValueOnce(message("sent", "try the other branch"));
    await jump(8_000);
    await jump(30 * 60_000);
    expect(createAgentMessage).toHaveBeenCalledTimes(5);
  });
  expect(createAgentMessage.mock.calls.map(([, , bounds, source]) => [bounds, source])).toEqual(
    Array.from({ length: 5 }, () => [keyedAttempt, DISPATCH_LIVE_VIEW_MESSAGE_SOURCE])
  );
  expect(new Set(sentKeys(createAgentMessage)).size).toBe(1);
});

/** The live view for SESSION, its mode settled on Send. */
async function renderSendingView(): Promise<void> {
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  const mode = (await screen.findByRole("combobox", {
    name: "Delivery mode",
  })) as HTMLSelectElement;
  await waitFor(() => expect(mode.value).toBe("steer"));
}

// W25 / INFRA-442. Send is pressable whenever the box holds text: each press is its own write under
// its own key, shown as its own pending turn until Dispatch confirms it, and a later press waits
// only behind an earlier one still being tried - so they reach the session in press order, each
// once. Past a send's deadline its turn says it is still being tried, with Stop trying, and Send
// stays open.
test("Send stays open with text while an earlier send is out or late, and each press is its own turn", async () => {
  const answers: ReturnType<typeof Promise.withResolvers<Message>>[] = [];
  const createAgentMessage = spyOn(api, "createAgentMessage").mockImplementation(() => {
    const answer = Promise.withResolvers<Message>();
    answers.push(answer);
    return answer.promise;
  });
  spies.push(createAgentMessage);
  await renderSendingView();

  await onFakeClock(async () => {
    const user = userOnFakeClock();
    await sendFromLiveView(user, "try the other branch");
    const [held] = screen.getAllByTestId("agent-send-held");
    // The pending turn names the message as the reader's own, at a glance and to a screen reader.
    expect(within(held as HTMLElement).getByText("Your message")).toBeTruthy();
    expect(within(held as HTMLElement).getByText("try the other branch")).toBeTruthy();
    expect(within(held as HTMLElement).getByRole("status").textContent).toBe("Sending…");

    // The field cleared on the press, and the next message goes out as its own press.
    const input = screen.getByPlaceholderText(/delivered as Send/) as HTMLTextAreaElement;
    expect(input.value).toBe("");
    await user.click(input);
    await user.paste("and this");
    expect(sendButton().disabled).toBe(false);
    expect(sendButton().getAttribute("aria-disabled")).toBeNull();
    await user.click(sendButton());
    await tick(0);
    expect(screen.getAllByTestId("agent-send-held")).toHaveLength(2);
    // In press order: the second waits while the first is being tried.
    expect(createAgentMessage).toHaveBeenCalledTimes(1);

    await jump(SEND_DEADLINE_MS);
    const [late] = screen.getAllByTestId("agent-send-held");
    expect(within(late as HTMLElement).getByRole("status").textContent).toBe(KEYED_SEND_LATE_TEXT);
    expect(within(late as HTMLElement).getByRole("button", { name: "Stop trying" })).toBeTruthy();
    await user.click(input);
    await user.paste("a third");
    expect(sendButton().getAttribute("aria-disabled")).toBeNull();
    await user.clear(input);

    await act(async () => {
      answers[0]?.resolve(message("sent", "try the other branch"));
    });
    await tick(0);
    expect(createAgentMessage.mock.calls.map(([, sent]) => sent.body)).toEqual([
      "try the other branch",
      "and this",
    ]);
    await act(async () => {
      answers[1]?.resolve(message("sent", "and this"));
    });
    await tick(0);
  });
  expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument();
  const [first, second] = sentKeys(createAgentMessage);
  expect(second).not.toBe(first);
});

test.each(["already held", "restored after mount"] as const)(
  "a refused Send %s stays after the initial replay",
  async (origin) => {
    const refused = new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused it" });
    answerAgentMessages().mockRejectedValue(refused);
    const stored = "Already in the stored conversation";
    const history = [{ message: message("stored-before-replay", stored), replies: [] }];
    mockDispatch({
      agentState: {},
      agents: [agent],
      messages: () => history,
      putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    });
    const before = newClient();
    before.setQueryData(["whoami"], { event_head: "0", kind: "user", login: "sami" });
    const store = heldSends(before);
    const sendKey = newSendKey();
    const mutationKey = ["agent-composer", SESSION, sendKey];
    store.send(mutationKey, {
      ...agentSend,
      owner: { kind: "session", sessionId: SESSION },
      sendKey,
    });
    await waitFor(() => expect(store.get(mutationKey)?.status).toBe("refused"));

    const client = origin === "already held" ? before : newClient();
    client.setQueryData(["agents", SESSION, "messages"], history);
    renderPage(client, SESSION);
    if (origin === "restored after mount") {
      await screen.findByText(stored);
      expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument();
      act(() => writesOf(client).resume("sami"));
    }
    const row = await screen.findByTestId("agent-send-held");
    expect(within(row).getByRole("button", { name: "Retry" })).toBeInTheDocument();
    expect(
      screen.getByText(stored).compareDocumentPosition(row) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();

    const socket = sockets.latest();
    act(() => socket.open());
    answer(socket, []);
    const at = Date.parse("2026-09-27T21:17:00Z");
    answer(socket, [userFrame(1, at, "Last turn in the replay")]);
    const replayed = await screen.findByText("Last turn in the replay");
    expect(screen.getByTestId("agent-send-held")).toBe(row);
    expect(replayed.compareDocumentPosition(row) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();

    act(() =>
      socket.receive({
        data: userFrame(2, at + 1, "New turn after replay"),
        event: "frame",
        sub: agentSubscription(socket),
        type: "agent",
      })
    );
    const next = await screen.findByText("New turn after replay");
    expect(row.compareDocumentPosition(next) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    act(() => void heldSends(client).discard(mutationKey));
  }
);

test.each([
  [
    "a press before the first stored read",
    "cold",
    ["replay", "press", "post", "read", "echo", "streamed answer", "read Send"],
  ],
  [
    "a press before the first replay",
    "cached",
    ["responding", "press", "post", "replay with answer", "read Send"],
  ],
  [
    "a late replay after Not answering and the first stored read",
    "cached",
    ["not answering", "read", "press", "post", "replay with answer", "read Send"],
  ],
  [
    "a final Unavailable without replay",
    "cold",
    ["press", "unavailable", "read", "post", "read Send and answer"],
  ],
  [
    "a responder with no replay and a later streamed answer",
    "cold",
    [
      "responding",
      "read",
      "live history",
      "press",
      "post",
      "echo",
      "streamed answer",
      "finish older turn",
      "read Send",
    ],
  ],
  [
    "a new turn between POST and echo for a responder with no replay",
    "cold",
    [
      "responding",
      "read",
      "early live history",
      "press",
      "post",
      "MID",
      "echo",
      "streamed answer",
      "read Send",
    ],
  ],
  [
    "a new turn between POST and echo before the first stored read",
    "cold",
    [
      "responding",
      "early live history",
      "press",
      "post",
      "MID",
      "read",
      "echo",
      "streamed answer",
      "read Send",
    ],
  ],
  [
    "a binding read with a stored answer and an older streamed turn already drawn",
    "cold",
    ["responding", "read", "live history", "press", "post", "read Send and answer"],
  ],
  [
    "a failed first stored read and a later streamed answer",
    "cold",
    ["live history", "press", "read fails", "post", "echo", "streamed answer", "read Send"],
  ],
  [
    "a lost POST answer with a tagged turn before the read",
    "cold",
    ["read", "press", "lost POST", "replay with answer", "read Send"],
  ],
  [
    "a Send held at mount with the read before replay",
    "held",
    ["read Send", "replay with answer", "post"],
  ],
  [
    "a Send held at mount with replay before the read",
    "held",
    ["replay with answer", "read Send", "post"],
  ],
  [
    "an echo before the streamed answer",
    "cold",
    ["replay", "press", "post", "echo", "streamed answer", "read Send"],
  ],
  [
    "a streamed answer before the echo",
    "cold",
    ["responding", "read", "live history", "press", "post", "streamed answer", "echo", "read Send"],
  ],
  [
    "an incremental answer received with the first replay",
    "cached",
    ["press", "post", "replay then frame", "echo", "read Send"],
  ],
  [
    "a held Send and its same-millisecond stored answer without replay",
    "held",
    ["responding", "read Send and answer", "post"],
  ],
  [
    "a held Send and a delayed stored answer while Not answering",
    "held",
    ["not answering", "read", "post", "read Send and answer"],
  ],
] as const)("Send placement keeps its row in order: %s", async (_, origin, steps) => {
  const { createAgentMessage, held } = holdSends();
  const firstRead = Promise.withResolvers<AgentConversationRead[]>();
  let thread: AgentConversationRead[] | Promise<AgentConversationRead[]> = firstRead.promise;
  let readPending = true;
  const messagesKey = ["agents", SESSION, "messages"];
  const storedOlder = "Older stored turn";
  const delayedOlder = "Another older turn from the delayed read";
  const streamedOlder = "Older streamed turn";
  const middle = "New turn between POST and echo";
  const body = origin === "held" ? agentSend.draft.body : "Send while history loads";
  const reply = "The answer to this Send";
  const older = [{ message: message("before-send", storedOlder), replies: [] }];
  const delayedHistory = {
    message: message("arrived-late", delayedOlder, { created_at: "2026-09-27T21:16:20Z" }),
    replies: [],
  };
  const sent = message("placement-send", body, { created_at: "2026-09-27T21:17:00.000001Z" });
  const storedAnswer = sessionReply(sent.id, reply);
  // The host clock is ahead of Dispatch's. Echo and answer share a host millisecond.
  const host = Date.parse("2026-09-27T21:18:00Z");
  const olderFrame = userFrame(1, Date.parse("2026-09-27T21:16:16Z"), streamedOlder);
  const olderLiveFrame = (seq: number, streaming: boolean) => {
    const turn = assistantFrame(seq, host, streamedOlder, undefined, streaming);
    return { ...turn, message: { ...turn.message, id: "older-live-turn" } };
  };
  const middleFrame = userFrame(2, host - 1, middle);
  const echo = userFrame(3, host, body, sent.id);
  const streamedAnswer = assistantFrame(4, host, reply);
  mockDispatch({
    agentState: {},
    agents: [agent],
    messages: () => thread,
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  const client = newClient();
  if (origin === "cached") client.setQueryData(messagesKey, older);
  if (origin === "held") {
    client.setQueryData(["whoami"], { event_head: "0", kind: "user", login: "sami" });
    const sendKey = newSendKey();
    heldSends(client).send(["agent-composer", SESSION, sendKey], {
      ...agentSend,
      owner: { kind: "session", sessionId: SESSION },
      sendKey,
    });
  }
  renderPage(client, SESSION);
  const socket = sockets.latest();
  act(() => socket.open());
  const sub = agentSubscription(socket);
  const frame = (data: AgentStreamFrame) =>
    act(() => socket.receive({ data, event: "frame", sub, type: "agent" }));

  async function read(next: AgentConversationRead[]) {
    thread = next;
    await act(async () => {
      if (readPending) {
        firstRead.resolve(next);
        readPending = false;
      } else {
        await client.invalidateQueries({ queryKey: messagesKey });
      }
    });
  }

  async function captureSend() {
    const row = await screen.findByTestId("agent-send-held");
    return { row, text: within(row).getByText(body) };
  }

  let captured = origin === "held" ? await captureSend() : undefined;
  const visibleOlder = new Set(origin === "cached" ? [storedOlder] : []);
  let visibleAnswer = false;
  let visibleMiddle = false;
  for (const step of steps) {
    switch (step) {
      case "press":
        await modeSettled("steer");
        await sendFromLiveView(userEvent.setup(), body);
        captured = await captureSend();
        break;
      case "responding":
      case "not answering":
        answer(socket, [], SESSION, step === "responding");
        expect(connectionStatus()).toEqual([step === "responding" ? "Live" : "Not answering"]);
        break;
      case "unavailable":
        act(() => socket.receive(errorFrame(sub, "OAUTH_SCOPE_REQUIRED", "person scope required")));
        await screen.findByTestId("agent-stream-unavailable");
        break;
      case "early live history":
      case "live history":
      case "replay":
      case "replay with answer":
      case "replay then frame":
        if (step === "live history") {
          frame(olderLiveFrame(1, true));
        } else if (step === "early live history") {
          frame(olderFrame);
        } else if (step === "replay") {
          answer(socket, [olderFrame]);
        } else if (step === "replay with answer") {
          answer(socket, [olderFrame, echo, streamedAnswer]);
        } else {
          act(() => {
            answer(socket, [olderFrame]);
            frame(streamedAnswer);
          });
        }
        await screen.findByText(streamedOlder);
        visibleOlder.add(streamedOlder);
        if (step === "replay with answer" || step === "replay then frame") visibleAnswer = true;
        if (step === "replay with answer" && steps.some((event) => event === "lost POST")) {
          expect(captured?.row).not.toHaveAttribute("data-dispatch-turn");
        }
        break;
      case "finish older turn":
        frame(olderLiveFrame(5, false));
        break;
      case "MID":
        frame(middleFrame);
        visibleMiddle = true;
        break;
      case "echo":
        frame(echo);
        break;
      case "streamed answer":
        frame(streamedAnswer);
        visibleAnswer = true;
        break;
      case "read":
        await read(older);
        await screen.findByText(storedOlder);
        visibleOlder.add(storedOlder);
        break;
      case "read fails":
        await act(async () => {
          firstRead.reject(dropped());
          readPending = false;
        });
        await waitFor(() => expect(client.getQueryState(messagesKey)?.status).toBe("error"));
        break;
      case "read Send":
      case "read Send and answer": {
        await waitFor(() => expect(createAgentMessage).toHaveBeenCalledTimes(1));
        const [key] = sentKeys(createAgentMessage);
        if (key === undefined) throw new Error("Send did not reach Dispatch");
        await read([
          ...older,
          delayedHistory,
          {
            message: { ...sent, send_request_key: key },
            replies:
              step === "read Send and answer"
                ? [{ ...storedAnswer, created_at: "2026-09-27T21:17:00.000002Z" }]
                : [],
          },
        ]);
        await waitFor(() =>
          expect(captured?.row).toHaveAttribute("data-dispatch-turn", `dispatch:${sent.id}`)
        );
        await screen.findByText(storedOlder);
        await screen.findByText(delayedOlder);
        visibleOlder.add(storedOlder);
        visibleOlder.add(delayedOlder);
        if (step === "read Send and answer") visibleAnswer = true;
        break;
      }
      case "post":
      case "lost POST":
        await waitFor(() => expect(held).toHaveLength(1));
        await act(async () => {
          if (step === "post") held[0]?.resolve(sent);
          else held[0]?.reject(new ApiError(409, { code: "KEY_COMMITTED", error: "made" }));
        });
        await waitFor(() =>
          expect(captured?.row).toHaveAttribute("data-testid", "agent-message-user")
        );
        if (step === "lost POST") expect(captured?.row).not.toHaveAttribute("data-dispatch-turn");
        break;
    }

    if (captured === undefined) continue;
    const { row, text } = captured;
    expect(row.isConnected).toBe(true);
    expect(screen.getAllByText(body)).toEqual([text]);
    expect(within(row).getByText(body)).toBe(text);
    for (const olderTurn of visibleOlder) {
      expect(
        screen.getByText(olderTurn).compareDocumentPosition(row) & Node.DOCUMENT_POSITION_FOLLOWING
      ).toBeTruthy();
    }
    if (visibleMiddle) {
      const middleText = await screen.findByText(middle);
      expect(
        row.compareDocumentPosition(middleText) & Node.DOCUMENT_POSITION_FOLLOWING
      ).toBeTruthy();
    }
    if (visibleAnswer) {
      // Check on the first commit with the answer, including when the echo is still missing.
      const answerText = await screen.findByText(reply);
      expect(
        row.compareDocumentPosition(answerText) & Node.DOCUMENT_POSITION_FOLLOWING
      ).toBeTruthy();
    }
  }
});

test("queued Sends stay ahead of a same-millisecond reply despite a fast browser clock", async () => {
  const at = Date.now();
  const { held: answers } = holdSends();
  const first = "First queued Send";
  const second = "Second queued Send";
  const view = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [userFrame(1, at, "Last turn before sending")],
  });
  const history = await screen.findByText("Last turn before sending");
  await modeSettled("steer");

  await onFakeClock(async () => {
    jest.setSystemTime(at + 60 * 60_000);
    const user = userOnFakeClock();
    await sendFromLiveView(user, first);
    await sendFromLiveView(user, second);
    const firstText = screen.getByText(first);
    const secondText = screen.getByText(second);
    expect(
      history.compareDocumentPosition(firstText) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
    await act(async () => {
      answers[0]?.resolve(message("queued-1", first, { created_at: new Date(at).toISOString() }));
    });
    await tick(0);

    view.frame(userFrame(2, at + 1, first, "queued-1"));
    view.frame(assistantFrame(3, at, "The reply to the first Send"));
    await tick(0);
    const reply = screen.getByText("The reply to the first Send");
    expect(screen.getByText(first)).toBe(firstText);
    expect(
      firstText.compareDocumentPosition(secondText) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
    expect(
      secondText.compareDocumentPosition(reply) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();

    await act(async () => {
      answers[1]?.resolve(message("queued-2", second, { created_at: new Date(at).toISOString() }));
    });
    await tick(0);
    expect(screen.getByText(second)).toBe(secondText);
    expect(
      secondText.compareDocumentPosition(reply) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
  });
});

test.each(["before", "after"] as const)(
  "a Send with no POST answer binds on GET with the tagged frame %s the answer and caps temporary acknowledgements at 50",
  async (frameOrder) => {
    const committed = new ApiError(409, { code: "KEY_COMMITTED", error: "made" });
    const { promise, reject } = Promise.withResolvers<Message>();
    const post = answerAgentMessages()
      .mockImplementationOnce(() => promise)
      .mockImplementation(async (_session, { body }) => {
        if (body === "Unseen acknowledgement") throw committed;
        return message(body, body);
      });
    const unread = { message: message("unread", "Older unread thread"), replies: [], unread: true };
    const view = renderLiveView({
      agentState: {},
      messages: [unread],
      putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
      responding: true,
    });
    await modeSettled("steer");
    const body = "Acknowledged before the read";
    await sendFromLiveView(userEvent.setup(), body);
    const original = screen.getByTestId("agent-send-held");
    const text = within(original).getByText(body);
    const frame = userFrame(1, Date.now(), body, "confirmed");
    if (frameOrder === "before") view.frame(frame);
    expect(screen.getByText(body)).toBe(text);
    await act(async () => {
      reject(committed);
    });
    await waitFor(() => expect(original).toHaveAttribute("data-testid", "agent-message-user"));
    expect(original).not.toHaveAttribute("data-dispatch-turn");
    if (frameOrder === "after") view.frame(frame);
    expect(screen.getByText(body)).toBe(text);
    const [key] = sentKeys(post);
    if (key === undefined) throw new Error("Send did not reach Dispatch");
    const read: AgentConversationRead = {
      message: { ...message("confirmed", body), send_request_key: key },
      replies: [],
    };
    await view.storeThread([unread, read]);
    await waitFor(() =>
      expect(original).toHaveAttribute("data-dispatch-turn", "dispatch:confirmed")
    );
    expect(screen.getAllByText(body)).toHaveLength(1);
    expect(screen.getByText(body)).toBe(text);

    const store = heldSends(view);
    await act(async () => {
      for (let index = 0; index < 52; index += 1) {
        const sendKey = newSendKey();
        store.send(["agent-composer", SESSION, sendKey], {
          ...agentSend,
          draft: {
            body: index === 0 ? "Unseen acknowledgement" : `Temporary Send ${index}`,
            replacement: "",
          },
          owner: { kind: "session", sessionId: SESSION },
          sendKey,
        });
      }
    });
    await waitFor(() => {
      expect(post).toHaveBeenCalledTimes(53);
      expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument();
    });
    expect(screen.getAllByTestId("agent-message-user")).toHaveLength(52);
    expect(screen.queryByText("Unseen acknowledgement")).not.toBeInTheDocument();
    expect(screen.queryByText("Temporary Send 1")).not.toBeInTheDocument();
    expect(screen.getByText("Temporary Send 2")).toBeInTheDocument();
    expect(screen.getByText("Temporary Send 51")).toBeInTheDocument();
    expect(screen.getByText("Older unread thread")).toBeInTheDocument();
  }
);

test.each(["posted", "acknowledged"] as const)(
  "a lost-answer Send keeps its tagged turn in one row when a later Send is %s before GET",
  async (laterAnswer) => {
    const { createAgentMessage, held } = holdSends();
    const read = Promise.withResolvers<AgentConversationRead[]>();
    const committed = new ApiError(409, { code: "KEY_COMMITTED", error: "made" });
    const first = message("first-send", "First Send with a lost answer");
    const second = message("second-send", "Second Send with a different body");
    const unrelated = "A tagged turn that matches neither Send";
    const view = renderLiveView({
      agentState: {},
      messages: read.promise,
      putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
      responding: true,
    });
    const user = userEvent.setup();

    try {
      await modeSettled("steer");
      await sendFromLiveView(user, first.body);
      const original = await screen.findByTestId("agent-send-held");
      const originalText = within(original).getByText(first.body);
      const expectOneOriginal = () => {
        expect(screen.getByText(first.body)).toBe(originalText);
        expect(original).toContainElement(originalText);
      };

      await waitFor(() => expect(held).toHaveLength(1));
      await act(async () => {
        held[0]?.reject(committed);
      });
      await waitFor(() => expect(original).toHaveAttribute("data-testid", "agent-message-user"));

      await sendFromLiveView(user, second.body);
      const laterRow = await screen.findByTestId("agent-send-held");
      expect(within(laterRow).getByText(second.body)).toBeVisible();
      await waitFor(() => expect(held).toHaveLength(2));
      const at = Date.now();
      view.frame(userFrame(1, at, first.body, first.id));
      view.frame(userFrame(2, at + 1, unrelated, "unrelated"));
      expectOneOriginal();
      expect(screen.queryByText(unrelated)).not.toBeInTheDocument();

      await act(async () => {
        if (laterAnswer === "posted") held[1]?.resolve(second);
        else held[1]?.reject(committed);
      });
      await waitFor(() => expect(laterRow).toHaveAttribute("data-testid", "agent-message-user"));
      expectOneOriginal();
      expect(screen.getByText(unrelated)).toBeVisible();
      expect(original).not.toHaveAttribute("data-dispatch-turn");
      expect(view.getQueryState(["agents", SESSION, "messages"])?.fetchStatus).toBe("fetching");

      const [key] = sentKeys(createAgentMessage);
      if (key === undefined) throw new Error("First Send did not reach Dispatch");
      await act(async () => {
        read.resolve([{ message: { ...first, send_request_key: key }, replies: [] }]);
      });
      await waitFor(() =>
        expect(original).toHaveAttribute("data-dispatch-turn", `dispatch:${first.id}`)
      );
      expectOneOriginal();
    } finally {
      await act(async () => {
        read.resolve([]);
      });
    }
  }
);

test.each(["before", "after"] as const)(
  "a Send with no POST answer shows a shell refusal while GET is held, with the refusal %s acknowledgement",
  async (frameOrder) => {
    const { held } = holdSends();
    const read = Promise.withResolvers<AgentConversationRead[]>();
    const view = renderLiveView({
      agentState: {},
      messages: read.promise,
      putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
      responding: true,
    });
    const command = "!printf hello";
    const refusal = "The command was not run: this session is shutting down.";

    try {
      await modeSettled("steer");
      await sendFromLiveView(userEvent.setup(), command);
      const row = await screen.findByTestId("agent-send-held");
      const frame = userFrame(1, Date.now(), `${command}\n\n${refusal}`, "confirmed-command");
      if (frameOrder === "before") {
        view.frame(frame);
        expect(screen.queryByText(refusal)).not.toBeInTheDocument();
      }

      await waitFor(() => expect(held).toHaveLength(1));
      await act(async () => {
        held[0]?.reject(new ApiError(409, { code: "KEY_COMMITTED", error: "made" }));
      });
      await waitFor(() => expect(row).toHaveAttribute("data-testid", "agent-message-user"));
      if (frameOrder === "after") view.frame(frame);

      const reason = await screen.findByText(refusal);
      expect(reason).toBeVisible();
      expect(reason.closest('[data-testid="agent-message-user"]')).toHaveAttribute(
        "data-message-id",
        frame.message.id
      );
      expect(screen.getAllByTestId("agent-message-user")).toHaveLength(2);
      expect(within(row).getByText(command)).toBeVisible();
      expect(row).not.toHaveAttribute("data-dispatch-turn");
      expect(view.getQueryState(["agents", SESSION, "messages"])?.fetchStatus).toBe("fetching");
    } finally {
      await act(async () => {
        read.resolve([]);
      });
    }
  }
);

// Dispatch's own refusal ends the send: the message stays on screen in its turn with the reason,
// Retry sends it again under a key of its own - Dispatch would answer the refused key with its
// refusal - and Discard drops it. A refused message holds nothing: Send stays open with text, and
// the next message is not held behind it.
test("a message Dispatch refuses offers Retry under a new key, Discard, and holds nothing", async () => {
  const refused = new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused it" });
  const createAgentMessage = spyOn(api, "createAgentMessage")
    .mockRejectedValueOnce(refused)
    .mockImplementationOnce(async (_session, input) => message("sent", input.body))
    .mockRejectedValue(refused);
  spies.push(createAgentMessage);
  await renderSendingView();
  const user = userEvent.setup();

  await sendFromLiveView(user, "try the other branch");
  const error = await screen.findByTestId("agent-send-error");
  expect(error.textContent).toBe("Could not send: Dispatch refused it");
  await sendFromLiveView(user, "the next one");
  await waitFor(() => expect(createAgentMessage).toHaveBeenCalledTimes(2));
  expect(createAgentMessage.mock.calls[1]?.[1].body).toBe("the next one");

  const held = screen.getByTestId("agent-send-held");
  await user.click(within(held).getByRole("button", { name: "Retry" }));
  await waitFor(() => expect(createAgentMessage).toHaveBeenCalledTimes(3));
  const [first, , retried] = sentKeys(createAgentMessage);
  expect(retried).not.toBe(first);

  await screen.findByTestId("agent-send-error");
  await user.click(
    within(screen.getByTestId("agent-send-held")).getByRole("button", { name: "Discard" })
  );
  expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument();
  expect(sendButton()).toHaveAttribute("title", "Type a message first.");
  expect(createAgentMessage).toHaveBeenCalledTimes(3);
});

// A message whose Send Dispatch refuses is still one element from the press until
// its stored message is drawn. Its Retry goes under a key of its own, and the row it is drawn in
// keeps its element and its text through that Retry and through storage.
test("a refused Send that the person retries keeps its row through the Retry and storage", async () => {
  const refused = new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused it" });
  const createAgentMessage = spyOn(api, "createAgentMessage")
    .mockRejectedValueOnce(refused)
    .mockImplementationOnce(async (_session, input) => message("sent", input.body));
  spies.push(createAgentMessage);
  await renderSendingView();
  const user = userEvent.setup();

  await sendFromLiveView(user, "try the other branch");
  await screen.findByTestId("agent-send-error");
  const row = screen.getByTestId("agent-send-held");
  const text = within(row).getByText("try the other branch");
  await user.click(within(row).getByRole("button", { name: "Retry" }));
  await waitFor(() => expect(createAgentMessage).toHaveBeenCalledTimes(2));
  await waitFor(() => expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument());

  expect(row.isConnected).toBe(true);
  expect(row).toHaveAttribute("data-testid", "agent-message-user");
  expect(screen.getByText("try the other branch")).toBe(text);
});

// A lasting outage would hold the message for good. Once it is late, Stop trying ends it after the
// attempt out: nothing more is sent, the message stays with what a Retry does, and a Retry goes
// under the same key, so it is delivered at most once.
test("Stop trying ends a late live view send, and its Retry goes under the same key", async () => {
  const createAgentMessage = spyOn(api, "createAgentMessage").mockRejectedValue(
    new ApiError(503, { code: "UNAVAILABLE", error: "the server is down" })
  );
  spies.push(createAgentMessage);
  await renderSendingView();

  await onFakeClock(async () => {
    const user = userOnFakeClock();
    await sendFromLiveView(user, "try the other branch");
    for (const wait of [1_000, 2_000, 4_000, 8_000]) await jump(wait);
    expect(screen.queryByRole("button", { name: "Stop trying" })).not.toBeInTheDocument();
    await jump(15_000);
    expect(createAgentMessage).toHaveBeenCalledTimes(5);

    await user.click(screen.getByRole("button", { name: "Stop trying" }));
    await tick(0);
    expect(screen.getByTestId("agent-send-error").textContent).toBe(new SendStoppedError().message);
    await jump(30 * 60_000);
    expect(createAgentMessage).toHaveBeenCalledTimes(5);

    createAgentMessage.mockResolvedValueOnce(message("sent", "try the other branch"));
    await user.click(screen.getByRole("button", { name: "Retry" }));
    await tick(0);
  });
  expect(createAgentMessage).toHaveBeenCalledTimes(6);
  expect(new Set(sentKeys(createAgentMessage)).size).toBe(1);
  expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument();
});

// A session whose plugin cannot reach its conversation advertises no mode, and one that lists only
// capabilities that are no mode takes none either: the live view says a message sent here records
// a failed attempt, before the person sends one, and names which of the two the session is.
test("the live view says a session advertising no delivery mode takes no messages", async () => {
  renderLiveView({
    agentState: {},
    capabilities: [],
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });

  expect((await screen.findByTestId("agent-takes-no-messages")).textContent).toBe(
    "This session advertises no delivery mode, so a message sent here records a failed attempt. A session advertises none while its plugin cannot reach its conversation."
  );

  cleanup();
  for (const spy of spies.splice(0)) spy.mockRestore();
  renderLiveView({
    agentState: {},
    capabilities: ["future-capability"],
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });

  expect((await screen.findByTestId("agent-takes-no-messages")).textContent).toBe(
    "This session advertises no delivery mode, so a message sent here records a failed attempt. None of the capabilities it lists is a delivery mode this Dispatch knows."
  );
  // The capability is no mode, so the composer offers what it offers a session listing none.
  await modeSettled("aside");

  cleanup();
  for (const spy of spies.splice(0)) spy.mockRestore();
  renderLiveView({
    agentState: {},
    capabilities: ["aside"],
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  await screen.findByRole("combobox", { name: "Delivery mode" });
  expect(screen.queryByTestId("agent-takes-no-messages")).not.toBeInTheDocument();
});

// Only a current agent list says a session is gone. One that is refilling says that instead, and
// one Dispatch could not read says that; neither narrows the delivery modes to none.
test("the live view says the session may have ended only from a current agent list", async () => {
  const putAgentState = () => spyOn(api, "putAgentState").mockResolvedValue({ unread_replies: 0 });
  const modes = async () =>
    [
      ...((await screen.findByRole("combobox", { name: "Delivery mode" })) as HTMLSelectElement)
        .options,
    ].map((option) => option.textContent);

  renderLiveView({
    agentState: {},
    agents: new ApiError(503, { code: "ENVOY_REFILLING", error: AGENT_LIST_REFILLING }),
    messages: [],
    putAgentState: putAgentState(),
  });
  expect((await screen.findByTestId("agent-list-refilling")).textContent).toBe(
    AGENT_LIST_REFILLING
  );
  expect(screen.queryByText(/may have ended/)).not.toBeInTheDocument();
  expect(await modes()).toEqual(["Send", "Aside", "BTW"]);

  cleanup();
  for (const spy of spies.splice(0)) spy.mockRestore();
  renderLiveView({
    agentState: {},
    agents: new ApiError(503, { code: "ENVOY_UNAVAILABLE", error: "Envoy listener unreachable" }),
    messages: [],
    putAgentState: putAgentState(),
  });
  await screen.findByTestId("agent-list-unreachable");
  expect(screen.queryByTestId("agent-list-refilling")).not.toBeInTheDocument();
  expect(screen.queryByText(/may have ended/)).not.toBeInTheDocument();
  expect(await modes()).toEqual(["Send", "Aside", "BTW"]);

  cleanup();
  for (const spy of spies.splice(0)) spy.mockRestore();
  renderLiveView({ agentState: {}, agents: [], messages: [], putAgentState: putAgentState() });
  expect((await screen.findByTestId("agent-not-listed")).textContent).toBe(
    "Not in the live session list — it may have ended."
  );
  expect(screen.queryByTestId("agent-list-refilling")).not.toBeInTheDocument();
});

/** An assistant message the session streamed, optionally naming the model that produced it
 *  (LEGION-548); `streaming` leaves the turn mid-way, the session still producing it. */
function assistantFrame(seq: number, at: number, text: string, model?: string, streaming = false) {
  return {
    kind: "message",
    message: {
      at,
      id: `a${at}`,
      parts: [{ text, type: "text" }],
      role: "assistant",
      streaming,
      ...(model === undefined ? {} : { model }),
    },
    seq,
    v: 1,
  } as const satisfies AgentStreamFrame;
}

// The live view names the model next to the session's title, from its most recent turn, and
// marks the turn itself in the transcript (LEGION-548).
test("the live view shows the session's model next to its title and on the turn that produced it", async () => {
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [
      assistantFrame(
        1,
        Date.parse("2026-09-27T21:16:16Z"),
        "Switching to it now.",
        "anthropic/claude-opus-5"
      ),
    ],
  });

  const header = await screen.findByTestId("agent-session-model");
  expect(header.textContent).toBe("anthropic/claude-opus-5");
  const thread = await screen.findByTestId("agent-thread");
  const turnModel = await within(thread).findByTestId("agent-message-model");
  expect(turnModel.textContent).toBe("anthropic/claude-opus-5");
});

// A session whose client never reports a model (a build too old) shows nothing, in the header or
// on the turn, rather than a guess.
test("the live view shows nothing for a session whose client reports no model", async () => {
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [assistantFrame(1, Date.parse("2026-09-27T21:16:16Z"), "Switching to it now.")],
  });

  const thread = await screen.findByTestId("agent-thread");
  await within(thread).findByText("Switching to it now.");
  expect(screen.queryByTestId("agent-session-model")).not.toBeInTheDocument();
  expect(within(thread).queryByTestId("agent-message-model")).not.toBeInTheDocument();
});

// The header says what the relay is doing: connecting until the session's first answer arrives on
// the tab's socket, live from then on, and reconnecting while that socket is lost.
test("the live view connects, goes live on the session's answer, and reconnects with the socket", async () => {
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  expect(connectionStatus()).toEqual(["Connecting to the session"]);

  // An open socket is not yet an answer: the view goes live on its first frame.
  const first = sockets.latest();
  act(() => first.open());
  expect(first.subscribed("agent").view).toEqual({ kind: "agent", session_id: SESSION });
  expect(connectionStatus()).toEqual(["Connecting to the session"]);
  answer(first, [assistantFrame(1, Date.parse("2026-09-27T21:16:16Z"), "Before the restart.")]);
  await within(screen.getByTestId("agent-thread")).findByText("Before the restart.");
  expect(connectionStatus()).toEqual(["Live"]);

  // Dispatch restarting (1012) is a gap the page shows until the next socket opens.
  act(() => first.restart());
  expect(connectionStatus()).toEqual(["Reconnecting"]);
  await waitFor(() => expect(sockets.latest()).not.toBe(first));
  const second = sockets.latest();
  act(() => second.open());
  expect(connectionStatus()).toEqual(["Live"]);
  expect(agentSubscription(second)).toBe(agentSubscription(first));
});

// Dispatch rotates every socket once it reaches its age. The new replay adds turns without
// taking back any turn this view already showed.
test("a rotation keeps older turns while the replay adds new turns", async () => {
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [assistantFrame(1, Date.parse("2026-09-27T21:16:16Z"), "Before the rotation.")],
  });
  const thread = await screen.findByTestId("agent-thread");
  await within(thread).findByText("Before the rotation.");
  expect(connectionStatus()).toEqual(["Live"]);

  const first = sockets.latest();
  act(() => first.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
  expect(sockets.sockets).toHaveLength(2);
  expect(connectionStatus()).toEqual(["Live"]);
  const second = sockets.latest();
  act(() => second.open());
  expect(agentSubscription(second)).toBe(agentSubscription(first));
  expect(connectionStatus()).toEqual(["Live"]);

  answer(second, [assistantFrame(2, Date.parse("2026-09-27T21:17:16Z"), "After the rotation.")]);
  await within(thread).findByText("After the rotation.");
  expect(within(thread).getByText("Before the rotation.")).toBeInTheDocument();
  expect(connectionStatus()).toEqual(["Live"]);
});

test("a gap shows before a streamed turn that borrowed its identically spelled stored key", async () => {
  const body = "Where is the dashboard?";
  const at = Date.parse("2026-09-27T21:16:16Z");
  const tagged = userFrame(3, at, body, "m1");
  const kept = "Before the rotation.";
  renderLiveView({
    agentState: {},
    messages: [{ message: message("m1", body), replies: [] }],
    putAgentState: answerAgentStates(),
    replay: [userFrame(1, at - 2_000, kept)],
  });
  const thread = within(await screen.findByTestId("agent-thread"));
  const row = (await thread.findByText(body)).closest("[data-message-id]");
  expect(row).toHaveAttribute("data-message-id", "dispatch:m1");
  expect(thread.queryByTestId("agent-history-gap")).toBeNull();

  act(() => sockets.latest().drop(LIVE_SOCKET_MAX_AGE_CLOSE));
  const second = sockets.latest();
  act(() => {
    second.open();
    const sub = agentSubscription(second);
    second.receive({ type: "agent", sub, event: "responder", data: { responding: true, v: 1 } });
    second.receive({
      type: "agent",
      sub,
      event: "replay",
      data: {
        frames: [{ ...tagged, message: { ...tagged.message, id: "dispatch:m1" } }],
        session_id: SESSION,
        v: 1,
      },
    });
  });

  const gap = await thread.findByTestId("agent-history-gap");
  expect(gap).toHaveTextContent("Some turns may be missing.");
  expect(gap.previousElementSibling).toBe(thread.getByText(kept).closest("[data-message-id]"));
  expect(gap.nextElementSibling).toBe(row);
});

/** The tab's socket dropping and the next one replaying `frames`, which start after a gap unless
 *  they reach the turns the view held. `earlier` is the host's cursor before them; left out, the
 *  replay is from a plugin with no history to page. */
async function replayAfterDrop(frames: AgentStreamFrame[], earlier?: string): Promise<void> {
  act(() => sockets.latest().drop(LIVE_SOCKET_MAX_AGE_CLOSE));
  const socket = sockets.latest();
  // Awaited: with a cursor, the gap's own read starts from a microtask of the replay's effect.
  await act(async () => {
    socket.open();
    const sub = agentSubscription(socket);
    socket.receive({ type: "agent", sub, event: "responder", data: { responding: true, v: 1 } });
    socket.receive({
      type: "agent",
      sub,
      event: "replay",
      data: { ...(earlier === undefined ? {} : { earlier }), frames, session_id: SESSION, v: 1 },
    });
  });
}

const GAP_AT = Date.parse("2026-09-27T21:16:16Z");
/** The cursor a host gives before the first turn it replays at `GAP_AT`. */
const GAP_CURSOR = `before:u${GAP_AT}`;
const BEFORE_GAP = "The last turn before the socket dropped.";
const AFTER_GAP = "A later turn the same replay carries.";
const GAP_COMMAND = "!cat missing.txt";
const GAP_OUTPUT = "cat: missing.txt: No such file or directory";
const GAP_SEND = "Deploy the dashboard.";

/** A transcript whose first turn after a gap is drawn in `row`, found by a text it shows and its
 *  key: the turn's own row, or one standing in for it. */
interface GapRowShape {
  readonly name: string;
  /** What Dispatch holds for the session when the view opens. */
  readonly messages: AgentConversationRead[];
  /** The first socket's replay after `BEFORE_GAP`, all before the drop. */
  readonly replay: AgentStreamFrame[];
  /** What happens once the first replay shows, before the socket drops. */
  readonly before?: (view: LiveView) => Promise<void>;
  /** The first turn the next socket replays: the newer side of the gap. */
  readonly newer: AgentStreamFrame;
  /** The next replay's cursor (`replayAfterDrop`). */
  readonly earlier: string | undefined;
  readonly row: { readonly text: string; readonly key: RegExp };
}

/** Sends `body`, which Dispatch makes as `sent`, and waits for its row to name that message.
 *  Returns the stand-in that answered the POST. */
async function sendMade(body: string) {
  const post = answerAgentMessages().mockImplementation(async (_session, input) =>
    message("sent", input.body)
  );
  await modeSettled("steer");
  await sendFromLiveView(userEvent.setup(), body);
  const row = screen.getByText(body).closest("[data-message-id]");
  await waitFor(() => expect(row).toHaveAttribute("data-dispatch-turn", "dispatch:sent"));
  return post;
}

/** The person's `!` line stored with the session's report of it, which its own row shows. */
const storedCommandShape = (earlier: string | undefined, name: string): GapRowShape => ({
  before: async () => {
    await screen.findByText(GAP_OUTPUT);
  },
  earlier,
  messages: [
    { message: message("cmd", GAP_COMMAND), replies: [sessionReply("cmd", SHELL_REPORT)] },
  ],
  name,
  newer: userFrame(3, GAP_AT, SHELL_REPORT, "cmd"),
  replay: [],
  row: { key: /^dispatch:cmd$/, text: GAP_COMMAND },
});

const GAP_ROW_SHAPES: GapRowShape[] = [
  {
    earlier: GAP_CURSOR,
    messages: [],
    name: "a turn typed at the session's terminal, in its own row",
    newer: userFrame(3, GAP_AT, "Typed at the terminal."),
    replay: [],
    row: { key: new RegExp(`^u${GAP_AT}$`), text: "Typed at the terminal." },
  },
  storedCommandShape(GAP_CURSOR, "a `!` report whose stored command already shows it"),
  storedCommandShape(undefined, "a `!` report its stored command shows, from an older plugin"),
  {
    before: async () => {
      const row = screen.getByText(GAP_COMMAND).closest("[data-message-id]");
      await waitFor(() => expect(row).toHaveAttribute("data-message-id", "dispatch:cmd"));
    },
    earlier: GAP_CURSOR,
    messages: [{ message: message("cmd", GAP_COMMAND), replies: [] }],
    name: "a second echo of one `!` command",
    newer: userFrame(3, GAP_AT, SHELL_REPORT, "cmd"),
    replay: [userFrame(2, GAP_AT - 1_000, SHELL_REPORT, "cmd")],
    row: { key: /^dispatch:cmd$/, text: GAP_COMMAND },
  },
  {
    before: async () => {
      // Dispatch made the message but its answer was lost: the Send waits for its read.
      answerAgentMessages().mockRejectedValue(
        new ApiError(409, { code: "KEY_COMMITTED", error: "made" })
      );
      await modeSettled("steer");
      await sendFromLiveView(userEvent.setup(), GAP_SEND);
      const row = screen.getByText(GAP_SEND).closest("[data-message-id]");
      await waitFor(() => expect(row).toHaveAttribute("data-testid", "agent-message-user"));
    },
    earlier: GAP_CURSOR,
    messages: [],
    name: "a turn a Send holds back until a read names its message",
    newer: userFrame(3, GAP_AT, GAP_SEND, "made"),
    replay: [],
    row: { key: /^send:/, text: GAP_SEND },
  },
  {
    before: async (view) => {
      await sendMade(GAP_SEND);
      view.frame(userFrame(2, GAP_AT - 1_000, GAP_SEND, "sent"));
    },
    earlier: GAP_CURSOR,
    messages: [],
    name: "a repeat of a turn a Send already took",
    newer: userFrame(3, GAP_AT, GAP_SEND, "sent"),
    replay: [],
    row: { key: /^send:/, text: GAP_SEND },
  },
  {
    before: async (view) => {
      const [key] = sentKeys(await sendMade(GAP_COMMAND));
      if (key === undefined) throw new Error("Send did not reach Dispatch");
      await view.storeThread([
        {
          message: { ...message("sent", GAP_COMMAND), send_request_key: key },
          replies: [sessionReply("sent", SHELL_REPORT)],
        },
      ]);
      await screen.findByText(GAP_OUTPUT);
      view.frame(userFrame(2, GAP_AT - 1_000, SHELL_REPORT, "sent"));
    },
    earlier: GAP_CURSOR,
    messages: [],
    name: "a repeat of a `!` report a Send already took",
    newer: userFrame(3, GAP_AT, SHELL_REPORT, "sent"),
    replay: [],
    row: { key: /^send:/, text: GAP_COMMAND },
  },
];

// Every gap in the view shows its line. History names the turn after a gap by its frame, and a
// frame the transcript draws in no row of its own - a report its stored command already shows, a
// repeat of one turn, a turn a Send holds back or took - is shown by the row standing in for it,
// so the line sits just before that row.
test.each(GAP_ROW_SHAPES)(
  "a gap's line is drawn just before the row that shows its newer turn: $name",
  async ({ before, earlier, messages, newer, replay, row }) => {
    // The gap's own read stays out, so the line stays as the replay drew it.
    spies.push(
      spyOn(api, "getAgentStreamHistory").mockReturnValue(new Promise<never>(() => undefined))
    );
    const view = renderLiveView({
      agentState: {},
      messages,
      putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
      replay: [assistantFrame(1, GAP_AT - 2_000, BEFORE_GAP), ...replay],
    });
    const thread = within(await screen.findByTestId("agent-thread"));
    await thread.findByText(BEFORE_GAP);
    await before?.(view);

    await replayAfterDrop([newer, assistantFrame(4, GAP_AT + 1_000, AFTER_GAP)], earlier);
    await thread.findByText(AFTER_GAP);
    const holder = thread.getByText(row.text).closest("[data-message-id]");
    expect(holder?.getAttribute("data-message-id")).toMatch(row.key);
    const lines = thread.queryAllByTestId("agent-history-gap");
    expect(lines).toHaveLength(1);
    const [line] = lines as [HTMLElement];
    expect(line).toHaveTextContent("Some turns may be missing.");
    // The replay's cursor decides the line: a page to read, or none from an older plugin.
    if (earlier === undefined) {
      expect(line).toHaveTextContent("This session cannot send earlier turns.");
    } else {
      expect(within(line).getByRole("button", { name: "Load missing turns" })).toBeTruthy();
    }
    expect(line.nextElementSibling).toBe(holder);
  }
);

// Dispatch relays a session's conversation only to a credential holding the `person` scope, which
// a signed-in browser holds. Refused, the view says it cannot reach the conversation, and that
// holds for this session: no reconnect of the tab's socket sends the view again or shows it
// reconnecting.
test("a missing-scope refusal shows the view unavailable", async () => {
  const queryClient = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  // The app's event feed rides the same socket, so the socket outlives the refused view.
  liveSocketFor(queryClient).subscribeEvents({
    onEvent: () => undefined,
    onStart: () => undefined,
    since: () => null,
  });
  const first = sockets.latest();
  act(() => first.open());
  act(() =>
    first.receive(
      errorFrame(
        agentSubscription(first),
        "OAUTH_SCOPE_REQUIRED",
        "this socket's credential does not hold the person scope, which watching an agent's conversation requires"
      )
    )
  );
  expect((await screen.findByTestId("agent-stream-unavailable")).textContent).toBe(
    "This Dispatch cannot reach the session's conversation."
  );
  expect(connectionStatus()).toEqual(["This session's conversation is unavailable"]);

  act(() => first.restart());
  expect(connectionStatus()).toEqual(["This session's conversation is unavailable"]);
  await waitFor(() => expect(sockets.latest()).not.toBe(first));
  const second = sockets.latest();
  act(() => second.open());
  expect(second.subscribes().map((frame) => frame.view.kind)).toEqual(["events"]);
  expect(connectionStatus()).toEqual(["This session's conversation is unavailable"]);
  expect(screen.getByTestId("agent-stream-unavailable")).toBeTruthy();
});

// Two live views in one tab are two subscriptions on the tab's one socket, each answered on its
// own; leaving one lets only its subscription go.
test("two agent views share the tab's socket", async () => {
  const REVIEWER = "01a0e090-4848-7473-acc5-fc96e6a646d4";
  mockDispatch({
    agentState: {},
    agents: [agent, { ...agent, session_id: REVIEWER, title: "Reviewer" }],
    messages: () => [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  const queryClient = newClient();
  const planner = renderPage(queryClient, SESSION);
  const reviewer = renderPage(queryClient, REVIEWER);
  expect(sockets.sockets).toHaveLength(1);
  const socket = sockets.latest();
  act(() => socket.open());
  expect(socket.subscribes().map((frame) => frame.view)).toEqual([
    { kind: "agent", session_id: SESSION },
    { kind: "agent", session_id: REVIEWER },
  ]);
  expect(agentSubscription(socket, SESSION)).not.toBe(agentSubscription(socket, REVIEWER));

  const at = Date.parse("2026-09-27T21:16:16Z");
  answer(socket, [assistantFrame(1, at, "Planning the change.")], SESSION);
  answer(socket, [assistantFrame(1, at, "Reviewing the change.")], REVIEWER);
  await within(planner.container).findByText("Planning the change.");
  await within(reviewer.container).findByText("Reviewing the change.");
  expect(within(planner.container).queryByText("Reviewing the change.")).not.toBeInTheDocument();
  expect(within(reviewer.container).queryByText("Planning the change.")).not.toBeInTheDocument();
  expect(connectionStatus(planner.container)).toEqual(["Live"]);
  expect(connectionStatus(reviewer.container)).toEqual(["Live"]);

  const plannerSub = agentSubscription(socket, SESSION);
  planner.unmount();
  expect(socket.unsubscribes()).toEqual([{ type: "unsubscribe", sub: plannerSub }]);
  await Promise.resolve();
  expect(socket.closedWith).toBeUndefined();
  act(() =>
    socket.receive({
      type: "agent",
      sub: agentSubscription(socket, REVIEWER),
      event: "frame",
      data: assistantFrame(2, at + 1_000, "Still reviewing."),
    })
  );
  await within(reviewer.container).findByText("Still reviewing.");
  expect(sockets.sockets).toHaveLength(1);
});

/** The slash commands a session advertises (LEGION-394), in the order it lists them: one only its
 *  own terminal runs, listed first, and a prompt whose name holds another's as a substring. */
const COMMANDS: AgentStreamCommand[] = [
  { description: "Start a new session", name: "new", source: "builtin", terminalOnly: true },
  { description: "Compact the session's context", name: "compact", source: "builtin" },
  { description: "Show background jobs", name: "jobs", source: "builtin" },
  { name: "recompile", source: "prompt" },
];

function commandsFrame(seq: number, commands: AgentStreamCommand[]) {
  return { commands, kind: "commands", seq, v: 1 } as const satisfies AgentStreamFrame;
}

/** The live view of a session that sent `commands`, or none, with its composer's input. */
async function renderWithCommands(commands?: AgentStreamCommand[]): Promise<HTMLTextAreaElement> {
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: commands === undefined ? [] : [commandsFrame(1, commands)],
  });
  const mode = (await screen.findByRole("combobox", {
    name: "Delivery mode",
  })) as HTMLSelectElement;
  await waitFor(() => expect(mode.value).toBe("steer"));
  return within(screen.getByTestId("agent-composer")).getByRole("textbox") as HTMLTextAreaElement;
}

/**
 * Writes `value` into the live composer, as one edit: the trigger popover follows every edit,
 * and a `clear` before the paste would be a delete it follows and a list it closed.
 */
async function type(user: UserEvent, input: HTMLTextAreaElement, value: string): Promise<void> {
  await user.click(input);
  await user.keyboard("{Control>}a{/Control}");
  await user.paste(value);
}

/** Moves the caret back to `at` with the arrow key a person would use: the composer reads
 *  `selectionStart` on every move of the caret, which is how the menu follows the caret rather
 *  than the last keystroke. The caret sits at the end of what was written. */
async function caretAt(user: UserEvent, input: HTMLTextAreaElement, at: number): Promise<void> {
  await user.keyboard("{ArrowLeft}".repeat(input.value.length - at));
}

function commandOptions(): string[] {
  return within(screen.getByRole("listbox", { name: "Slash commands" }))
    .queryAllByRole("option")
    .map((option) => option.textContent ?? "");
}

/** The three delivery-mode rows this session's list leads with, in the "Send as" order. */
const MODE_OPTIONS = ["Senddelivery mode", "Asidedelivery mode", "BTWdelivery mode"];

// A message that starts with `/` is a command line at the session's terminal, so the composer
// completes the session's own commands there, behind the delivery modes the list always offers:
// every runnable command first, one only its terminal runs after them (listed, so the person
// learns it will not run here), and as the person types, names that start with what they typed
// before names that merely hold it.
test("the composer completes the session's slash commands, filtering as the person types", async () => {
  const user = userEvent.setup();
  const input = await renderWithCommands(COMMANDS);
  await waitFor(() => expect(input.placeholder).toContain("/"));

  await type(user, input, "/");
  await waitFor(() =>
    expect(commandOptions()).toEqual([
      ...MODE_OPTIONS,
      "/compactCompact the session's context",
      "/jobsShow background jobs",
      "/recompile",
      "/newterminal onlyStart a new session",
    ])
  );

  await type(user, input, "/comp");
  await waitFor(() =>
    expect(commandOptions()).toEqual(["/compactCompact the session's context", "/recompile"])
  );
});

// Picking a command writes what the person would have typed at the terminal, never a directive
// the session would receive as markup, and Send carries it to the session unchanged.
test("picking a command puts /name in the message as plain text, and Enter sends it unchanged", async () => {
  const user = userEvent.setup();
  const createAgentMessage = spyOn(api, "createAgentMessage").mockImplementation(
    async (_session, input) => message("sent", input.body)
  );
  spies.push(createAgentMessage);
  const input = await renderWithCommands(COMMANDS);

  await type(user, input, "/co");
  await waitFor(() => expect(commandOptions()).toHaveLength(2));
  // The paste left the caret in the input, so Enter reaches the open list.
  await user.keyboard("{Enter}");
  await waitFor(() => expect(input.value).toBe("/compact "));
  expect(screen.queryByRole("listbox", { name: "Slash commands" })).not.toBeInTheDocument();

  // With the list closed Enter is the composer's own Send again.
  await user.keyboard("{Enter}");
  await waitFor(() =>
    expect(sentAttempts(createAgentMessage)).toContainEqual([
      SESSION,
      { body: "/compact", delivery: "steer" },
      keyedAttempt,
      DISPATCH_LIVE_VIEW_MESSAGE_SOURCE,
    ])
  );
});

// The list is the keyboard's while it is open, and Escape hands Enter back to sending.
test("arrow keys move through the commands, and after Escape Enter sends what was typed", async () => {
  const user = userEvent.setup();
  const createAgentMessage = spyOn(api, "createAgentMessage").mockImplementation(
    async (_session, input) => message("sent", input.body)
  );
  spies.push(createAgentMessage);
  const input = await renderWithCommands(COMMANDS);

  await type(user, input, "/");
  await waitFor(() => expect(commandOptions()).toHaveLength(MODE_OPTIONS.length + 4));
  // Four steps down from the first mode row reaches the second command, so the arrows are shown
  // crossing from the modes into the session's own commands.
  await user.keyboard("{ArrowDown}".repeat(4));
  await waitFor(() =>
    expect(
      within(screen.getByRole("listbox", { name: "Slash commands" })).getByRole("option", {
        selected: true,
      }).textContent
    ).toBe("/jobsShow background jobs")
  );
  await user.keyboard("{Tab}");
  await waitFor(() => expect(input.value).toBe("/jobs "));

  await type(user, input, "/rec");
  await waitFor(() => expect(commandOptions()).toEqual(["/recompile"]));
  await user.keyboard("{Escape}");
  await waitFor(() =>
    expect(screen.queryByRole("listbox", { name: "Slash commands" })).not.toBeInTheDocument()
  );
  await user.keyboard("{Enter}");
  await waitFor(() =>
    expect(sentAttempts(createAgentMessage)).toContainEqual([
      SESSION,
      { body: "/rec", delivery: "steer" },
      keyedAttempt,
      DISPATCH_LIVE_VIEW_MESSAGE_SOURCE,
    ])
  );
});

// A session with every skill installed lists hundreds of commands; the list shows the best
test("a session with hundreds of commands shows fifty of them", async () => {
  const user = userEvent.setup();
  const many = Array.from({ length: 300 }, (_, index) => ({
    name: `skill:s${String(index).padStart(3, "0")}`,
    source: "skill" as const,
  }));
  const input = await renderWithCommands(many);

  await type(user, input, "/");
  await waitFor(() => expect(commandOptions()).toHaveLength(MODE_OPTIONS.length + 50));
  expect(commandOptions()[MODE_OPTIONS.length]).toBe("/skill:s000");
});

// A command completion is offered only where the session has a list and takes the box as input
// it runs: a session that sent no command list has nothing to complete, and a BTW is a side
// question the session answers rather than input it runs. Neither placeholder names commands.
// The delivery modes are the list's own rows and are offered throughout, since picking one is
// how a reader leaves BTW without reaching for the header, so both placeholders still name the
// key that opens them. A query no mode and no command matches opens no list at all: an empty
// listbox says nothing and would take the Enter meant for Send.
test("no command completion is offered without a command list or in BTW", async () => {
  const user = userEvent.setup();
  const silent = await renderWithCommands();
  expect(silent.placeholder).toContain("/ for send modes");
  expect(silent.placeholder).not.toContain("commands");
  await type(user, silent, "/");
  await waitFor(() => expect(commandOptions()).toEqual(MODE_OPTIONS));

  // The second page opens the same session for the same login in the same tab, which restores
  // the draft the first page kept for a reload, so the first page's person signs out first.
  cleanup();
  for (const spy of spies.splice(0)) spy.mockRestore();
  for (const client of clients.splice(0)) {
    liveViewsOf(client).signOut("sami");
    liveSocketFor(client).close();
  }
  const input = await renderWithCommands(COMMANDS);

  await user.selectOptions(screen.getByRole("combobox", { name: "Delivery mode" }), "btw");
  await waitFor(() => expect(input.placeholder).toContain("delivered as BTW"));
  expect(input.placeholder).toContain("/ for send modes");
  expect(input.placeholder).not.toContain("commands");
  await type(user, input, "/");
  await waitFor(() => expect(commandOptions()).toEqual(MODE_OPTIONS));
  await onFakeClock(async () => {
    await type(userOnFakeClock(), input, "/co");
    await jump(50);
  });
  expect(slashList()).not.toBeInTheDocument();
});

/** A description longer than its row, which the list shows whole rather than cutting (R5). */
const ASD_DESCRIPTION =
  "Use when English text must be parsed without a human to resolve ambiguity: tool descriptions, specifications, and the prompts a session runs unattended.";

/** A session whose list holds a skill. A skill reaches the viewer as `skill:<name>`
 *  (`AgentStreamCommand` in `packages/contracts/src/agent-stream.ts`, and the publisher's
 *  `refreshAgentStreamCommands` passes the host's names through), which is what a pick at the
 *  start of the message sends and what a pick inside a sentence drops. */
const SKILLS: AgentStreamCommand[] = [
  { description: "Compact the session's context", name: "compact", source: "builtin" },
  { description: ASD_DESCRIPTION, name: "skill:asd-ste100", source: "skill" },
];

function slashList(): HTMLElement | null {
  return screen.queryByRole("listbox", { name: "Slash commands" });
}

/** What the menu offers with `text` in the box and the caret at its end. The box is emptied
 *  first, so each answer is this text's and not the last one's. */
async function optionsFor(
  user: UserEvent,
  input: HTMLTextAreaElement,
  text: string
): Promise<string[]> {
  await typeAfresh(user, input, text);
  await waitFor(() => expect(slashList()).not.toBeNull());
  return commandOptions();
}

/** Whether the menu opens at all for `text`. Nothing opening is no event to wait for, so this
 *  gives the view its moment on the fake clock, where the moment costs no real time, and then
 *  looks, as the cases above for a BTW do. */
async function opensFor(input: HTMLTextAreaElement, text: string): Promise<boolean> {
  await onFakeClock(async () => {
    await typeAfresh(userOnFakeClock(), input, text);
    await jump(50);
  });
  return slashList() !== null;
}

/** Empties the box, then writes `text` in it. The emptying is an edit of its own, so the menu
 *  the case before left open is closed before this text arrives. */
async function typeAfresh(
  user: UserEvent,
  input: HTMLTextAreaElement,
  text: string
): Promise<void> {
  await user.clear(input);
  await waitFor(() => expect(slashList()).toBeNull());
  await type(user, input, text);
}

// The menu belongs to the `/` the caret sits in, wherever that is: a person naming a skill
// halfway through a sentence gets the same help as one typing a command line. A `/` inside a
// word is part of that word - a path, a date - and completing it would wreck what was typed.
// The delivery modes lead every list the `/` opens, wherever that `/` sits: picking one is how
// a reader sets "Send as" without reaching for the row under the box.
test("the menu opens for a / at the start, after a space and after a line break, never inside a word", async () => {
  const user = userEvent.setup();
  const input = await renderWithCommands(SKILLS);
  const whole = [`/compactCompact the session's context`, `/skill:asd-ste100${ASD_DESCRIPTION}`];

  expect(await optionsFor(user, input, "/")).toEqual([...MODE_OPTIONS, ...whole]);
  expect(await optionsFor(user, input, "please read /")).toEqual([...MODE_OPTIONS, ...whole]);
  expect(await optionsFor(user, input, "please read\n/")).toEqual([...MODE_OPTIONS, ...whole]);
  expect(await optionsFor(user, input, "please read /asd")).toEqual([
    `/skill:asd-ste100${ASD_DESCRIPTION}`,
  ]);

  expect(await opensFor(input, "please read/asd")).toBe(false);
  expect(await opensFor(input, "docs/asd")).toBe(false);
});

// What a pick writes is what the message means there. At the start it is the command line the
// session runs, with the `skill:` the session knows the skill by; inside a sentence nothing is
// run, so it is the skill's own name, with neither the slash nor that prefix.
test("a pick at the start writes the runnable command, and one inside a sentence the bare name", async () => {
  const user = userEvent.setup();
  const createAgentMessage = spyOn(api, "createAgentMessage").mockImplementation(
    async (_session, input) => message("sent", input.body)
  );
  spies.push(createAgentMessage);
  const input = await renderWithCommands(SKILLS);

  await type(user, input, "/skil");
  await waitFor(() => expect(commandOptions()).toHaveLength(1));
  // The paste left the caret in the box, so Tab reaches the open list, which picks on it.
  await user.keyboard("{Tab}");
  await waitFor(() => expect(input.value).toBe("/skill:asd-ste100 "));

  // Send carries that command line to the session unchanged, which is what makes it runnable.
  await user.keyboard("{Enter}");
  await waitFor(() =>
    expect(sentAttempts(createAgentMessage)).toContainEqual([
      SESSION,
      { body: "/skill:asd-ste100", delivery: "steer" },
      keyedAttempt,
      DISPATCH_LIVE_VIEW_MESSAGE_SOURCE,
    ])
  );

  await type(user, input, "please read /asd");
  await waitFor(() => expect(commandOptions()).toHaveLength(1));
  await user.keyboard("{Tab}");
  await waitFor(() => expect(input.value).toBe("please read asd-ste100 "));

  // The caret inside the name, with the sentence running on after it: the pick replaces that
  // token and nothing else, so the rest of what was written stays where it was.
  await type(user, input, "please read /asd before you start");
  await waitFor(() => expect(slashList()).toBeNull());
  await caretAt(user, input, "please read /asd".length);
  await waitFor(() => expect(commandOptions()).toHaveLength(1));
  await user.keyboard("{Tab}");
  await waitFor(() => expect(input.value).toBe("please read asd-ste100 before you start"));
});

// A row is read to learn what the command does. Cut at the row's width, the half that says it is
// the half that goes, so the description wraps instead of ending in an ellipsis.
test("a row shows its whole description rather than cutting it", async () => {
  const user = userEvent.setup();
  const input = await renderWithCommands(SKILLS);

  await type(user, input, "/asd");
  await waitFor(() => expect(commandOptions()).toHaveLength(1));
  const row = within(screen.getByRole("listbox", { name: "Slash commands" })).getByRole("option");
  const description = within(row).getByText(ASD_DESCRIPTION);
  expect(description.className).not.toContain("truncate");
  expect(description.className).not.toContain("line-clamp");
  expect(description).not.toHaveAttribute("title");
});

// Picking a mode from the list is the header's "Send as" pick: it sets the mode, writes nothing
// into the message, and keeps whatever was typed after the name.
test("picking a delivery mode from the slash list sets Send as and writes no text", async () => {
  const user = userEvent.setup();
  const input = await renderWithCommands(COMMANDS);
  const mode = screen.getByRole("combobox", { name: "Delivery mode" }) as HTMLSelectElement;

  await type(user, input, "/bt");
  await waitFor(() => expect(commandOptions()).toEqual(["BTWdelivery mode"]));
  await user.keyboard("{Enter}");
  await waitFor(() => expect(mode.value).toBe("btw"));
  expect(input.value).toBe("");
  expect(screen.queryByRole("listbox", { name: "Slash commands" })).not.toBeInTheDocument();
});

// The highlight is the reader's until they move it. The page renders again at every frame of the
// stream, and a list the popover is handed anew puts its highlight back on its first row, so a
// reader arrowing down while the session wrote was sent back to Send. The session sent no
// commands, so both lists the popover is handed - the modes and the commands - are the view's own.
test("a frame of the stream leaves the / list's highlight on the row the reader moved to", async () => {
  const user = userEvent.setup();
  const view = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [],
  });
  const input = await modeSettled("steer");

  await type(user, input, "/");
  await waitFor(() => expect(commandOptions()).toEqual(MODE_OPTIONS));
  const list = screen.getByRole("listbox", { name: "Slash commands" });
  await user.keyboard("{ArrowDown}");
  await waitFor(() =>
    expect(within(list).getByRole("option", { selected: true }).textContent).toBe(
      "Asidedelivery mode"
    )
  );
  view.frame(assistantFrame(1, Date.parse("2026-09-27T21:16:16Z"), "Still reading the diff."));
  await within(screen.getByTestId("agent-thread")).findByText("Still reading the diff.");
  expect(within(list).getByRole("option", { selected: true }).textContent).toBe(
    "Asidedelivery mode"
  );

  // Enter picks the row the reader moved to.
  await user.keyboard("{Enter}");
  const mode = screen.getByRole("combobox", { name: "Delivery mode" }) as HTMLSelectElement;
  await waitFor(() => expect(mode.value).toBe("aside"));
});

/** The models a session lists, in its own order: two providers interleaved, and a custom
 *  provider's id holding an `@` and a trailing `:<level>`, which a pick must send unchanged. */
const MODELS = ["anthropic/model-a", "openai/model-c", "anthropic/model-b", "custom/model@v2:high"];

/** A reported settings frame (INFRA-195): model-a at thinking `auto`, unless `fields` say
 *  otherwise. */
function settingsFrame(
  seq: number,
  fields: Partial<Omit<AgentStreamSettingsReported, "kind" | "reported" | "seq" | "v">> = {}
): AgentStreamFrame {
  return {
    kind: "settings",
    model: "anthropic/model-a",
    models: MODELS,
    reported: true,
    seq,
    thinking: { level: "auto", levels: ["auto", "low", "high"] },
    v: 1,
    ...fields,
  };
}

/** The commands of a session that runs `/model` and `/effort` from Dispatch. */
const SWITCHES: AgentStreamCommand[] = [
  ...COMMANDS,
  { name: "model", source: "builtin" },
  { name: "effort", source: "builtin" },
];

/** The live view of a session reporting `replay`, once its model picker is on screen. */
async function renderWithPickers(replay: AgentStreamFrame[]): Promise<LiveView> {
  const view = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay,
  });
  await screen.findByRole("combobox", { name: "Model" });
  return view;
}

function picker(name: "Model" | "Thinking level"): HTMLSelectElement {
  return screen.getByRole("combobox", { name }) as HTMLSelectElement;
}

/** Whether a pending switch holds the picker: `aria-disabled`, so it keeps focus and its keys. */
function held(select: HTMLSelectElement): boolean {
  return select.getAttribute("aria-disabled") === "true";
}

/** Answers each switch's send as Dispatch stores it: the person's message, its attempt sent. */
function spyOnSwitchSends() {
  let count = 0;
  const createAgentMessage = answerAgentMessages().mockImplementation(async (_session, input) => {
    count += 1;
    return message(`switch-${count}`, input.body);
  });
  spies.push(createAgentMessage);
  return createAgentMessage;
}

/** The session's reply to stored message `id`. */
function sessionReply(id: string, body: string): Message {
  return message(`reply-${id}`, body, {
    author: { id: SESSION, kind: "session" },
    created_at: "2026-09-27T21:17:16Z",
    in_reply_to: id,
  });
}

// The header shows the model and thinking level the session's newest settings frame reports
// (INFRA-195), over the last turn's model, before any turn runs on them, and a change made
// anywhere else (the terminal, a fallback) as its frame arrives. What the header renders of a
// view, the pickers' options and keys included, is `SessionSettings.test.tsx`'s.
test("the header shows the model and thinking level each settings frame reports, as it arrives", async () => {
  const view = await renderWithPickers([
    assistantFrame(1, Date.parse("2026-09-27T21:16:16Z"), "Done.", "anthropic/old-model"),
    settingsFrame(2),
    commandsFrame(3, SWITCHES),
  ]);

  expect(picker("Model").value).toBe("anthropic/model-a");
  expect(screen.getByTestId("agent-session-model").textContent).toBe("anthropic/model-a");
  expect(picker("Thinking level").value).toBe("auto");
  expect(screen.queryByTestId("agent-settings-notice")).not.toBeInTheDocument();

  view.frame(
    settingsFrame(4, {
      model: "openai/fallback",
      thinking: { level: null, levels: ["low", "high"] },
    })
  );
  await waitFor(() => expect(picker("Model").value).toBe("openai/fallback"));
  expect(screen.getByTestId("agent-session-model").textContent).toBe("openai/fallback");
  expect(picker("Thinking level").value).toBe("");
  expect(screen.getByTestId("agent-session-thinking").textContent).toBe("model default");
});

// A session that does not answer the live view at all gets no settings notice: the empty
// transcript's own explanation says why, and the header says it is not answering rather than live.
test("a session not answering the live view keeps the empty transcript's explanation, no settings notice", async () => {
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    responding: false,
  });
  expect(await screen.findByTestId("agent-thread-empty")).toHaveTextContent(
    "This session is not answering the live view"
  );
  expect(screen.getByTestId("agent-thread-empty")).toHaveTextContent(NOT_ANSWERING_EMPTY_TEXT);
  expect(screen.queryByTestId("agent-silence-line")).not.toBeInTheDocument();
  expect(screen.queryByTestId("agent-settings-notice")).not.toBeInTheDocument();
  expect(connectionStatus()).toEqual(["Not answering"]);
  expect(screen.getByTitle("Connection to the session's conversation: Not answering")).toBeTruthy();
});

// INFRA-4325, R2. A session that does not answer the live view while Dispatch keeps messages
// with it shows those messages, with one line above them, outside the scroller, saying why
// nothing streams in; the empty slot's text is not drawn as well. Its answering again takes the
// header back to live and the line away, without a reload.
test("a session not answering the live view shows Dispatch's messages under a line that says so", async () => {
  const view = renderLiveView({
    agentState: {},
    messages: conversation,
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    responding: false,
  });
  const thread = await screen.findByTestId("agent-thread");
  await within(thread).findByText("Where is the dashboard?");
  expect(within(thread).getAllByTestId("agent-dispatch-reply")).toHaveLength(2);
  const line = screen.getByTestId("agent-silence-line");
  expect(line.textContent).toBe(NOT_ANSWERING_NOTICE);
  expect(within(thread).queryByTestId("agent-silence-line")).not.toBeInTheDocument();
  expect(screen.queryByTestId("agent-thread-empty")).not.toBeInTheDocument();
  expect(connectionStatus()).toEqual(["Not answering"]);
  expect(screen.getByTitle("Connection to the session's conversation: Not answering")).toBeTruthy();

  view.respond(true);
  expect(connectionStatus()).toEqual(["Live"]);
  expect(screen.queryByTestId("agent-silence-line")).not.toBeInTheDocument();
  expect(screen.queryByTestId("agent-thread-empty")).not.toBeInTheDocument();
});

// A view that showed turns the session streamed can lose the turns that came after them: Dispatch
// ends a view whose session stops answering while the view waits for its replay, and the view the
// page opens again hears that nobody answers. The line above the turns the view holds then says
// that records may be missing, beside why the session is not answering.
test("the not-answering line above turns the session streamed says records may be missing", async () => {
  const view = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [userFrame(1, 1, "Check the backfill.")],
    responding: true,
  });
  const thread = await screen.findByTestId("agent-thread");
  await within(thread).findByText("Check the backfill.");
  view.frame(assistantFrame(2, 2, "Reading the backfill log."));
  const streamed = await within(thread).findByText("Reading the backfill log.");
  expect(screen.queryByTestId("agent-silence-line")).not.toBeInTheDocument();

  // Dispatch ends the view, the page opens it again, and the relay says nobody answers.
  const socket = sockets.latest();
  const before = socket.subscribes().length;
  act(() => socket.receive({ type: "ended", sub: agentSubscription(socket), reason: "behind" }));
  await waitFor(() => expect(socket.subscribes().length).toBeGreaterThan(before));
  view.respond(false);

  const line = screen.getByTestId("agent-silence-line");
  expect(line.textContent).toContain("This session is not answering the live view");
  expect(line.textContent).toContain("Records may be missing.");
  expect(line.compareDocumentPosition(streamed) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  expect(within(thread).getByText("Check the backfill.")).toBeInTheDocument();
  expect(screen.queryByTestId("agent-thread-empty")).not.toBeInTheDocument();
  expect(connectionStatus()).toEqual(["Not answering"]);
});

// A session that never streamed a turn to the view has none to miss: the relay's word that nobody
// answers keeps the line it had, above the messages Dispatch keeps.
test("the not-answering line of a session that never streamed a turn says nothing of missing records", async () => {
  renderLiveView({
    agentState: {},
    messages: conversation,
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    responding: false,
  });
  await within(await screen.findByTestId("agent-thread")).findByText("Where is the dashboard?");
  const line = screen.getByTestId("agent-silence-line");
  expect(line.textContent).toBe(NOT_ANSWERING_NOTICE);
  expect(line.textContent).not.toContain("Records may be missing.");
});

// R2. The relay's word that a session is silent outlives a lost socket: the header says the
// socket is reconnecting, which is the view's own connection, and the empty transcript keeps the
// relay's explanation rather than promising the next turn, until the relay answers again.
test("a session the relay says is silent keeps the relay's text in its empty transcript while the socket reconnects", async () => {
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    responding: false,
  });
  const empty = await screen.findByTestId("agent-thread-empty");
  expect(empty.textContent).toBe(NOT_ANSWERING_EMPTY_TEXT);
  expect(connectionStatus()).toEqual(["Not answering"]);

  const first = sockets.latest();
  act(() => first.restart());
  expect(connectionStatus()).toEqual(["Reconnecting"]);
  expect(screen.getByTestId("agent-thread-empty").textContent).toBe(NOT_ANSWERING_EMPTY_TEXT);
  expect(screen.queryByText(NOTHING_YET_TEXT)).not.toBeInTheDocument();

  await waitFor(() => expect(sockets.latest()).not.toBe(first));
  act(() => sockets.latest().open());
  expect(connectionStatus()).toEqual(["Not answering"]);
  expect(screen.getByTestId("agent-thread-empty").textContent).toBe(NOT_ANSWERING_EMPTY_TEXT);
});

// R2. The same over the messages Dispatch keeps: the line above them stays through a reconnect.
test("a session the relay says is silent keeps the line above Dispatch's messages while the socket reconnects", async () => {
  renderLiveView({
    agentState: {},
    messages: conversation,
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    responding: false,
  });
  await within(await screen.findByTestId("agent-thread")).findByText("Where is the dashboard?");
  expect(screen.getByTestId("agent-silence-line").textContent).toBe(NOT_ANSWERING_NOTICE);

  const first = sockets.latest();
  act(() => first.restart());
  expect(connectionStatus()).toEqual(["Reconnecting"]);
  expect(screen.getByTestId("agent-silence-line").textContent).toBe(NOT_ANSWERING_NOTICE);
  expect(screen.queryByTestId("agent-thread-empty")).not.toBeInTheDocument();

  await waitFor(() => expect(sockets.latest()).not.toBe(first));
  act(() => sockets.latest().open());
  expect(connectionStatus()).toEqual(["Not answering"]);
  expect(screen.getByTestId("agent-silence-line").textContent).toBe(NOT_ANSWERING_NOTICE);
});

// A session that answers shows neither line, with turns or without, and reads live.
test("a session answering the live view shows no not-answering line and reads live", async () => {
  renderLiveView({
    agentState: {},
    messages: conversation,
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    responding: true,
  });
  await screen.findByTestId("agent-footer-machine");
  await within(screen.getByTestId("agent-thread")).findByText("Where is the dashboard?");
  expect(connectionStatus()).toEqual(["Live"]);
  expect(screen.getByTitle("Connection to the session's conversation: Live")).toBeTruthy();
  expect(screen.queryByTestId("agent-silence-line")).not.toBeInTheDocument();
  expect(screen.queryByTestId("agent-thread-empty")).not.toBeInTheDocument();
});

// R2. A session can stop answering its heartbeats before the relay says it is silent, so the
// registry's poll tells the open view too: a session it next lists as unresponsive is named so in
// the header, with when it was last seen, in place of Live, and the line above the turns it
// streamed says what the list says, until a read lists it live again.
test("a listed session the registry next holds as unresponsive is named so in the header until it is live again", async () => {
  const at = Date.parse("2026-09-27T21:16:16Z");
  const view = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [assistantFrame(1, at, "Planning the change.")],
  });
  await screen.findByTestId("agent-footer-machine");
  await within(screen.getByTestId("agent-thread")).findByText("Planning the change.");
  expect(connectionStatus()).toEqual(["Live"]);
  expect(screen.queryByTestId("agent-unresponsive")).not.toBeInTheDocument();
  expect(screen.queryByTestId("agent-silence-line")).not.toBeInTheDocument();

  await nextRegistryRead(view, [{ ...agent, state: "unresponsive" }]);
  await screen.findByTestId("agent-unresponsive");
  expect(connectionStatus()).toEqual([]);
  expect(screen.getByTestId("agent-silence-line").textContent).toBe(MISSED_HEARTBEATS_TEXT);
  expect(screen.queryByText(NOT_ANSWERING_NOTICE)).not.toBeInTheDocument();
  expect(screen.queryByTestId("agent-thread-empty")).not.toBeInTheDocument();
  expect(screen.getByText("Planning the change.")).toBeTruthy();

  await nextRegistryRead(view, [agent]);
  await waitFor(() => expect(connectionStatus()).toEqual(["Live"]));
  expect(screen.queryByTestId("agent-unresponsive")).not.toBeInTheDocument();
  expect(screen.queryByTestId("agent-silence-line")).not.toBeInTheDocument();
});

// R2. No frame ends the registry's word: a session the list holds as unresponsive has not ended
// and may still stream, and a turn it streams shows under the same header and the same line,
// which says only what the list says. A lost socket is the view's own connection, said beside
// the note, and the line stays through it.
test("a session the registry holds as unresponsive shows the turns it still streams under the list's word, through a reconnect", async () => {
  const at = Date.parse("2026-09-27T21:16:16Z");
  const view = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [assistantFrame(1, at, "Planning the change.")],
  });
  await screen.findByTestId("agent-footer-machine");
  const thread = screen.getByTestId("agent-thread");
  await within(thread).findByText("Planning the change.");
  await nextRegistryRead(view, [{ ...agent, state: "unresponsive" }]);
  await screen.findByTestId("agent-unresponsive");
  expect(connectionStatus()).toEqual([]);

  view.frame(assistantFrame(2, at + 60_000, "Still planning the change."));
  await within(thread).findByText("Still planning the change.");
  expect(within(thread).getByText("Planning the change.")).toBeTruthy();
  expect(connectionStatus()).toEqual([]);
  expect(screen.getByTestId("agent-unresponsive")).toBeTruthy();
  expect(screen.getByTestId("agent-silence-line").textContent).toBe(MISSED_HEARTBEATS_TEXT);
  expect(screen.queryByText(NOT_ANSWERING_NOTICE)).not.toBeInTheDocument();

  const first = sockets.latest();
  act(() => first.restart());
  expect(connectionStatus()).toEqual(["Reconnecting"]);
  expect(screen.getByTestId("agent-unresponsive")).toBeTruthy();
  expect(screen.getByTestId("agent-silence-line").textContent).toBe(MISSED_HEARTBEATS_TEXT);

  await waitFor(() => expect(sockets.latest()).not.toBe(first));
  act(() => sockets.latest().open());
  expect(connectionStatus()).toEqual([]);
  expect(screen.getByTestId("agent-silence-line").textContent).toBe(MISSED_HEARTBEATS_TEXT);
});

// R2. A session the view has seen listed and the registry's next read no longer holds has left
// it: the header says so in place of Live, the transcript says what the list says - in its empty
// slot, then above a turn the session still streams, which ends nothing - and a read that lists
// it again takes both back.
test("a listed session the registry next leaves out reads not in the session list until it is listed again", async () => {
  const view = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    responding: true,
  });
  await screen.findByTestId("agent-footer-machine");
  expect(screen.getByTestId("agent-thread-empty").textContent).toBe(NOTHING_YET_TEXT);
  expect(connectionStatus()).toEqual(["Live"]);

  await nextRegistryRead(view, []);
  await waitFor(() => expect(connectionStatus()).toEqual(["Not in the session list"]));
  expect(screen.getByTitle(LEFT_LIST_WORDS)).toBeTruthy();
  expect(screen.getByTestId("agent-thread-empty").textContent).toBe(LEFT_LIST_TEXT);
  expect(screen.queryByText(NOT_ANSWERING_EMPTY_TEXT)).not.toBeInTheDocument();
  expect(screen.queryByTestId("agent-silence-line")).not.toBeInTheDocument();

  view.frame(assistantFrame(1, Date.parse("2026-09-27T21:16:16Z"), "Still here."));
  await within(screen.getByTestId("agent-thread")).findByText("Still here.");
  expect(connectionStatus()).toEqual(["Not in the session list"]);
  expect(screen.getByTestId("agent-silence-line").textContent).toBe(LEFT_LIST_TEXT);
  expect(screen.queryByText(NOT_ANSWERING_NOTICE)).not.toBeInTheDocument();
  expect(screen.queryByTestId("agent-thread-empty")).not.toBeInTheDocument();

  await nextRegistryRead(view, [agent]);
  await waitFor(() => expect(connectionStatus()).toEqual(["Live"]));
  expect(screen.queryByTestId("agent-silence-line")).not.toBeInTheDocument();
});

// R2. Only a session the view has seen listed can leave the list: one the registry never held
// whose relay answers is no silent session, and its next turn still appears as it happens.
test("a session the registry never listed whose relay answers reads live", async () => {
  renderLiveView({
    agentState: {},
    agents: [],
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    responding: true,
  });
  await screen.findByTestId("agent-not-listed");
  expect(connectionStatus()).toEqual(["Live"]);
  expect(screen.getByTestId("agent-thread-empty").textContent).toBe(NOTHING_YET_TEXT);
  expect(screen.queryByTestId("agent-silence-line")).not.toBeInTheDocument();
});

// R2 (INFRA-4325, the tester's red test of the review round at ead082ee). A failed read of the
// registry list is no later current list, so the registry's last word on the session stands
// through it: the Unresponsive note the header keeps from that word is not drawn beside Live, and
// the transcript keeps the line that says what the list said; a session the list no longer held
// still reads as not in the list. Measured in a browser at ead082ee: after the list marked the
// session unresponsive, a refilling read drew "Live" beside "Unresponsive · seen just now", and the
// line went; after the session left the list, an unreachable read drew "Live" and no line.
test("a failed read of the registry list leaves its last word standing: no Live beside Unresponsive, and the line stays", async () => {
  const view = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    responding: true,
  });
  await screen.findByTestId("agent-footer-machine");
  await nextRegistryRead(view, [{ ...agent, state: "unresponsive" }]);
  await screen.findByTestId("agent-unresponsive");
  expect(screen.getByTestId("agent-thread-empty").textContent).toBe(MISSED_HEARTBEATS_TEXT);

  await nextRegistryRead(
    view,
    new ApiError(503, { code: "ENVOY_REFILLING", error: AGENT_LIST_REFILLING })
  );
  await screen.findByTestId("agent-list-refilling");
  expect(screen.getByTestId("agent-unresponsive")).toBeTruthy();
  expect(connectionStatus()).toEqual([]);
  expect(screen.getByTestId("agent-thread-empty").textContent).toBe(MISSED_HEARTBEATS_TEXT);

  await nextRegistryRead(view, []);
  await waitFor(() => expect(connectionStatus()).toEqual(["Not in the session list"]));
  await nextRegistryRead(
    view,
    new ApiError(503, { code: "ENVOY_UNAVAILABLE", error: "Envoy listener unreachable" })
  );
  await screen.findByTestId("agent-list-unreachable");
  expect(connectionStatus()).toEqual(["Not in the session list"]);
  expect(screen.getByTestId("agent-thread-empty").textContent).toBe(LEFT_LIST_TEXT);
});

/** The registry's two words that a session is silent, beside the relay's: the list its next read
 *  returns, the sentence the transcript says that list's word in, and whether the header keeps
 *  its Unresponsive note beside Not answering, which only a list that holds the session does. */
const LIST_SILENCES: readonly {
  readonly list: Agent[];
  readonly note: boolean;
  readonly sentence: string;
  readonly word: string;
}[] = [
  {
    list: [{ ...agent, state: "unresponsive" }],
    note: true,
    sentence: MISSED_HEARTBEATS_TEXT,
    word: "marks unresponsive",
  },
  { list: [], note: false, sentence: LEFT_LIST_TEXT, word: "no longer lists" },
];

// R2 (INFRA-4325, spec v4). The relay and the registry's last list can both say a session is
// silent, and then the transcript names each in its own words: the relay's reason first, since it
// is the one that says nothing streams, then the list's sentence as it reads alone - above the
// messages Dispatch keeps, or in the empty slot's place. The header reads Not answering, the
// relay's word, which no fact of the list changes: beside the Unresponsive note for a session the
// list holds as unresponsive, and with no not-listed presence for one it no longer holds. Only a
// session the view saw listed can leave the list, so the first read holds it.
for (const { list, note, sentence, word } of LIST_SILENCES) {
  test(`a session the relay says is silent and the registry ${word}: both words above Dispatch's messages, the relay's first`, async () => {
    const view = renderLiveView({
      agentState: {},
      messages: conversation,
      putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
      responding: false,
    });
    await screen.findByTestId("agent-footer-machine");
    await within(screen.getByTestId("agent-thread")).findByText("Where is the dashboard?");
    expect(screen.getByTestId("agent-silence-line").textContent).toBe(NOT_ANSWERING_NOTICE);

    await nextRegistryRead(view, list);
    await waitFor(() =>
      expect(screen.getByTestId("agent-silence-line").textContent).toBe(
        `${NOT_ANSWERING_NOTICE} ${sentence}`
      )
    );
    expect(screen.queryByTestId("agent-thread-empty")).not.toBeInTheDocument();
    expect(connectionStatus()).toEqual(["Not answering"]);
    expect(
      screen.getByTitle("Connection to the session's conversation: Not answering")
    ).toBeTruthy();
    const header = screen.getByTestId("agent-view-header");
    expect(within(header).queryAllByTestId("agent-unresponsive")).toHaveLength(note ? 1 : 0);
  });

  test(`a session the relay says is silent and the registry ${word}: both words in its empty transcript, the relay's first`, async () => {
    const view = renderLiveView({
      agentState: {},
      messages: [],
      putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
      responding: false,
    });
    await screen.findByTestId("agent-footer-machine");
    expect(screen.getByTestId("agent-thread-empty").textContent).toBe(NOT_ANSWERING_EMPTY_TEXT);

    await nextRegistryRead(view, list);
    await waitFor(() =>
      expect(screen.getByTestId("agent-thread-empty").textContent).toBe(
        `${NOT_ANSWERING_EMPTY_TEXT} ${sentence}`
      )
    );
    expect(screen.queryByTestId("agent-silence-line")).not.toBeInTheDocument();
    expect(connectionStatus()).toEqual(["Not answering"]);
    expect(
      screen.getByTitle("Connection to the session's conversation: Not answering")
    ).toBeTruthy();
    const header = screen.getByTestId("agent-view-header");
    expect(within(header).queryAllByTestId("agent-unresponsive")).toHaveLength(note ? 1 : 0);
  });
}

// A pick is the person's own Send of what they would type at the session's terminal: always a
// Send, since a BTW is a side question the session does not run, and the id exactly as the
// session listed it, even one `/model` could read a role or a level into. It asks for a session
// that is running now (`connected_only`): a line stored for one that is not would change its
// model at an unknown later time (INFRA-626).
test("a pick sends /model or /effort as a Send for a running session, whatever Send as says, the id unchanged", async () => {
  const user = userEvent.setup();
  const createAgentMessage = spyOnSwitchSends();
  const send = spyOn(api, "send");
  const view = await renderWithPickers([settingsFrame(1), commandsFrame(2, SWITCHES)]);
  await user.selectOptions(screen.getByRole("combobox", { name: "Delivery mode" }), "btw");

  await user.selectOptions(picker("Model"), "custom/model@v2:high");
  await waitFor(() =>
    expect(createAgentMessage).toHaveBeenCalledWith(
      SESSION,
      { body: "/model custom/model@v2:high", connected_only: true, delivery: "steer" },
      keyedAttempt
    )
  );
  await view.storeThread([
    {
      message: message("switch-1", "/model custom/model@v2:high"),
      replies: [sessionReply("switch-1", "Model set to custom/model@v2:high.")],
    },
  ]);
  await waitFor(() => expect(held(picker("Thinking level"))).toBe(false));

  await user.selectOptions(picker("Thinking level"), "high");
  await waitFor(() =>
    expect(createAgentMessage).toHaveBeenLastCalledWith(
      SESSION,
      { body: "/effort high", connected_only: true, delivery: "steer" },
      keyedAttempt
    )
  );
  expect(createAgentMessage).toHaveBeenCalledTimes(2);
  expect(agentMessageSources(send)).toStrictEqual([undefined, undefined]);
});

// One switch at a time, and the person's next prompt from this page reaches the session only
// after the switch answered. The header's values come from the session's frames alone, so the
// reply and the frame may arrive in either order. What a held picker does with a pick is
// `SessionSettings.test.tsx`'s.
test("while a switch waits the pickers and Send hold, and its reply and frame land in either order", async () => {
  const user = userEvent.setup();
  const createAgentMessage = spyOnSwitchSends();
  const view = await renderWithPickers([settingsFrame(1), commandsFrame(2, SWITCHES)]);
  const input = within(screen.getByTestId("agent-composer")).getByRole(
    "textbox"
  ) as HTMLTextAreaElement;
  await type(user, input, "and then run the tests");
  await waitFor(() => expect(sendHeld()).toBe(false));

  // The reply before the frame.
  await user.selectOptions(picker("Model"), "anthropic/model-b");
  expect((await screen.findByTestId("agent-switch-status")).textContent).toBe(
    "Switching model to anthropic/model-b…"
  );
  await waitFor(() => expect(held(picker("Model"))).toBe(true));
  expect(held(picker("Thinking level"))).toBe(true);
  expect(sendHeld()).toBe(true);
  expect(createAgentMessage).toHaveBeenCalledTimes(1);
  expect(screen.getByTestId("agent-switch-status").textContent).toBe(
    "Switching model to anthropic/model-b…"
  );
  expect(input.placeholder).toBe("Waiting for the session to answer the switch…");
  expect(input.value).toBe("and then run the tests");
  // Nothing the session has not reported shows.
  expect(picker("Model").value).toBe("anthropic/model-a");

  const first = message("switch-1", "/model anthropic/model-b");
  await view.storeThread([
    { message: first, replies: [sessionReply("switch-1", "Model set to anthropic/model-b.")] },
  ]);
  await waitFor(() =>
    expect(screen.getByTestId("agent-switch-status").textContent).toBe(
      "The session answered: Model set to anthropic/model-b."
    )
  );
  expect(picker("Model").value).toBe("anthropic/model-a");
  expect(held(picker("Model"))).toBe(false);
  expect(sendHeld()).toBe(false);
  view.frame(settingsFrame(3, { model: "anthropic/model-b" }));
  await waitFor(() => expect(picker("Model").value).toBe("anthropic/model-b"));

  // The frame before the reply.
  await user.selectOptions(picker("Thinking level"), "high");
  await waitFor(() => expect(sendHeld()).toBe(true));
  view.frame(
    settingsFrame(4, {
      model: "anthropic/model-b",
      thinking: { level: "high", levels: ["auto", "low", "high"] },
    })
  );
  await waitFor(() => expect(picker("Thinking level").value).toBe("high"));
  expect(screen.getByTestId("agent-switch-status").textContent).toBe(
    "Switching thinking level to high…"
  );
  expect(sendHeld()).toBe(true);
  expect(held(picker("Thinking level"))).toBe(true);
  await view.storeThread([
    { message: first, replies: [sessionReply("switch-1", "Model set to anthropic/model-b.")] },
    {
      message: message("switch-2", "/effort high"),
      replies: [sessionReply("switch-2", "Thinking set to high.")],
    },
  ]);
  await waitFor(() =>
    expect(screen.getByTestId("agent-switch-status").textContent).toBe(
      "The session answered: Thinking set to high."
    )
  );
  expect(sendHeld()).toBe(false);
  expect(picker("Thinking level").value).toBe("high");
});

// A switch the session refuses publishes no new frame: the header keeps what the session last
// reported, and the line under it is the session's own reason.
test("a refused switch shows the session's reason and the header keeps its values", async () => {
  const user = userEvent.setup();
  spyOnSwitchSends();
  const view = await renderWithPickers([settingsFrame(1), commandsFrame(2, SWITCHES)]);

  await user.selectOptions(picker("Model"), "openai/model-c");
  await screen.findByTestId("agent-switch-status");
  await view.storeThread([
    {
      message: message("switch-1", "/model openai/model-c"),
      replies: [sessionReply("switch-1", "Failed to set model: No API key for openai/model-c")],
    },
  ]);
  await waitFor(() =>
    expect(screen.getByTestId("agent-switch-status").textContent).toBe(
      "The session answered: Failed to set model: No API key for openai/model-c"
    )
  );
  expect(picker("Model").value).toBe("anthropic/model-a");
  expect(screen.getByTestId("agent-session-model").textContent).toBe("anthropic/model-a");
  expect(picker("Thinking level").value).toBe("auto");
});

/** What the header says of a switch the reader stopped or whose key ran out: it may have reached
 *  the session, and picking again is a switch of its own, since the header offers no Retry. */
const stoppedSwitch = stoppedWriteNote("the switch", "sent", {
  anew: "Picking a model or thinking level again sends a new switch.",
});

// A switch tried until Dispatch has forgotten its key is sent no more: the page says it may have
// been sent and that picking again sends a new switch, and the pickers are the reader's again, to
// send that new switch with.
test("a switch whose key has run out says so, and frees the pickers", async () => {
  const createAgentMessage = answerAgentMessages().mockRejectedValue(
    new ApiError(503, { code: "UNAVAILABLE", error: "the server is down" })
  );
  spies.push(createAgentMessage);
  await renderWithPickers([settingsFrame(1), commandsFrame(2, SWITCHES)]);

  await onFakeClock(async () => {
    const user = userOnFakeClock();
    await user.selectOptions(picker("Model"), "anthropic/model-b");
    await tick(0);
    expect(createAgentMessage).toHaveBeenCalledTimes(1);

    // One jump crosses the key's whole life in a single round, which the shared stepping `tick`
    // would walk 500 ms at a time.
    await jump(IDEMPOTENCY_KEY_TTL_MS);
    expect(screen.getByTestId("agent-send-error").textContent).toBe(stoppedSwitch);
    expect(held(picker("Model"))).toBe(false);
  });
});

// A switch the reader stopped may have reached the session, and the header offers no Retry of it:
// picking again sends a switch of its own, under a new key. So the page says that, and not the
// composer's words, which promise a Retry under the same key that nothing here makes.
test("a switch the reader stopped says picking again sends a new switch", async () => {
  const createAgentMessage = answerAgentMessages().mockRejectedValue(
    new ApiError(503, { code: "UNAVAILABLE", error: "the server is down" })
  );
  spies.push(createAgentMessage);
  const view = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [settingsFrame(1), commandsFrame(2, SWITCHES)],
  });
  await screen.findByRole("combobox", { name: "Model" });

  await onFakeClock(async () => {
    const user = userOnFakeClock();
    await user.selectOptions(picker("Model"), "anthropic/model-b");
    await jump(SEND_DEADLINE_MS);
    const late = writesOf(view)
      .rows()
      .find((row) => row.label.startsWith("Switch "));
    expect(late?.status).toBe("late");
    act(() => writesOf(view).stop(late?.id ?? 0));
    await jump(30 * 60_000);
    expect(screen.getByTestId("agent-send-error").textContent).toBe(stoppedSwitch);
    expect(held(picker("Model"))).toBe(false);
  });
});

/** A turn the session is still producing: the thread is mid-turn while it lasts. */
const MID_TURN = [
  assistantFrame(1, Date.parse("2026-09-27T21:16:16Z"), "Working", undefined, true),
];

function composer(): HTMLElement {
  return screen.getByTestId("agent-composer");
}

/** What the one line under the message box reads: the Send control's own words about the next
 *  press, and nothing at rest (INFRA-812, R6). */
function composerHint(): string {
  return within(composer()).getByTestId("agent-composer-hint").textContent ?? "";
}

function composerInput(): HTMLTextAreaElement {
  return within(composer()).getByRole("textbox") as HTMLTextAreaElement;
}

/** The composer's Send, by what it reads: "Send", or "Sending…" while a send is out. */
function sendButton(name = "Send"): HTMLButtonElement {
  return within(composer()).getByRole("button", { name }) as HTMLButtonElement;
}

/** Whether Send is held, as a pending switch holds it: `aria-disabled`, never `disabled`, so a
 *  Send the reader pressed keeps the focus, and a press of it sends nothing. */
function sendHeld(): boolean {
  return heldNotDisabled(sendButton(), "Send");
}

/** Waits for the session list to settle the delivery mode on `expected`, then returns the
 *  composer's input. */
async function modeSettled(expected: string): Promise<HTMLTextAreaElement> {
  const mode = (await screen.findByRole("combobox", {
    name: "Delivery mode",
  })) as HTMLSelectElement;
  await waitFor(() => expect(mode.value).toBe(expected));
  return composerInput();
}

/** Waits for the session's mid-turn text to show in the thread. */
async function midTurnShown(): Promise<void> {
  const thread = await screen.findByTestId("agent-thread");
  await within(thread).findByText("Working");
}

/** Dispatch accepting every send. */
function acceptSends() {
  const createAgentMessage = spyOn(api, "createAgentMessage").mockImplementation(
    async (_session, input) => message("sent", input.body)
  );
  spies.push(createAgentMessage);
  return createAgentMessage;
}

/** How a row answers a send Dispatch is holding. */
interface HeldSend {
  resolve: (sent: Message) => void;
  reject: (reason: Error) => void;
}

/** Dispatch holding every send until the row answers it: `held[n]` answers the nth. */
function holdSends() {
  const held: HeldSend[] = [];
  const createAgentMessage = answerAgentMessages().mockImplementation(() => {
    const answer = Promise.withResolvers<Message>();
    held.push(answer);
    return answer.promise;
  });
  spies.push(createAgentMessage);
  return { createAgentMessage, held };
}

/** Follows the in-app link to the session titled `title` and returns its composer's input. */
async function switchTo(
  user: UserEvent,
  title: "Planner" | "Reviewer"
): Promise<HTMLTextAreaElement> {
  await user.click(screen.getByRole("link", { name: `Switch to ${title}` }));
  await screen.findByRole("heading", { level: 1, name: new RegExp(title) });
  return composerInput();
}

// A person talks to a session while it works, as at its terminal: a turn still streaming does
// not hold Send, and a click sends at once, as Send, the session's default.
test("Send stays pressable while the session is mid-turn, and a click sends at once as Send", async () => {
  const user = userEvent.setup();
  const createAgentMessage = acceptSends();
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: MID_TURN,
  });
  const input = await modeSettled("steer");
  await midTurnShown();

  await type(user, input, "try the other branch");
  const send = sendButton();
  expect(send).not.toHaveAttribute("disabled");
  expect(send).not.toHaveAttribute("aria-disabled");
  await user.click(send);
  await waitFor(() =>
    expect(sentAttempts(createAgentMessage)).toContainEqual([
      SESSION,
      { body: "try the other branch", delivery: "steer" },
      keyedAttempt,
      DISPATCH_LIVE_VIEW_MESSAGE_SOURCE,
    ])
  );
});

// Enter is the keyboard's Send, and a turn still streaming does not swallow it.
test("Enter sends while the session is mid-turn", async () => {
  const user = userEvent.setup();
  const createAgentMessage = acceptSends();
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: MID_TURN,
  });
  const input = await modeSettled("steer");
  await midTurnShown();

  await type(user, input, "stop after this file");
  // The paste left the caret in the box, so Enter is the composer's own Send.
  await user.keyboard("{Enter}");
  await waitFor(() =>
    expect(sentAttempts(createAgentMessage)).toContainEqual([
      SESSION,
      { body: "stop after this file", delivery: "steer" },
      keyedAttempt,
      DISPATCH_LIVE_VIEW_MESSAGE_SOURCE,
    ])
  );
});

// An empty box is the one thing that refuses Send, and Send says so: on its title, as its
// accessible description, and on a line in the composer a reader without a pointer can see. It
// stays focusable (aria-disabled, not disabled), and neither a click nor Enter sends. With text
// the line reads nothing: how to send is a rule of the page, which the question mark under the
// box holds (INFRA-812, R6), not a word about this press.
test("with an empty box Send is refused, says why on screen, and sends nothing", async () => {
  const user = userEvent.setup();
  const createAgentMessage = acceptSends();
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  const input = await modeSettled("steer");

  const send = sendButton();
  expect(send).toHaveAttribute("aria-disabled", "true");
  expect(send).not.toHaveAttribute("disabled");
  expect(send.title).toBe("Type a message first.");
  const description = (send.getAttribute("aria-describedby") ?? "")
    .split(" ")
    .map((id) => document.getElementById(id)?.textContent ?? "")
    .join(" ");
  expect(description).toBe("Type a message first.");
  // At rest the reason is the button's own, where a screen reader reaches it; the line under the
  // box prints nothing until a person tries (INFRA-812, R6).
  expect(
    within(composer())
      .getAllByText("Type a message first.")
      .filter((line) => !line.classList.contains("sr-only"))
  ).toHaveLength(0);

  // Send is `aria-disabled`, never `disabled`, so the press is delivered and refused.
  await onFakeClock(async () => {
    // The presses are the fake clock's user, so user-event's own waits move the held clock.
    const user = userOnFakeClock();
    await user.click(send);
    await user.click(input);
    await user.keyboard("{Enter}");
    await jump(50);
  });
  expect(createAgentMessage).not.toHaveBeenCalled();
  await waitFor(() =>
    expect(
      within(composer())
        .getAllByText("Type a message first.")
        .filter((line) => !line.classList.contains("sr-only"))
    ).toHaveLength(1)
  );

  await type(user, input, "now with words");
  await waitFor(() => expect(sendButton()).not.toHaveAttribute("aria-disabled"));
  expect(sendButton()).not.toHaveAttribute("aria-describedby");
  expect(composerHint()).toBe("");
  expect(within(composer()).queryByText("Type a message first.")).not.toBeInTheDocument();
});

// A picture still uploading is not in the draft yet, so a message sent then would go without it
// and the picture's line would land in the next, empty draft. Send names the upload and takes no
// press, and Enter - the send's own key in this one box - is refused by the form it submits
// rather than handed back to the box, so the reader gets the reason the send waits instead of a
// stray line break in their message. The message once the upload lands carries the picture.
test("the live view's send waits for a pasted picture still uploading, by Send and by Enter", async () => {
  const user = userEvent.setup();
  const createAgentMessage = acceptSends();
  const { promise: landed, resolve: land } = Promise.withResolvers<void>();
  spies.push(
    spyOn(api, "uploadArtifact").mockImplementation(async () => {
      await landed;
      return {
        artifact: { kind: "image", name: "shot.png", slug: "shot-png" },
        version: { number: 1 },
      } as never;
    })
  );
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  const input = await modeSettled("steer");

  await type(user, input, "Look");
  const file = new File([new Uint8Array([137, 80, 78, 71])], "shot.png", { type: "image/png" });
  // user-event's paste carries text, never files.
  fireEvent.paste(input, { clipboardData: { files: [file] } });

  const send = (await within(composer()).findByRole("button", {
    name: "Uploading file…",
  })) as HTMLButtonElement;
  expect(heldNotDisabled(send, "Send")).toBe(true);
  await onFakeClock(async () => {
    // The presses are the fake clock's user, so user-event's own waits move the held clock.
    const user = userOnFakeClock();
    await user.click(send);
    await user.click(input);
    await user.keyboard("{Enter}");
    await jump(50);
  });
  expect(createAgentMessage).not.toHaveBeenCalled();
  // The key the send owns is refused, not given to the box: nothing is typed into the draft.
  expect(composerInput().value).toBe("Look");
  // And what holds the send is on screen under the box the picture was pasted into.
  expect(within(composer()).getByRole("status").textContent).toBe("Uploading file…");

  land();
  const body = `Look ![shot.png](dispatch://agent/${SESSION}/artifact/shot-png@v1)`;
  await waitFor(() => expect(composerInput().value).toBe(body));
  await user.click(composerInput());
  await user.keyboard("{Enter}");
  await waitFor(() =>
    expect(sentAttempts(createAgentMessage)).toContainEqual([
      SESSION,
      { body, delivery: "steer" },
      keyedAttempt,
      DISPATCH_LIVE_VIEW_MESSAGE_SOURCE,
    ])
  );
});

// A send Dispatch refuses is not lost: the message is held on screen with the reason, for Retry or
// Discard, and the box is free for the next one.
test("a refused send keeps the message on screen and says why", async () => {
  const user = userEvent.setup();
  spies.push(
    spyOn(api, "createAgentMessage").mockRejectedValue(
      new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused it" })
    )
  );
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  const input = await modeSettled("steer");

  await type(user, input, "try the other branch");
  await user.click(sendButton());
  expect((await screen.findByTestId("agent-send-error")).textContent).toBe(
    "Could not send: Dispatch refused it"
  );
  const held = screen.getByTestId("agent-send-held");
  expect(within(held).getByText("Your message")).toBeTruthy();
  expect(within(held).getByText("try the other branch")).toBeTruthy();
  expect(composerInput().value).toBe("");
});

// The held turn draws the draft by the renderer, as the message it becomes will be drawn: its
// formatting is drawn, and a mention the picker wrote reads as the party's name. Drawn as the
// characters typed, the turn would keep the asterisks.
test("a held message reads as the message it becomes, never as the source typed", async () => {
  const user = userEvent.setup();
  spies.push(
    spyOn(api, "createAgentMessage").mockRejectedValue(
      new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused it" })
    )
  );
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  const input = await modeSettled("steer");

  await type(user, input, "try the **other** branch");
  await user.click(sendButton());
  await screen.findByTestId("agent-send-error");
  const held = screen.getByTestId("agent-send-held");
  await waitFor(() => expect(held.querySelector("strong")?.textContent).toBe("other"));
  expect(held.textContent).not.toContain("**");
});

// A refusal belongs to the session that sent the message. One landing while the reader is on
// another session leaves that session's box and screen alone, and is waiting, message and reason,
// when they go back. A send out on one session does not hold Send on another.
test("a refusal that lands after switching sessions stays with the session that sent it, not the one on screen", async () => {
  const user = userEvent.setup();
  const { createAgentMessage, held } = holdSends();
  renderLiveView({
    agentState: {},
    messages: [],
    other: {},
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  const input = await modeSettled("steer");

  await type(user, input, "hold this");
  await user.click(sendButton());
  await waitFor(() =>
    expect(createAgentMessage).toHaveBeenCalledWith(
      SESSION,
      { body: "hold this", delivery: "steer" },
      keyedAttempt
    )
  );

  const other = await switchTo(user, "Reviewer");
  await type(user, other, "Reviewer's own words");
  expect(sendButton()).not.toHaveAttribute("disabled");
  // The rejection and the 50 ms it is given to reach the screen run on the fake clock, so the
  // wait costs no real time. The checks below then hold that nothing of the refusal reached the
  // session on screen; the refusal itself is read after switching back.
  await onFakeClock(async () => {
    await act(async () => {
      held[0]?.reject(new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused it" }));
    });
    await jump(50);
  });
  expect(composerInput().value).toBe("Reviewer's own words");
  expect(screen.queryByTestId("agent-send-error")).not.toBeInTheDocument();
  expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument();

  await switchTo(user, "Planner");
  expect((await screen.findByTestId("agent-send-error")).textContent).toBe(
    "Could not send: Dispatch refused it"
  );
  const turn = screen.getByTestId("agent-send-held");
  expect(within(turn).getByText("Your message")).toBeTruthy();
  expect(within(turn).getByText("hold this")).toBeTruthy();
});

// Messages to one session go out one after another, in press order: Send stays open while one is
// out, and a press - a click or Enter - while one is out is its own message, which waits its turn.
// A refused send is one turn, however often a Retry of it is refused, and it no longer holds the
// line: its Retry joins behind what was pressed since.
test("a send pressed while another is out waits its turn, and a refused one is retried at the back", async () => {
  const user = userEvent.setup();
  const { createAgentMessage, held } = holdSends();
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  const input = await modeSettled("steer");
  const refusal = new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused it" });

  await type(user, input, "first");
  await user.click(sendButton());
  await waitFor(() =>
    expect(createAgentMessage).toHaveBeenCalledWith(
      SESSION,
      { body: "first", delivery: "steer" },
      keyedAttempt
    )
  );
  await type(user, composerInput(), "second");
  expect(sendButton()).not.toHaveAttribute("aria-disabled");
  expect(composerHint()).toBe("");
  // The paste left the caret in the box, so Enter is this second press.
  await user.keyboard("{Enter}");
  await waitFor(() => expect(screen.getAllByTestId("agent-send-held")).toHaveLength(2));
  expect(createAgentMessage).toHaveBeenCalledTimes(1);

  await act(async () => {
    held[0]?.reject(refusal);
  });
  await screen.findByTestId("agent-send-error");
  await waitFor(() => expect(createAgentMessage).toHaveBeenCalledTimes(2));
  expect(createAgentMessage).toHaveBeenLastCalledWith(
    SESSION,
    { body: "second", delivery: "steer" },
    keyedAttempt
  );

  await user.click(
    within(screen.getAllByTestId("agent-send-held")[0] as HTMLElement).getByRole("button", {
      name: "Retry",
    })
  );
  await act(async () => {
    held[1]?.resolve(message("sent", "second"));
  });
  await waitFor(() => expect(createAgentMessage).toHaveBeenCalledTimes(3));
  expect(createAgentMessage).toHaveBeenLastCalledWith(
    SESSION,
    { body: "first", delivery: "steer" },
    keyedAttempt
  );
  await act(async () => {
    held[2]?.reject(refusal);
  });
  await screen.findByTestId("agent-send-error");
  expect(screen.getAllByTestId("agent-send-held")).toHaveLength(1);
  await user.click(
    within(screen.getByTestId("agent-send-held")).getByRole("button", { name: "Retry" })
  );
  await waitFor(() => expect(createAgentMessage).toHaveBeenCalledTimes(4));
  await act(async () => {
    held[3]?.resolve(message("sent", "first"));
  });
  await waitFor(() => expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument());
});

// What a person is writing to one session stays with it: switching to another shows that
// session's own box, and switching back finds the draft where it was left.
test("a draft stays with its session across a switch to another", async () => {
  const user = userEvent.setup();
  renderLiveView({
    agentState: {},
    messages: [],
    other: {},
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  const input = await modeSettled("steer");

  await type(user, input, "draft for the planner");
  const other = await switchTo(user, "Reviewer");
  expect(other.value).toBe("");
  const back = await switchTo(user, "Planner");
  expect(back.value).toBe("draft for the planner");
});

// A view that sleeps is unmounted altogether (INFRA-812, D6), so what the person was writing
// belongs to the session's entry in the live-view store, not to the composer: the view that
// wakes puts it back in the box. Before this the draft died with the view.
test("a draft outlives the view it was written in and comes back when it wakes", async () => {
  const user = userEvent.setup();
  const queryClient = renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  await type(user, await modeSettled("steer"), "half a question for the planner");

  // The view sleeps: nothing of it is mounted.
  cleanup();
  expect(screen.queryByTestId("agent-conversation")).not.toBeInTheDocument();

  renderPage(queryClient, SESSION, true);
  expect((await modeSettled("steer")).value).toBe("half a question for the planner");
});

// A model or thinking switch pending on a session holds that session's Send (it keeps reading
// "Send", and the line under the box says what its placeholder says) and holds no other's; a
// message out on another session holds nothing there either, and neither a press of Send nor
// Enter sends anything while a switch holds. What the switch's own answer then does is the row
// above's (`while a switch waits the pickers and Send hold`), on the one session.
test("a pending switch holds its own session's Send, and a send out on another holds nothing there", async () => {
  const user = userEvent.setup();
  const { createAgentMessage, held: answers } = holdSends();
  const send = spyOn(api, "send");
  renderLiveView({
    agentState: {},
    messages: [],
    other: {},
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [settingsFrame(1), commandsFrame(2, SWITCHES)],
  });
  await screen.findByRole("combobox", { name: "Model" });
  await modeSettled("steer");

  await user.selectOptions(picker("Model"), "anthropic/model-b");
  await waitFor(() =>
    expect(createAgentMessage).toHaveBeenCalledWith(
      SESSION,
      { body: "/model anthropic/model-b", connected_only: true, delivery: "steer" },
      keyedAttempt
    )
  );
  await waitFor(() => expect(sendHeld()).toBe(true));
  const wait = "Waiting for the session to answer the switch…";
  const describedBy = (sendButton().getAttribute("aria-describedby") ?? "")
    .split(" ")
    .map((id) => document.getElementById(id)?.textContent ?? "")
    .join(" ");
  expect(describedBy).toBe(wait);
  expect(within(composer()).queryByText("Type a message first.")).not.toBeInTheDocument();
  await type(user, composerInput(), "and then run the tests");
  expect(sendHeld()).toBe(true);
  expect(within(composer()).getByText(wait)).toBeTruthy();
  expect(composerHint()).toBe(wait);
  // The presses and the 50 ms they are given run on the fake clock, so the wait costs no real time
  // and a send a press put out at once is counted below. That the presses sent nothing at all is
  // held after the switch back, where the box still holds the draft.
  await onFakeClock(async () => {
    const clockUser = userOnFakeClock();
    // The paste left the caret in the box: a switch holds this press, and nothing is sent.
    await clockUser.keyboard("{Enter}");
    await clockUser.click(sendButton());
    await jump(50);
  });
  expect(createAgentMessage).toHaveBeenCalledTimes(1);

  const other = await switchTo(user, "Reviewer");
  await type(user, other, "review the diff");
  await waitFor(() => expect(sendHeld()).toBe(false));
  await user.click(sendButton());
  await waitFor(() =>
    expect(createAgentMessage).toHaveBeenLastCalledWith(
      OTHER,
      { body: "review the diff", delivery: "steer" },
      keyedAttempt
    )
  );
  expect(agentMessageSources(send)).toStrictEqual([undefined, DISPATCH_LIVE_VIEW_MESSAGE_SOURCE]);
  await waitFor(() => expect(screen.getAllByTestId("agent-send-held")).toHaveLength(1));
  expect(sendButton()).toHaveAttribute("title", "Type a message first.");

  // Back on the planner, which the shell mounts as a view of its own keyed by its session: what
  // belongs to the session is here - the draft its entry kept - and the reviewer's send, still
  // out, shows nothing on this page.
  const back = await switchTo(user, "Planner");
  expect(back.value).toBe("and then run the tests");
  expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument();

  // Both messages land, so neither session is left with a write of its own out. The moment they
  // are given to reach the screen runs on the fake clock, so it costs no real time.
  await onFakeClock(async () => {
    await act(async () => {
      answers[0]?.resolve(message("switch-1", "/model anthropic/model-b"));
      answers[1]?.resolve(message("sent", "review the diff"));
    });
    await jump(50);
  });
  await switchTo(user, "Reviewer");
  expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument();
  expect(sendButton()).toHaveAttribute("title", "Type a message first.");
});

// A session advertising no delivery mode keeps today's behaviour mid-turn too: Send is
// pressable, the message goes as an aside, and the warning that it records a failed attempt
// stays up once Dispatch has recorded that failed attempt. A list holding only capabilities that
// are no mode is the same case as an empty one.
for (const capabilities of [[], ["future-capability"]]) {
  test(`a session listing ${JSON.stringify(capabilities)} still takes a mid-turn send as an aside`, async () => {
    const user = userEvent.setup();
    // What Dispatch answers for a session that takes no mode: the message stored, its one attempt
    // failed.
    const createAgentMessage = spyOn(api, "createAgentMessage").mockImplementation(
      async (_session, input) =>
        message("sent", input.body, {
          deliveries: [
            {
              ...messageDeliveryFields(),
              attempt: 1,
              created_at: "2026-09-27T21:16:15Z",
              delivery: input.delivery,
              envelope_id: null,
              error: `session ${SESSION} does not advertise ${input.delivery}`,
              message_id: "sent",
              reply_id: null,
              session_id: SESSION,
              state: "failed",
            },
          ],
        })
    );
    spies.push(createAgentMessage);
    renderLiveView({
      agentState: {},
      capabilities: [...capabilities],
      messages: [],
      putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
      replay: MID_TURN,
    });
    await screen.findByTestId("agent-takes-no-messages");
    await midTurnShown();

    await type(user, composerInput(), "are you there?");
    const send = sendButton();
    expect(send).not.toHaveAttribute("disabled");
    expect(send).not.toHaveAttribute("aria-disabled");
    await user.click(send);
    await waitFor(() =>
      expect(sentAttempts(createAgentMessage)).toContainEqual([
        SESSION,
        { body: "are you there?", delivery: "aside" },
        keyedAttempt,
        DISPATCH_LIVE_VIEW_MESSAGE_SOURCE,
      ])
    );
    // The send has landed, its failed attempt recorded, and the warning is still the page's.
    await waitFor(() => expect(screen.queryByTestId("agent-send-held")).not.toBeInTheDocument());
    expect(screen.getByTestId("agent-takes-no-messages")).toBeTruthy();
  });
}

/** The slash list's own box and the rows in it: happy-dom lays nothing out, computes no
 *  overflow and scrolls nothing, so what `whatScrolls` reads to find the box and the
 *  rectangles the placement measures are stated here (`features/doc/readers-place.ts`). */
const COMMAND_LIST_TOP = 100;
const COMMAND_LIST_HEIGHT = 120;
const COMMAND_ROW_HEIGHT = 40;

test("the list keeping its highlighted command in view is the page's own move", async () => {
  const user = userEvent.setup();
  const input = await renderWithCommands(COMMANDS);
  await type(user, input, "/");
  // The list opens with the delivery modes' rows above the session's own commands.
  await waitFor(() => expect(commandOptions()).toHaveLength(MODE_OPTIONS.length + 4));
  const list = screen.getByRole("listbox", { name: "Slash commands" });
  let scrolled = 0;
  list.style.overflowY = "auto";
  Object.defineProperty(list, "clientHeight", {
    configurable: true,
    get: () => COMMAND_LIST_HEIGHT,
  });
  Object.defineProperty(list, "scrollHeight", { configurable: true, get: () => 1_000 });
  Object.defineProperty(list, "scrollTop", {
    configurable: true,
    get: () => scrolled,
    set: (next: number) => {
      scrolled = next;
    },
  });
  const rect = spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(function (
    this: Element
  ) {
    if (this === list) {
      return {
        bottom: COMMAND_LIST_TOP + COMMAND_LIST_HEIGHT,
        height: COMMAND_LIST_HEIGHT,
        top: COMMAND_LIST_TOP,
      } as DOMRect;
    }
    const index = [...list.querySelectorAll('[role="option"]')].indexOf(this);
    const top = COMMAND_LIST_TOP + index * COMMAND_ROW_HEIGHT - scrolled;
    return index === -1
      ? ({ bottom: 0, height: 0, top: 0 } as DOMRect)
      : ({ bottom: top + COMMAND_ROW_HEIGHT, height: COMMAND_ROW_HEIGHT, top } as DOMRect);
  });
  spies.push(rect);

  // The arrows move the highlight through a list taller than the popover, so each highlighted
  // row is kept in view. That is the page moving what it draws, written through the one call
  // that records it (`placeInView`, `features/doc/readers-place.ts`), which measures what the
  // browser's own `scrollIntoView({ block: "nearest" })` would do: the fourth row is below the
  // fold, so its bottom edge comes to the list's bottom edge and no further.
  await user.keyboard("{ArrowDown}".repeat(3));

  await waitFor(() => expect(list.scrollTop).toBe(COMMAND_ROW_HEIGHT * 4 - COMMAND_LIST_HEIGHT));
  expect(thePageLeftItThere(list)).toBe(true);

  // A scrollbar drag of the reader's own leaves the list standing where the page did not.
  list.scrollTop = 20;
  expect(thePageLeftItThere(list)).toBe(false);
});

// A corrected issue message reaches the session's own page too: its byline carries the edit,
// and a deleted one reads as deleted where its text was.
test("the live view marks an edited issue message and reads a deleted one as deleted", async () => {
  renderLiveView({
    agentState: {},
    messages: [
      {
        message: message("m1", "Bob on the issue: ship it?", {
          author: { id: "bob", kind: "user" },
          edited_at: "2026-09-27T21:19:10Z",
          issue_key: "CORE-1",
        }),
        replies: [],
      },
      {
        message: message("m2", "", {
          author: { id: "bob", kind: "user" },
          created_at: "2026-09-27T21:20:00Z",
          deleted_at: "2026-09-27T21:21:00Z",
          deleted_by: { id: "bob", kind: "user" },
          issue_key: "CORE-1",
        }),
        replies: [],
      },
    ],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });

  const thread = await screen.findByTestId("agent-thread");
  await within(thread).findByText("Bob on the issue: ship it?");
  const others = within(thread).getAllByTestId("agent-message-other");
  expect(others[0]?.textContent).toContain("edited");
  await waitFor(() => expect(others[1]?.textContent).toContain("Deleted by bob"));
});

/** Dispatch's answer to a pin write: the session's whole state, with the time it took the pin
 *  and none once the viewer unpinned it. */
function answerPinWrites(): Mock<typeof api.putAgentState> {
  return answerAgentStates().mockImplementation(async (_session, input) =>
    input.pinned === true
      ? { pinned_at: "2026-09-27T22:00:00Z", unread_replies: 0 }
      : { unread_replies: 0 }
  );
}

// A person pins an agent from its live view as well as from its row on the Agents page
// (INFRA-812, R1): the pin is theirs, so it is written to Dispatch and the rail lists the
// session at once.
test("the live view's header pins the session, and the rail lists it", async () => {
  const user = userEvent.setup();
  const putAgentState = answerPinWrites();
  renderLiveView({ agentState: {}, messages: [], putAgentState });

  const pin = await screen.findByRole("button", { name: "Pin Planner" });
  expect(pin).toHaveAttribute("aria-pressed", "false");
  expect(
    screen.queryByRole("button", { name: "Unpin Planner from the sidebar" })
  ).not.toBeInTheDocument();

  await user.click(pin);

  await waitFor(() =>
    expect(screen.getByRole("button", { name: "Unpin Planner from the sidebar" })).toBeTruthy()
  );
  expect(screen.getByRole("button", { name: "Unpin Planner" })).toHaveAttribute(
    "aria-pressed",
    "true"
  );
  expect(putAgentState).toHaveBeenCalledWith(SESSION, { pinned: true }, keyedAttempt);
});

// And unpins it from the same place, which takes the rail's row with it.
test("the live view's header unpins the session, and the rail's row goes", async () => {
  const user = userEvent.setup();
  const putAgentState = answerPinWrites();
  renderLiveView({
    agentState: { [SESSION]: { pinned_at: "2026-09-27T21:00:00Z", unread_replies: 0 } },
    messages: [],
    putAgentState,
  });

  const unpin = await screen.findByRole("button", { name: "Unpin Planner" });
  expect(unpin).toHaveAttribute("aria-pressed", "true");
  await screen.findByRole("button", { name: "Unpin Planner from the sidebar" });

  await user.click(unpin);

  await waitFor(() =>
    expect(
      screen.queryByRole("button", { name: "Unpin Planner from the sidebar" })
    ).not.toBeInTheDocument()
  );
  expect(screen.getByRole("button", { name: "Pin Planner" })).toHaveAttribute(
    "aria-pressed",
    "false"
  );
  expect(putAgentState).toHaveBeenCalledWith(SESSION, { pinned: false }, keyedAttempt);
});

/** A `context` frame (INFRA-812): the two figures a session publishes about its window. */
function contextFrame(seq: number, tokens: number, contextWindow: number): AgentStreamFrame {
  return { contextWindow, kind: "context", seq, tokens, v: 1 };
}

/** A `context-cleared` frame (INFRA-4325): the session reports no window now. */
function clearedFrame(seq: number): AgentStreamFrame {
  return { kind: "context-cleared", seq, v: 1 };
}

/** The seven parts the one row under the message box carries (INFRA-812, R6), in the order a
 *  reader meets them. */
const FOOTER_PARTS = [
  "agent-delivery-picker",
  "agent-footer-machine",
  "agent-footer-dir",
  "agent-model-picker",
  "agent-thinking-picker",
  "agent-context-ring",
  "agent-help",
];

/** Which of `FOOTER_PARTS` the row holds, in document order. */
function footerParts(): string[] {
  return [...screen.getByTestId("agent-composer-footer").querySelectorAll("[data-testid]")]
    .map((part) => part.getAttribute("data-testid") ?? "")
    .filter((id) => FOOTER_PARTS.includes(id));
}

// R6. The header says what the person is looking at - the way back, the session's name with its
// running mark, whether the relay is live, and the pin - and nothing about how a message reaches
// the session: the pickers, the machine and the directory are in the row under the message box,
// and the paragraph that printed the relay's rules is off the page altogether.
test("the live view's header holds the back link, the name, the live state and the pin, and nothing that moved", async () => {
  await renderWithPickers([settingsFrame(1), commandsFrame(2, SWITCHES)]);

  const header = screen.getByTestId("agent-view-header");
  expect(within(header).getByRole("link", { name: "← Agents" })).toBeTruthy();
  expect(within(header).getByRole("heading", { level: 1 }).textContent).toBe("Planner");
  expect(within(header).getByText("Live")).toBeTruthy();
  expect(within(header).getByRole("button", { name: "Pin Planner" })).toBeTruthy();

  expect(within(header).queryAllByRole("combobox")).toHaveLength(0);
  expect(within(header).queryByText(agent.host)).toBeNull();
  expect(within(header).queryByText(agent.dir)).toBeNull();
  expect(screen.queryByText(/relayed while this page is open/)).toBeNull();
  // Each of them is still on the page: in the row under the box, where the ring joins them as
  // soon as the session publishes its figures.
  expect(footerParts()).toEqual(FOOTER_PARTS.filter((id) => id !== "agent-context-ring"));
});

// R6. One row under the message box carries everything a person reads about the session and acts
// on it with, in one order, and it sits under the box rather than over the transcript. The
// directory is the part that shortens, so it keeps its whole path on `title`.
test("one row under the message box holds the delivery picker, the machine, the directory, both pickers, the ring and the question mark", async () => {
  const view = await renderWithPickers([settingsFrame(1), commandsFrame(2, SWITCHES)]);
  view.frame(contextFrame(3, 68_000, 200_000));
  await waitFor(() => expect(screen.getByTestId("agent-context-ring")).toBeTruthy());

  expect(footerParts()).toEqual(FOOTER_PARTS);
  const row = screen.getByTestId("agent-composer-footer");
  expect(within(row).getByTestId("agent-footer-machine").textContent).toBe(agent.host);
  const dir = within(row).getByTestId("agent-footer-dir");
  expect(dir.textContent).toBe(agent.dir);
  expect(within(dir).getByTitle(agent.dir)).toBeTruthy();
  expect(within(row).getByTestId("agent-context-share").textContent).toBe("34% of the window");
  expect(
    [
      ...screen
        .getByTestId("agent-conversation")
        .querySelectorAll('[data-testid="agent-composer"], [data-testid="agent-composer-footer"]'),
    ].map((part) => part.getAttribute("data-testid"))
  ).toEqual(["agent-composer", "agent-composer-footer"]);
});

// The Layout rule (`web/src/AGENTS.md`), point 2: the row's facts give way one whole group at a
// time. The model and thinking pickers are one group, Session: they sit in one flex item of the
// facts, so a row too narrow for both moves them to the next line together, never the thinking
// picker alone.
test("the model and thinking pickers are one flex item of the row's facts", async () => {
  await renderWithPickers([settingsFrame(1), commandsFrame(2, SWITCHES)]);

  const facts = screen.getByTestId("agent-composer-facts");
  const itemOf = (testId: string) => {
    let at: HTMLElement | null = within(facts).getByTestId(testId);
    while (at !== null && at.parentElement !== facts) at = at.parentElement;
    return at;
  };
  const session = itemOf("agent-model-picker");
  expect(session).not.toBeNull();
  expect(itemOf("agent-thinking-picker")).toBe(session);
  expect(session?.getAttribute("data-testid")).toBe("agent-session-group");
  expect(session?.className).toContain("flex-wrap");
  // The other groups are items of their own.
  expect(itemOf("agent-delivery-picker")).not.toBe(session);
  expect(itemOf("agent-footer-dir")).not.toBe(session);
});

// R3, R6. The ring reports what the session said about its window, so a session that published
// no `context` frame has no ring at all - never one drawn at zero - and one appears where it
// belongs the moment the session publishes.
test("the row has no context ring until the session publishes its context figures", async () => {
  const view = await renderWithPickers([settingsFrame(1), commandsFrame(2, SWITCHES)]);

  expect(screen.queryByTestId("agent-context-ring")).toBeNull();
  expect(within(screen.getByTestId("agent-composer-footer")).queryByText(/%/)).toBeNull();

  view.frame(contextFrame(3, 120_000, 200_000));

  await waitFor(() =>
    expect(screen.getByTestId("agent-context-share").textContent).toBe("60% of the window")
  );
  expect(footerParts()).toEqual(FOOTER_PARTS);
});

// INFRA-4325, R1. A session that stops reporting a window - a switch to a model that has none -
// sends a clearing frame, and the ring goes with every figure it showed, rather than standing at
// the last reading.
test("a clearing frame takes the ring and its figures out of the row", async () => {
  const view = await renderWithPickers([settingsFrame(1), commandsFrame(2, SWITCHES)]);
  view.frame(contextFrame(3, 8_192, 32_768));
  await waitFor(() =>
    expect(screen.getByTestId("agent-context-share").textContent).toBe("25% of the window")
  );

  view.frame(clearedFrame(4));

  await waitFor(() => expect(screen.queryByTestId("agent-context-ring")).toBeNull());
  expect(within(screen.getByTestId("agent-composer-footer")).queryByText(/%/)).toBeNull();
  expect(footerParts()).toEqual(FOOTER_PARTS.filter((id) => id !== "agent-context-ring"));
});

// R1. A rebuild draws the ring from the replay alone, so a replay whose clearing frame came after
// its reading draws none, whatever the view drew before.
test("a rebuild from a replay that cleared the window after its reading draws no ring", async () => {
  const at = Date.parse("2026-09-27T21:16:16Z");
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
    replay: [assistantFrame(1, at, "Before the rotation."), contextFrame(2, 8_192, 32_768)],
  });
  await waitFor(() =>
    expect(screen.getByTestId("agent-context-share").textContent).toBe("25% of the window")
  );

  const first = sockets.latest();
  act(() => first.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
  const second = sockets.latest();
  act(() => second.open());
  answer(second, [
    assistantFrame(1, at, "Before the rotation."),
    contextFrame(2, 8_192, 32_768),
    clearedFrame(3),
  ]);

  await waitFor(() => expect(screen.queryByTestId("agent-context-ring")).toBeNull());
  expect(within(screen.getByTestId("agent-composer-footer")).queryByText(/%/)).toBeNull();
  // The message's body is drawn by the markdown engine, which loads lazily: the web-cold lane holds
  // that load, so the row waits for the text rather than reading it at once.
  expect(
    await within(screen.getByTestId("agent-thread")).findByText("Before the rotation.")
  ).toBeTruthy();
});

// The Layout rule (`web/src/AGENTS.md`), point 6: a panel the reader opened is the reader's. A
// clearing frame leaves the ring's open panel open, saying the window is not reported, and the
// next reading fills it. Closed by the reader, the ring goes with the reading, and a later
// reading draws it closed: a panel never opens by itself (INFRA-812's R1).
test("a clearing frame leaves the ring's open panel open and saying so, the next reading fills it, and a closed ring stays closed", async () => {
  const user = userEvent.setup();
  const view = await renderWithPickers([settingsFrame(1), commandsFrame(2, SWITCHES)]);
  view.frame(contextFrame(3, 8_192, 32_768));
  await waitFor(() => expect(screen.getByTestId("agent-context-ring")).toBeTruthy());
  await user.click(screen.getByTestId("agent-context-ring"));
  expect(screen.getByTestId("agent-context-popover")).toBeTruthy();

  view.frame(clearedFrame(4));

  await waitFor(() =>
    expect(screen.getByTestId("agent-context-share").textContent).toBe("No reading")
  );
  expect(screen.getByTestId("agent-context-ring")).toHaveAttribute("aria-expanded", "true");
  expect(screen.getByTestId("agent-context-popover").textContent).toContain(
    "The session is not reporting its context window now."
  );

  view.frame(contextFrame(5, 16_384, 32_768));

  await waitFor(() =>
    expect(screen.getByTestId("agent-context-share").textContent).toBe("50% of the window")
  );
  expect(screen.getByTestId("agent-context-popover").textContent).toContain(
    "16,384 of 32,768 tokens"
  );

  await user.click(screen.getByTestId("agent-context-ring"));
  expect(screen.queryByTestId("agent-context-popover")).not.toBeInTheDocument();
  view.frame(clearedFrame(6));
  await waitFor(() => expect(screen.queryByTestId("agent-context-ring")).toBeNull());
  view.frame(contextFrame(7, 8_192, 32_768));
  await waitFor(() =>
    expect(screen.getByTestId("agent-context-share").textContent).toBe("25% of the window")
  );
  expect(screen.getByTestId("agent-context-ring")).toHaveAttribute("aria-expanded", "false");
  expect(screen.queryByTestId("agent-context-popover")).not.toBeInTheDocument();
});

/** A dialog with an element of its own, open while it is drawn, as the search bar is. */
function OpenDialog(): ReactNode {
  const dialog = useDialog<HTMLDivElement>({ onClose: () => undefined, open: true });
  return (
    <div aria-label="Search" ref={dialog.containerRef} role="dialog">
      <input aria-label="Search words" />
    </div>
  );
}

// A ring with no reading is drawn only while its panel is open. A dialog opening over the panel -
// the search bar - closes it, and the ring goes with it, so the dialog had no control to give the
// focus back to as it closed, and the focus fell to the page's body. It now goes back to the group
// the ring stood in, beside the question mark, which stays.
test("a dialog opened over the open panel of a ring with no reading gives the focus back to the ring's group as it closes", async () => {
  const user = userEvent.setup();
  const view = await renderWithPickers([settingsFrame(1), commandsFrame(2, SWITCHES)]);
  view.frame(contextFrame(3, 8_192, 32_768));
  await waitFor(() => expect(screen.getByTestId("agent-context-ring")).toBeTruthy());
  await user.click(screen.getByTestId("agent-context-ring"));
  view.frame(clearedFrame(4));
  await waitFor(() =>
    expect(screen.getByTestId("agent-context-share").textContent).toBe("No reading")
  );
  expect(screen.getByTestId("agent-context-ring")).toHaveFocus();

  const dialog = render(<OpenDialog />);
  await waitFor(() => expect(screen.queryByTestId("agent-context-ring")).toBeNull());
  dialog.unmount();
  const group = screen.getByTestId("agent-help").closest(`[${DIALOG_RETURN_ATTRIBUTE}]`);
  expect(
    document.activeElement,
    `the dialog gave the focus to ${document.activeElement?.tagName}`
  ).toBe(group);
});

// Both panels open from the same corner, so opening help closes the context panel.
test("the question mark under the box opens the help panel, which Escape closes", async () => {
  const user = userEvent.setup();
  const view = await renderWithPickers([settingsFrame(1), commandsFrame(2, SWITCHES)]);
  view.frame(contextFrame(3, 68_000, 200_000));
  await waitFor(() => expect(screen.getByTestId("agent-context-ring")).toBeTruthy());

  await user.click(screen.getByTestId("agent-context-ring"));
  expect(screen.getByTestId("agent-context-popover")).toBeTruthy();

  await user.click(screen.getByRole("button", { name: "What the message box does" }));

  expect(screen.getByRole("dialog", { name: "What the message box does" })).toBeInTheDocument();
  expect(screen.queryByTestId("agent-context-popover")).not.toBeInTheDocument();

  await user.keyboard("{Escape}");

  expect(screen.queryByTestId("agent-help-popover")).not.toBeInTheDocument();
  expect(screen.getByTestId("agent-help")).toHaveAttribute("aria-expanded", "false");
});

// R6. The one line under the box belongs to Send: it reads nothing at rest, and says why a press
// was refused once a person has made one. How to send is a rule of the page, and the page prints
// none.
test("the line under the message box reads nothing at rest and carries Send's refusal once a person presses it", async () => {
  const user = userEvent.setup();
  renderLiveView({
    agentState: {},
    messages: [],
    putAgentState: answerAgentStates().mockResolvedValue({ unread_replies: 0 }),
  });
  const input = await modeSettled("steer");

  expect(composerHint()).toBe("");

  // Send is `aria-disabled`, never `disabled`, so the press is delivered and refused.
  await user.click(sendButton());

  await waitFor(() => expect(composerHint()).toBe("Type a message first."));

  await type(user, input, "run the tests");

  await waitFor(() => expect(composerHint()).toBe(""));

  await user.clear(composerInput());

  expect(composerHint()).toBe("");
});
