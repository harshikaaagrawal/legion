import { useQuery } from "@tanstack/react-query";
import { type ReactNode, useContext, useState, useSyncExternalStore } from "react";
import { Link, useLocation } from "react-router-dom";

import { api } from "../../api/client";
import {
  inboxQuery,
  prioritySummaryQuery,
  projectsQuery,
  userAgentStateQuery,
} from "../../api/queries";
import type { AuthenticatedUser } from "../../api/types";
import { AGENT_WORKSPACE_PATH } from "../../app-route-paths";
import { ChevronIcon } from "../../components/DisclosureToggle";
import { PinButton } from "../../components/PinButton";
import {
  railAccentText,
  railActiveBg,
  railBadgeBg,
  railBadgeText,
  railBorder,
  railDangerText,
  railHoverBg,
  railHoverText,
  railMutedText,
  railNeedsYouBadgeBg,
  railNeedsYouBadgeText,
  railSecondaryText,
} from "../../theme/shell-classes";
import { useLiveViews } from "../agent-view/live-views";
import { useAgentPinWrite, usePinnedAgents } from "../agents/pins";
import { totalUnreadReplies, unreadRepliesLabel } from "../agents/unread";
import { InboxCountBadge } from "../inbox/InboxCountBadge";
import { useDrawnInboxCount } from "../inbox/useInboxCount";
import { useIssuePageChoice } from "../issue-page/choice";
import { PRIORITIES_PATH } from "../priorities/priority-routes";
import { AgentName, useAgentText } from "../refs/AgentName";
import {
  buildIssuePath,
  buildProjectPath,
  parseIssuePath,
  parseProjectPath,
  routeIsInbox,
  unknownToShell,
} from "../refs/page-routes";
import { AgentWorkspaceNavigation } from "../refs/WorkspaceLink";

/** The rows the Agents heading folds, named so the heading's chevron can say what it controls. */
const PINNED_AGENTS_ID = "rail-pinned-agents";

/**
 * One pinned agent in the rail: its running mark, name, unread replies and unpin control.
 * The name links to the workspace. Opening another agent there replaces the workspace address.
 */
function PinnedAgentRow({
  onNavigate,
  onUnpin,
  replace,
  selected,
  sessionId,
  unread,
}: {
  onNavigate: (() => void) | undefined;
  onUnpin: () => void;
  replace: boolean;
  selected: boolean;
  sessionId: string;
  unread: number;
}): ReactNode {
  const name = useAgentText().sessionText(sessionId, undefined);
  return (
    <li
      aria-current={selected ? "page" : undefined}
      className={`flex items-center gap-2 rounded px-2 text-sm ${selected ? railActiveBg : ""}`}
    >
      <AgentName
        className="min-w-0 flex-1"
        onNavigate={onNavigate}
        replace={replace}
        sessionId={sessionId}
        storedTitle={undefined}
      />
      {unread === 0 ? null : (
        <span
          className={`shrink-0 rounded-full px-1.5 py-0.5 text-xs ${railBadgeBg} ${railBadgeText}`}
          title={unreadRepliesLabel(unread)}
        >
          {unread}
        </span>
      )}
      <PinButton label={`Unpin ${name} from the sidebar`} onClick={onUnpin} pinned quiet />
    </li>
  );
}

/** One rail entry. Its groups, in this order: Name (the label and its detail, one item) and Count
 *  (the open-ask count, when there is one). A pinned issue or a project reads its key with its
 *  title beside it, the title wrapping inside the Name item; a page of the app (`detailUnder`)
 *  reads its name with the description on a line of its own under it, so a description never
 *  stands as a second column that wraps into three lines beside a one-word name. Name shrinks and
 *  wraps inside itself, so Count keeps its place beside it. */
function RailRow({
  badge,
  detail,
  detailUnder = false,
  label,
  onNavigate,
  selected,
  to,
}: {
  badge: number | undefined;
  detail: string;
  detailUnder?: boolean;
  label: string;
  onNavigate: (() => void) | undefined;
  selected: boolean;
  to: string;
}): ReactNode {
  return (
    <li>
      <Link
        aria-current={selected ? "page" : undefined}
        className={
          selected
            ? `flex items-baseline gap-2 rounded px-2 py-1.5 text-sm font-medium ${railActiveBg} ${railAccentText}`
            : `flex items-baseline gap-2 rounded px-2 py-1.5 text-sm ${railHoverBg}`
        }
        onClick={onNavigate}
        to={to}
      >
        <span
          className={
            detailUnder
              ? "flex min-w-0 flex-1 flex-col"
              : "flex min-w-0 flex-1 items-baseline gap-2"
          }
        >
          {detailUnder ? (
            <>
              <span className="font-medium">{label}</span>
              <span className={`text-xs font-normal ${railSecondaryText}`}>{detail}</span>
            </>
          ) : (
            <>
              <span className="shrink-0 font-medium whitespace-nowrap">{label}</span>
              <span className={`min-w-0 flex-1 [overflow-wrap:anywhere] ${railSecondaryText}`}>
                {detail}
              </span>
            </>
          )}
        </span>
        {badge === undefined ? null : (
          <span
            className={`shrink-0 rounded-full px-1.5 py-0.5 text-xs ${railBadgeBg} ${railBadgeText}`}
          >
            {badge}
          </span>
        )}
      </Link>
    </li>
  );
}

/** The rail's Inbox link, with one number on it composed in one place (`useInboxCount.ts`): the
 *  work waiting on the reader plus the threads they have not read, which the Inbox lists beside
 *  those asks. It reads the number itself, so a fetch of it draws the link again and not the
 *  rail. */
function RailInboxLink({ onNavigate }: { onNavigate: (() => void) | undefined }): ReactNode {
  const { count, pending } = useDrawnInboxCount();
  return (
    <Link
      className={`mt-1 flex flex-1 items-baseline gap-2 rounded px-2 py-1.5 text-sm font-medium ${railSecondaryText} ${railHoverBg} ${railHoverText}`}
      data-inbox-count-pending={pending || undefined}
      onClick={onNavigate}
      to="/"
    >
      <span>Inbox</span>
      {/* No number while a read the count adds up has not answered (`useInboxCount`). */}
      <InboxCountBadge count={count ?? 0} />
    </Link>
  );
}

/**
 * The navigation, in the sidebar or the phone's drawer. Its groups, top to bottom, each a section
 * of its own: the hide control; Inbox (the Inbox link with its count, then Peek, on one line);
 * Agents (the Agents link with its new replies, then the fold beside it, on one line, and the
 * pinned agents under them while the fold is open); Pages (Priorities, Delivery and Pipeline, each
 * a `RailRow` with its description under its name); Pinned (one `RailRow` per pinned issue, while
 * any is pinned); Projects (one `RailRow` per project); and Settings. Each line keeps its count
 * and its control at its right; its name shrinks and wraps inside it, so nothing scrolls sideways
 * at the sidebar's width.
 */
export function Sidebar({
  onHide,
  onNavigate,
  onOpenInboxDrawer,
  user,
}: {
  onHide?: () => void;
  onNavigate?: () => void;
  onOpenInboxDrawer?: () => void;
  user: AuthenticatedUser;
}): ReactNode {
  const location = useLocation();
  const inbox = useQuery(inboxQuery());
  const pinned = useQuery({
    queryKey: ["issues", "pinned"],
    queryFn: () => api.listIssues({ pinned: true }),
  });
  const projects = useQuery(projectsQuery());
  // The number beside Priorities (INFRA-2947, R8): the two faults added - the work in flight
  // under no priority and the priority work parked in `backlog` or `icebox` - read from the
  // summary call alone, which answers neither list. An event that moves a relation, a status or
  // a parent refreshes it with the page (`api/event-refresh.ts`). A deployment that has written
  // no priority answers `empty` and no number is drawn, since nothing is yet off a list that
  // does not exist; a read that failed draws none either, rather than a zero it did not read.
  const prioritySummary = useQuery(prioritySummaryQuery()).data;
  const priorityFaults =
    prioritySummary === undefined || (prioritySummary.empty ?? "") !== ""
      ? undefined
      : prioritySummary.work_under_no_priority.count + prioritySummary.priority_work_parked.count;
  const agentState = useQuery(userAgentStateQuery()).data;
  const unreadReplies = totalUnreadReplies(agentState);
  const pinnedAgents = usePinnedAgents();
  const writePin = useAgentPinWrite();
  const [agentsOpen, setAgentsOpen] = useState(true);
  const workspace = useContext(AgentWorkspaceNavigation);
  const views = useLiveViews();
  const hasOpenAgents = useSyncExternalStore(
    views.subscribe,
    () => views.opened(user.login).length > 0
  );
  const currentLiveView = workspace?.activeSession;
  // Where the reader draws today's page, an address of the new issue page alone is no issue's,
  // so no row is the page there, as on `main` (`unknownToShell`).
  const newPage = useIssuePageChoice()[0] === "outline";
  const currentIssue = unknownToShell(location.pathname, newPage)
    ? undefined
    : parseIssuePath(location.pathname)?.key;
  const currentProject = parseProjectPath(location.pathname)?.project;

  const hideControl =
    onHide === undefined ? null : (
      <button
        aria-label="Hide sidebar"
        className={`absolute top-2 right-2 min-h-11 min-w-11 rounded-lg text-sm font-medium ${railHoverBg}`}
        onClick={onHide}
        type="button"
      >
        <span aria-hidden="true">‹</span>
      </button>
    );

  if (inbox.isPending || pinned.isPending || projects.isPending) {
    return (
      <>
        {hideControl}
        {/* Marked as the Inbox link is while its number is still to come: the rail draws that
            link, and the number in it, only once these reads have answered, so until then the
            number is not on the page, whichever of them is still out. */}
        <p className={`mt-8 text-sm ${railMutedText}`} data-inbox-count-pending="">
          Loading navigation…
        </p>
      </>
    );
  }
  if (inbox.isError || pinned.isError || projects.isError) {
    return (
      <>
        {hideControl}
        <p className={`mt-8 text-sm ${railDangerText}`}>Could not load navigation.</p>
      </>
    );
  }

  return (
    <>
      {hideControl}
      <nav aria-label="Navigation" className="mt-8 space-y-5">
        <section className="flex items-center gap-1">
          <RailInboxLink onNavigate={onNavigate} />
          {/* The Inbox page is the Inbox already, so there is nothing to peek at from it. */}
          {onOpenInboxDrawer === undefined || routeIsInbox(location.pathname) ? null : (
            <button
              aria-label="Peek at the inbox without leaving this page"
              className={`mt-1 shrink-0 rounded px-2 py-1.5 text-sm font-medium ${railSecondaryText} ${railHoverBg} ${railHoverText}`}
              onClick={onOpenInboxDrawer}
              type="button"
            >
              Peek
            </button>
          )}
        </section>
        <section>
          <div className="flex items-center gap-1">
            <Link
              aria-current={location.pathname === "/agents" ? "page" : undefined}
              className={
                location.pathname === "/agents"
                  ? `mt-1 flex min-w-0 flex-1 items-baseline gap-2 rounded px-2 py-1.5 text-sm font-medium ${railActiveBg} ${railAccentText}`
                  : `mt-1 flex min-w-0 flex-1 items-baseline gap-2 rounded px-2 py-1.5 text-sm font-medium ${railSecondaryText} ${railHoverBg} ${railHoverText}`
              }
              onClick={onNavigate}
              to="/agents"
            >
              <span>Agents</span>
              {unreadReplies === 0 ? null : (
                <span
                  className={`rounded-full px-1.5 py-0.5 text-xs ${railNeedsYouBadgeBg} ${railNeedsYouBadgeText}`}
                >
                  {unreadRepliesLabel(unreadReplies)}
                </span>
              )}
            </Link>
            {/* The heading stays the link to the Agents page, so the fold is a control of its
                own beside it rather than the heading itself. */}
            <button
              aria-controls={PINNED_AGENTS_ID}
              aria-expanded={agentsOpen}
              aria-label={agentsOpen ? "Hide pinned agents" : "Show pinned agents"}
              className={`mt-1 flex min-h-11 min-w-11 shrink-0 items-center justify-center rounded ${railSecondaryText} ${railHoverBg} ${railHoverText}`}
              onClick={() => setAgentsOpen(!agentsOpen)}
              type="button"
            >
              <ChevronIcon expanded={agentsOpen} />
            </button>
          </div>
          {agentsOpen ? (
            pinnedAgents.length === 0 ? (
              <p className={`mt-1 px-2 text-sm ${railMutedText}`} id={PINNED_AGENTS_ID}>
                Pin an agent on the Agents page, or in its live view, to keep it here.
              </p>
            ) : (
              <ul className="mt-1 space-y-0.5" id={PINNED_AGENTS_ID}>
                {pinnedAgents.map((sessionId) => (
                  <PinnedAgentRow
                    key={sessionId}
                    onNavigate={onNavigate}
                    onUnpin={() => writePin(sessionId, false)}
                    replace={currentLiveView != null}
                    selected={sessionId === currentLiveView}
                    sessionId={sessionId}
                    unread={agentState?.[sessionId]?.unread_replies ?? 0}
                  />
                ))}
              </ul>
            )
          ) : null}
          {workspace?.shown === true || !hasOpenAgents ? null : (
            <Link
              className={`mt-1 block rounded px-2 py-1.5 text-sm font-medium ${railSecondaryText} ${railHoverBg} ${railHoverText}`}
              onClick={onNavigate}
              to={AGENT_WORKSPACE_PATH}
            >
              Agent workspace
            </Link>
          )}
        </section>
        <section>
          <ul className="mt-1 space-y-0.5">
            <RailRow
              badge={priorityFaults}
              detail="Priorities and the work under them"
              detailUnder
              label="Priorities"
              onNavigate={onNavigate}
              // The entry stands for the whole of the priorities, so it stays lit on one
              // priority's own page (`/priorities/<id>`) as well as on the list.
              selected={
                location.pathname === PRIORITIES_PATH ||
                location.pathname.startsWith(`${PRIORITIES_PATH}/`)
              }
              to={PRIORITIES_PATH}
            />
            <RailRow
              badge={undefined}
              detail="Deploys, merges, and pipeline failures"
              detailUnder
              label="Delivery"
              onNavigate={onNavigate}
              selected={location.pathname === "/delivery"}
              to="/delivery"
            />
            <RailRow
              badge={undefined}
              detail="CI and deploy step timings"
              detailUnder
              label="Pipeline"
              onNavigate={onNavigate}
              selected={location.pathname === "/pipeline"}
              to="/pipeline"
            />
          </ul>
        </section>
        {pinned.data.length === 0 ? null : (
          <section>
            <h2 className={`px-2 text-xs font-semibold tracking-wide uppercase ${railMutedText}`}>
              Pinned
            </h2>
            <ul className="mt-1 space-y-0.5">
              {pinned.data.map((issue) => (
                <RailRow
                  badge={issue.open_asks === 0 ? undefined : issue.open_asks}
                  detail={issue.title}
                  key={issue.key}
                  label={issue.key}
                  onNavigate={onNavigate}
                  selected={issue.key === currentIssue}
                  to={buildIssuePath({ key: issue.key, kind: "issue" })}
                />
              ))}
            </ul>
          </section>
        )}
        <section>
          <h2 className={`px-2 text-xs font-semibold tracking-wide uppercase ${railMutedText}`}>
            Projects
          </h2>
          <ul className="mt-1 space-y-0.5">
            {projects.data.map((project) => (
              <RailRow
                badge={
                  project.open_asks === undefined || project.open_asks === 0
                    ? undefined
                    : project.open_asks
                }
                detail={project.name}
                key={project.key}
                label={project.key}
                onNavigate={onNavigate}
                selected={project.key === currentProject}
                to={buildProjectPath({ kind: "project", project: project.key })}
              />
            ))}
          </ul>
        </section>
        {user.kind === "user" ? (
          <div className={`border-t pt-4 ${railBorder}`}>
            <Link
              className={`block rounded px-2 py-1.5 text-sm font-medium ${railSecondaryText} ${railHoverBg} ${railHoverText}`}
              onClick={onNavigate}
              to="/settings"
            >
              Settings
            </Link>
          </div>
        ) : null}
      </nav>
    </>
  );
}
