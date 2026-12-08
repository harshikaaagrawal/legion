import type { ReactNode } from "react";

import type { Ask, AskRead } from "../../api/types";
import { CopyButton } from "../../components/CopyButton";
import { ChevronIcon } from "../../components/DisclosureToggle";
import { PanelTrigger } from "../../components/PanelTrigger";
import { useTooltips } from "../../components/tooltips";
import { menuRule, pageHairBg, pageHairBorder, pagePaperBg } from "../../theme/classes";
import {
  borderDefault,
  card,
  pageQuietText,
  textMutedHoverToSecondary,
  textMutedOnSurface,
} from "../../theme/shell-classes";
import { AskRecipients } from "../inbox/AskRecipients";
import { useAgentText } from "../refs/AgentName";
import { ASK_CARD_WORDS, ASK_LINE_WORDS } from "./ask-body-words";

/**
 * Each colour the asker's elements draw inside `NoTooltips`, the new issue page's: the asker's
 * control is the quiet grey a reader acts on, the copy handles the quiet grey, and the popover
 * the control opens the page's paper inside its hairline rule, a hairline between its parts.
 * They stand in this table, not beside `main`'s classes, for the reason the ask body's own table
 * gives (`ON_PAGE` in `AskBody.tsx`).
 */
const ON_PAGE = {
  frame: `${pageHairBorder} ${pagePaperBg}`,
  quiet: pageQuietText,
  quietAct: `${pageQuietText} hover:text-page-muted`,
  rule: pageHairBg,
} as const;

/**
 * Who asked, on the ask body's first line: a control that opens the asker's popover (the
 * session's copy handles and every session the answer reaches), wrapping the pre-rendered asker
 * name from `AskHeader` (`CardAskHeader`'s `control`). The body keeps whether the popover is
 * open (`open`).
 */
export function AskAsker({
  ask,
  label,
  onOpenChange,
  open,
  thread,
}: {
  /** The ask the body draws (`AskAnswerForm.displayedAsk`). */
  ask: Ask;
  /** Pre-rendered asker name from `AskHeader` (`CardAskHeader`'s `control`), wrapped directly in
   *  the trigger button so the header keeps its own baseline, clamp and `data-ask-asker-name`. */
  label: ReactNode;
  onOpenChange: (open: boolean) => void;
  open: boolean;
  /** The ask's thread read, which names whom the answer reaches. */
  thread: AskRead | undefined;
}): ReactNode {
  const tooltips = useTooltips();
  const agentText = useAgentText();
  // The asker as its popover's label: a block ask the server indexed with no pending author has
  // an empty label and reads as "asked". A session's label also carries its full id, since an
  // untitled session's name is the short form `session:<8>…` that sessions started in the same
  // minute share.
  const sessionAuthor = ask.author.kind === "session" ? ask.author : undefined;
  const askerTitle =
    ask.author.id === ""
      ? ASK_LINE_WORDS.asked
      : sessionAuthor === undefined
        ? agentText.label(ask.author)
        : `${agentText.label(sessionAuthor)} · ${sessionAuthor.id}`;
  // The copy handles' values: the title the session stamped, as the clipboard has always had it.
  const sessionTitle = sessionAuthor?.origin?.session_title?.trim();
  const tmuxTarget = sessionAuthor?.origin?.tmux;
  // What a reader wants perhaps once a week, one click away behind the asker's chevron: the
  // session's own handles - its ID, its title, its tmux target - and every session a person's
  // answer and replies reach, each of which the reader can take off the ask.
  const askerPanel = (
    <>
      {sessionAuthor === undefined ? null : (
        <div
          className={`flex flex-wrap items-center gap-x-3 gap-y-1 text-xs ${tooltips ? textMutedOnSurface : ON_PAGE.quiet}`}
        >
          <CopyButton value={sessionAuthor.id} what={ASK_CARD_WORDS.copy_id_what}>
            {ASK_CARD_WORDS.copy_id}
          </CopyButton>
          {sessionTitle === undefined || sessionTitle === "" ? null : (
            <CopyButton value={sessionTitle} what={ASK_CARD_WORDS.copy_title_what}>
              {ASK_CARD_WORDS.copy_title}
            </CopyButton>
          )}
          {tmuxTarget === undefined ? null : (
            <CopyButton value={tmuxTarget} what={ASK_CARD_WORDS.copy_tmux_what}>
              {tmuxTarget}
            </CopyButton>
          )}
        </div>
      )}
      {sessionAuthor === undefined ? null : (
        <div aria-hidden="true" className={`h-px ${tooltips ? menuRule : ON_PAGE.rule}`} />
      )}
      <AskRecipients
        askId={ask.id}
        claimant={thread?.claimant ?? null}
        followers={thread?.followers ?? []}
        owner={ask}
        route={thread?.route ?? null}
        routeHolder={thread?.route_holder ?? null}
        routeStatus={thread?.route_status ?? null}
      />
    </>
  );
  return (
    <PanelTrigger
      appearance={{
        className: `flex min-w-0 items-center gap-1 ${tooltips ? textMutedHoverToSecondary : ON_PAGE.quietAct}`,
        kind: "class",
      }}
      label={
        <>
          {label}
          <ChevronIcon expanded={open} />
        </>
      }
      onOpenChange={onOpenChange}
      open={open}
      panelClassName={`z-50 flex w-80 flex-col gap-3 rounded-lg border p-3 shadow-lg outline-none ${tooltips ? `${card} ${borderDefault}` : ON_PAGE.frame}`}
      // Inside `NoTooltips` the popover is named by the asker's name as the body draws it, so a
      // session nothing names is An agent there too; its id is the copy's own name.
      panelLabel={tooltips ? askerTitle : agentText.author(ask.author)}
    >
      {() => askerPanel}
    </PanelTrigger>
  );
}
