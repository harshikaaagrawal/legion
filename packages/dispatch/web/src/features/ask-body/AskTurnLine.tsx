import type { ReactNode } from "react";

import type { Actor, Ask } from "../../api/types";
import { QueryError } from "../../components/QueryError";
import { useTooltips } from "../../components/tooltips";
import {
  pageMutedText,
  pageQuietText,
  textMutedOnSurface,
  textSecondaryOnSurface,
} from "../../theme/shell-classes";
import type { AgentNames } from "../conversation/CachedAuthor";
import { askWaitingOnPerson } from "../inbox/list-row";
import type { AskHandOnWrite } from "../inbox/useAskHandOn";
import { Timestamp } from "../refs/Timestamp";
import { AskAgent } from "./ask-agent";
import { ASK_HAND_ON_WORDS, ASK_LINE_WORDS } from "./ask-body-words";
import { authored, type TextMarks } from "./ask-text";

/**
 * Each colour the line draws inside `NoTooltips`, the new issue page's: whose turn it is in the
 * muted grey a reader acts on, and the rest of the line in the quiet grey. They stand in this
 * table, not beside `main`'s classes, for the reason the ask body's own table gives (`ON_PAGE`
 * in `AskBody.tsx`).
 */
const ON_PAGE = {
  muted: pageMutedText,
  quiet: pageQuietText,
} as const;

/**
 * Whose turn an open ask is, under its question, where it is not the reader's own: an agent's,
 * or that of a person the reader's question waits on who is not the reader, and "Handing on…"
 * while a hand-on is out. Who last handed the question on, and when, stands beside it: the stored
 * pair, which a hand-on back to the issue's assignee writes too. Under the line, a hand-on that
 * failed says why, with its Retry.
 */
export function AskTurnLine({
  agentNames,
  ask,
  handOn,
  marks,
  turnHolder,
  viewer,
}: {
  agentNames: AgentNames;
  /** The ask the body draws (`AskAnswerForm.displayedAsk`). */
  ask: Ask;
  /** The hand-on write the card's menu makes (`useAskCardMenu`). */
  handOn: AskHandOnWrite;
  marks?: TextMarks;
  /** Whose turn the ask is (`askTurnHolder`). */
  turnHolder: "you" | Actor | null;
  /** The reader's login. */
  viewer: string | undefined;
}): ReactNode {
  const tooltips = useTooltips();
  const waitingOnPerson = askWaitingOnPerson(ask) ?? "";
  const turnLabel: ReactNode =
    turnHolder === null ? null : handOn.pending ? (
      ASK_HAND_ON_WORDS.handing_on
    ) : turnHolder !== "you" ? (
      <>
        {`${ASK_LINE_WORDS.waiting_on} `}
        <AskAgent actor={turnHolder} agentNames={agentNames} inline marks={marks} />
      </>
    ) : waitingOnPerson === "" || waitingOnPerson === viewer ? null : (
      <>
        {`${ASK_LINE_WORDS.waiting_on} `}
        {authored(marks, waitingOnPerson)}
      </>
    );
  const handedOnBy = ask.state === "open" ? (ask.asked_of_by ?? "") : "";
  const handedOnAt = ask.asked_of_at ?? "";
  const handedOn = handedOnBy !== "" && handedOnAt !== "" && !handOn.pending;
  return (
    <>
      {/* The one part of the ask's provenance a reader acts on, on its own line under the
          question. An agent's name is what gives up width; a person's name and the hand-on stay
          whole, and read as one phrase: "Waiting on bruno, handed on by dana 20 minutes ago". */}
      {turnLabel === null && !handedOn ? null : (
        <p
          className={`mt-1.5 flex min-w-0 items-center gap-x-1.5 text-xs ${tooltips ? `whitespace-nowrap ${textMutedOnSurface}` : `flex-wrap ${ON_PAGE.quiet}`}`}
        >
          {turnLabel === null ? null : (
            <span
              className={`${tooltips ? (turnHolder === "you" ? "shrink-0" : "min-w-0 truncate") : "min-w-0 [overflow-wrap:anywhere]"} font-semibold ${tooltips ? textSecondaryOnSurface : ON_PAGE.muted}`}
              data-testid={`turn-${ask.id}`}
              {...marks?.pageChrome}
            >
              {turnLabel}
              {handedOn ? "," : null}
            </span>
          )}
          {handedOn ? (
            <span
              className={tooltips ? "shrink-0" : "min-w-0 max-w-full [overflow-wrap:anywhere]"}
              data-ask-handed-on=""
              {...marks?.pageChrome}
            >
              {`${ASK_HAND_ON_WORDS.handed_on_by} `}
              {authored(marks, handedOnBy)} <Timestamp at={handedOnAt} />
            </span>
          ) : null}
        </p>
      )}
      {handOn.failed ? (
        <div className="mt-1.5" {...marks?.authorText}>
          <QueryError
            message={handOn.error ?? ASK_HAND_ON_WORDS.failed}
            onRetry={handOn.retry}
            retrying={handOn.pending}
          />
        </div>
      ) : null}
    </>
  );
}
