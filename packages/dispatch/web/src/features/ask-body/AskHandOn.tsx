import { useQuery } from "@tanstack/react-query";
import { type ReactNode, useContext, useState } from "react";

import { usersQuery } from "../../api/queries";
import type { Ask } from "../../api/types";
import { useHeldThroughAnswer } from "../../components/held-press";
import { MultiSelect } from "../../components/MultiSelect";
import { QueryError } from "../../components/QueryError";
import { usePageWords } from "../../components/tooltips";
import { badgeLow, badgePrimary, pageLabelChip, pagePaneBg } from "../../theme/classes";
import { pageQuietText, textMutedOnSurface } from "../../theme/shell-classes";
import { askWaitingOnPerson } from "../inbox/list-row";
import { type AskHandOnWrite, AskHandOnWritesContext, useAskHandOn } from "../inbox/useAskHandOn";
import {
  badgeReachHandlers,
  badgeSelectBadge,
  badgeSelectPageBadge,
  badgeSelectPageTrigger,
  badgeSelectPageWrapper,
  badgeSelectTrigger,
  badgeSelectWrapper,
} from "../issue/badge-select";
import { Timestamp } from "../refs/Timestamp";
import { ASK_HAND_ON_WORDS } from "./ask-body-words";
import { authored, type TextMarks } from "./ask-text";

/** The row that heads the people: no pick takes it, and it is the value where the server names
 *  nobody. */
const NOBODY = Object.freeze({ label: ASK_HAND_ON_WORDS.nobody, value: "" });

/**
 * Who an open ask waits on, and a control that hands it to somebody else, where a host draws it
 * beside the card: a focused ask's facts on the new issue page (`FocusedNodeFacts`), and an Inbox
 * row whose hand-on is out or refused. The card itself hands its ask on from its menu
 * (`useAskCardMenu`'s Hand this question to…, which opens `PeoplePicker`).
 *
 * The badge is the server's own answer (`waiting_on_person`: whoever the ask was handed to,
 * else the assignee of its issue, else the default assignee of its project, which every project
 * names), and it is the trigger of the shared list's single pick (`MultiSelect`), whose text box
 * narrows the people as the reader types: a pick of somebody else is the hand-on, in one step,
 * and a pick of the person it already waits on writes nothing, as a `<select>` set to the value
 * it holds fires nothing. Its people are everyone who has signed in (`usersQuery`, read only
 * once the reader reaches for the control and then kept for the session), with the assignee of
 * the ask's own issue offered first where the card has it - `assignee` is the Inbox row's
 * `issue.assignee`, the one read that hydrates the issue, and null on every other surface -
 * since handing the ask back to them is what empties the stored field and lets the ask follow
 * its issue again. Where it is null that person is still in the people list, under their own
 * login: the named choice is a label, not the only way to pick them, and the control's own
 * value comes from the ask itself.
 * Nobody heads the list, as it headed the native select the list replaced: a row no pick takes
 * (`disabledOption`), since the route takes a person's email and refuses anything else, and the
 * one marked picked where the server names nobody.
 *
 * Under it, where somebody has already handed the ask on, who did it and when
 * (`asked_of_by`, `asked_of_at`). A refusal shows the server's reason with Retry where the
 * reader pressed it, as `AssignToMe` does.
 *
 * Inside an Inbox the write is not the card's: the Inbox holds every card's hand-on, by ask
 * (`useAskHandOnWrites`), reached through the context it provides (`AskHandOnWritesContext`)
 * rather than a prop every host passes down, since the card the reader pressed can be one the
 * Inbox never rendered itself - the decision block its reading column draws through the document
 * page. The optimistic `waiting_on_person` takes the row out of the Inbox's own list the moment
 * the write starts (`isMine`, `inAssigneeFilter`), and the reading column's card goes whenever
 * the reader moves the selection, so the hold outlives the card: the Inbox keeps the row where
 * the reader saw it while the write is out, and the card drawn for the ask again, or the ask's
 * short row beside the column, shows the write's `Handing on…`, its refusal and its Retry. The
 * Inbox keeps only a row it drew: a card can be drawn inside a list that draws no row for its
 * ask - a Reply-thread card, a sibling ask block - and holding that ask would pull it into the
 * reader's list. Outside an Inbox the card makes its own write (`useAskHandOn`), which holds
 * nothing: no list there can drop the card.
 *
 * A host that hands `marks` (`AskBodyProps.marks`) gets the badge and the line under it each in
 * the mark of the body's own words, with each login inside them in the mark of a value; inside
 * `NoTooltips` the time marks itself (`Timestamp`). The list the badge opens is the shared
 * list's own (`MultiSelect`), which draws no mark. A refusal is the server's words, with
 * `QueryError`'s Retry beside them, so it wears the mark of a value, as the body's form wears it
 * for the refusals under its answer box.
 */
export function AskHandOn({
  ask,
  assignee,
  marks,
}: {
  ask: Ask;
  assignee: string | null;
  marks?: TextMarks;
}): ReactNode {
  const writes = useContext(AskHandOnWritesContext);
  return writes === undefined ? (
    <OwnAskHandOn ask={ask} assignee={assignee} marks={marks} />
  ) : (
    <HandOnControl ask={ask} assignee={assignee} marks={marks} write={writes.of(ask)} />
  );
}

/** The hand-on of a card drawn outside an Inbox, as the card's own write (`useAskHandOn`). */
function OwnAskHandOn({
  ask,
  assignee,
  marks,
}: {
  ask: Ask;
  assignee: string | null;
  marks: TextMarks | undefined;
}): ReactNode {
  return <HandOnControl ask={ask} assignee={assignee} marks={marks} write={useAskHandOn(ask)} />;
}

/** The badge, the list it opens and the refusal under them, drawn from `write`: the Inbox's
 *  hand-on of the ask, or the card's own. */
function HandOnControl({
  ask,
  assignee,
  marks,
  write,
}: {
  ask: Ask;
  assignee: string | null;
  marks: TextMarks | undefined;
  write: AskHandOnWrite;
}): ReactNode {
  const [wanted, setWanted] = useState(false);
  const people = useQuery({ ...usersQuery(), enabled: wanted });
  const [open, setOpen] = useState(false);
  const page = usePageWords();
  // The trigger is held (`aria-disabled`, which keeps the focus on it) from the pick until the
  // commit after the write's answer (`useHeldThroughAnswer`). Inside an Inbox the write's
  // `pending` and the Inbox's hold on the row come from the same state, so the Inbox lets go of
  // the row in the answer's own commit, while the trigger is still held: where the hand-on takes
  // the ask out of the reader's list, that commit takes the row and this card away. A refusal
  // lets go of the trigger the commit after its answer, with Retry beside it. While held, the
  // list does not open.
  const held = useHeldThroughAnswer(write.pending);
  const waitingOn = askWaitingOnPerson(ask) ?? "";
  // The people are listed only while the list stands open, which is after the reader reached for
  // the control and they were asked for: the query keeps its people for the session, so a card
  // that built its options from whatever another control had already fetched would map every
  // signed-in person on every render of every open ask on the page.
  const logins = (open ? (people.data ?? []) : [])
    .map((user) => user.login)
    .filter((login) => login !== assignee);
  // Whoever holds the ask stays in the list even where the people list does not carry them (it
  // is unread until the reader reaches for the control), so the list always holds the value it
  // marks.
  const others =
    waitingOn === "" || waitingOn === assignee || logins.includes(waitingOn)
      ? logins
      : [waitingOn, ...logins];
  const options = assignee === null ? others : [assignee, ...others];
  const handedOnBy = ask.asked_of_by ?? "";
  const handedOnAt = ask.asked_of_at ?? null;
  const tone = waitingOn === "" ? badgeLow : badgePrimary;
  // Inside `NoTooltips` each colour is one of the new issue page's: the line is its quiet words,
  // and the badge its label chip, or the quiet words on the same ground while `waitingOn` is
  // empty (the ask names no login), as the assignee's badge is drawn there.
  const badgeTone =
    page === null
      ? `${tone.bg} ${tone.text}`
      : waitingOn === ""
        ? `${pagePaneBg} ${pageQuietText}`
        : pageLabelChip;
  // Who the ask waits on, in the badge. Where a host hands `marks` it is one inline item, as the
  // words were one text, so the flex badge keeps the space before the login.
  const askedOf =
    marks === undefined ? (
      `${ASK_HAND_ON_WORDS.asked_of} ${waitingOn}`
    ) : (
      <span>
        {`${ASK_HAND_ON_WORDS.asked_of} `}
        {authored(marks, waitingOn)}
      </span>
    );
  // Inside `NoTooltips` who the ask waits on and who handed it on are values, so each breaks
  // anywhere and the badge's wrapper and the trigger in it narrow to the line rather than keep
  // their width; the trigger still covers the badge however many lines it takes
  // (`badgeSelectPageTrigger`).
  return (
    <div
      className={`mt-1.5 flex flex-wrap items-center gap-x-1.5 gap-y-1 text-xs ${page === null ? textMutedOnSurface : pageQuietText}`}
    >
      {/* The wrapper is the tap target with the focus ring, and the badge inside it is the
          list's trigger. */}
      <span
        className={page === null ? badgeSelectWrapper : badgeSelectPageWrapper}
        data-ask-hand-on={ask.id}
        {...badgeReachHandlers(() => setWanted(true))}
      >
        <MultiSelect
          ariaDisabled={held}
          chevron={false}
          disabledOption={NOBODY}
          emptyMessage={people.isPending ? "Loading people…" : "Nobody matches that."}
          error={people.isError ? "Could not load the people list." : null}
          label={ASK_HAND_ON_WORDS.hand_to}
          mode="single"
          onOpenChange={(next) => setOpen(next && !held)}
          onPick={(login) => {
            if (login !== waitingOn) write.submit(login);
          }}
          open={open}
          optionLabel={(login) =>
            login === assignee ? `${login} ${ASK_HAND_ON_WORDS.assignee}` : login
          }
          options={options}
          searchLabel="Search people"
          triggerClassName={page === null ? badgeSelectTrigger : badgeSelectPageTrigger}
          // The server's own answer, `""` where it names nobody, which only a Dispatch older
          // than every project naming a default answers: the Nobody row holds that value, so it
          // is marked picked and no pick takes it, and the badge's words still name the trigger
          // after the list's name.
          value={waitingOn}
        >
          <span
            className={`${page === null ? badgeSelectBadge : badgeSelectPageBadge} ${badgeTone}`}
            {...marks?.pageChrome}
          >
            {write.pending
              ? ASK_HAND_ON_WORDS.handing_on
              : waitingOn === ""
                ? ASK_HAND_ON_WORDS.asked_of_nobody
                : askedOf}
          </span>
        </MultiSelect>
      </span>
      {handedOnBy === "" || handedOnAt === null ? null : (
        <span
          className={page === null ? undefined : "min-w-0 max-w-full [overflow-wrap:anywhere]"}
          {...marks?.pageChrome}
        >
          {`${ASK_HAND_ON_WORDS.handed_on_by} `}
          {authored(marks, handedOnBy)} <Timestamp at={handedOnAt} />
        </span>
      )}
      {write.failed ? (
        <span className="basis-full" {...marks?.authorText}>
          <QueryError
            message={write.error ?? ASK_HAND_ON_WORDS.failed}
            onRetry={write.retry}
            retrying={write.pending}
          />
        </span>
      ) : null}
    </div>
  );
}
