import { useQuery } from "@tanstack/react-query";
import { type ReactNode, type RefObject, useRef, useState } from "react";

import { usersQuery } from "../api/queries";
import {
  focusBorder,
  menuItemActiveBg,
  pageFailedText,
  pageHairBorder,
  pagePaperBg,
  pageRowHoverBg,
} from "../theme/classes";
import {
  borderDefault,
  card,
  dangerText,
  inputClasses,
  linkText,
  pageInkText,
  pageMutedText,
  pageQuietText,
  textMutedOnSurface,
  textSecondaryOnSurface,
} from "../theme/shell-classes";
import { AnchoredPanel } from "./AnchoredPanel";
import { CONTROL } from "./control-names";
import { useTooltips } from "./tooltips";

/**
 * Each colour the picker draws inside `NoTooltips`, the new issue page's, by the role its colour
 * has on today's pages: the panel is the page's paper inside its hairline rule, the box the
 * page's field, which keeps the application's focus rule, a person the ink, the mark grey under
 * the pointer, what qualifies a person the muted grey, the wait for the people the quiet grey,
 * a read of them that failed the failed red, and the tick of the person asked now the ink.
 */
const ON_PAGE = {
  failure: pageFailedText,
  field: `${pageHairBorder} ${pagePaperBg} ${pageInkText} placeholder:text-page-quiet ${focusBorder}`,
  frame: `${pageHairBorder} ${pagePaperBg}`,
  loading: pageQuietText,
  person: `${pageInkText} ${pageRowHoverBg} focus-visible:bg-page-mark`,
  qualifier: pageMutedText,
  tick: pageInkText,
} as const;

/**
 * A list of the people who can be handed something, open under the control that opened it:
 * everyone who has signed in (`usersQuery`, read when the picker opens and kept for the session),
 * with `assignee` first, and the person `waitingOn` names ticked. Typing narrows the list; Enter
 * picks the first person left. The ask card's **Hand this question to…** opens it under its
 * split button (`ask-body/useAskCardMenu.tsx`), with the assignee of the ask's own
 * issue first, since handing it back to them is what lets the ask follow its issue again. Inside
 * `NoTooltips` it draws in the page's colours (`ON_PAGE`), and a login, a value, breaks anywhere
 * rather than be cut short, since no tooltip there gives back what an ellipsis cut. A read of the
 * people that failed says so in place of the list, as every list of people does, rather than
 * offer the people it holds as if they were everyone. Escape, Tab out of it and a pick each give
 * the focus back to the control that held it as the picker opened (the card's More actions, or
 * the card whose `a` opened it), as a dialog's close does (`useDialog`), so it never drops to the
 * page: the anchor is the frame around the split button, which takes no focus.
 */
export function PeoplePicker({
  anchorRef,
  assignee,
  label,
  onClose,
  onPick,
  waitingOn,
}: {
  anchorRef: RefObject<HTMLElement | null>;
  /** The person offered first, where the host has one (the ask card has it only for an Inbox
   *  row, the one read that carries the issue's assignee). */
  assignee: string | null;
  /** The picker's name, and its box's: what a pick does ("Hand this question to"). */
  label: string;
  onClose: () => void;
  onPick: (login: string) => void;
  waitingOn: string;
}): ReactNode {
  const tooltips = useTooltips();
  const people = useQuery(usersQuery());
  const [filter, setFilter] = useState("");
  const logins = (people.data ?? []).map((user) => user.login);
  const ordered = [
    ...(assignee === null ? [] : [assignee]),
    ...logins.filter((login) => login !== assignee),
  ];
  const needle = filter.trim().toLowerCase();
  const shown = needle === "" ? ordered : ordered.filter((login) => login.includes(needle));
  // The control that held the focus as the picker opened, read in its first render, before the
  // panel moves the focus into its box.
  const opener = useRef(
    document.activeElement instanceof HTMLElement ? document.activeElement : null
  );
  const pick = (login: string) => {
    opener.current?.focus();
    onClose();
    if (login !== waitingOn) onPick(login);
  };
  return (
    <AnchoredPanel
      anchorRef={anchorRef}
      className={`z-50 w-64 rounded-lg border p-1 shadow-lg outline-none ${tooltips ? `${card} ${borderDefault}` : ON_PAGE.frame}`}
      label={label}
      onDismiss={onClose}
      returnFocusRef={opener}
      role="dialog"
    >
      <input
        aria-label={label}
        data-control={CONTROL.peoplePicker}
        className={`mb-1 block min-h-9 w-full rounded-md border px-2.5 text-sm outline-none ${tooltips ? inputClasses(true) : ON_PAGE.field}`}
        onChange={(event) => setFilter(event.target.value)}
        onKeyDown={(event) => {
          const first = shown[0];
          if (event.key !== "Enter" || first === undefined) return;
          event.preventDefault();
          pick(first);
        }}
        placeholder={`${label}…`}
        value={filter}
      />
      {people.isPending ? (
        <p className={`px-2.5 py-2 text-sm ${tooltips ? textMutedOnSurface : ON_PAGE.loading}`}>
          Loading…
        </p>
      ) : people.isError ? (
        <p
          className={`px-2.5 py-2 text-sm ${tooltips ? dangerText : ON_PAGE.failure}`}
          role="alert"
        >
          Could not load the people list.
        </p>
      ) : (
        <ul className="max-h-64 overflow-auto">
          {shown.map((login) => (
            <li key={login}>
              <button
                className={`flex min-h-11 w-full items-center justify-between gap-3 rounded-md px-2.5 text-left text-sm outline-none sm:min-h-9 ${tooltips ? `${textSecondaryOnSurface} ${menuItemActiveBg}` : ON_PAGE.person}`}
                data-ask-hand-on-person={login}
                onClick={() => pick(login)}
                type="button"
              >
                <span
                  className={tooltips ? "min-w-0 truncate" : "min-w-0 [overflow-wrap:anywhere]"}
                >
                  {login}
                  {login === assignee ? (
                    <span className={tooltips ? textMutedOnSurface : ON_PAGE.qualifier}>
                      {" "}
                      · assignee
                    </span>
                  ) : null}
                </span>
                {login === waitingOn ? (
                  <span
                    aria-label="Asked of now"
                    className={`font-semibold ${tooltips ? linkText : ON_PAGE.tick}`}
                    role="img"
                  >
                    ✓
                  </span>
                ) : null}
              </button>
            </li>
          ))}
        </ul>
      )}
    </AnchoredPanel>
  );
}
