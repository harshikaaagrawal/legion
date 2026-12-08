import { type ReactNode, useEffect, useId, useRef } from "react";
import {
  menuItemActiveBg,
  menuItemRefusedText,
  menuRule,
  pageHairBorder,
  pageInkBorder,
  pagePaneBg,
  pagePaperBg,
  splitButtonLiveFrame,
  splitButtonRefusedAction,
  splitButtonRefusedFrame,
  splitButtonRefusedLive,
  splitButtonRule,
  splitButtonRuleRefused,
} from "../theme/classes";
import {
  borderDefault,
  card,
  kbdHint,
  pageInkFill,
  pageInkText,
  pageLineBorder,
  pageMutedText,
  primaryButtonBg,
  primaryButtonEnabledHoverBg,
  textSecondaryOnSurface,
} from "../theme/shell-classes";
import { AnchoredPanel } from "./AnchoredPanel";
import { CONTROL } from "./control-names";
import { ChevronIcon } from "./DisclosureToggle";
import { useTooltips } from "./tooltips";

/**
 * Each colour the split button draws inside `NoTooltips`, the new issue page's, by the role its
 * colour has on today's pages: live, the control is filled with the page's ink, as the page's one
 * filled control is, with a rule of the paper between its halves; while the action cannot be
 * pressed the control is the page's header control, its rule on the paper, the action in the
 * quiet grey and the chevron in the muted grey, the mark grey under the pointer. The menu is the
 * page's menu: its items in the ink, the mark grey under the pointer, a refused one in the quiet
 * grey, and each key in the muted grey on the pane.
 */
const ON_PAGE = {
  frame: `${pageLineBorder} ${pagePaperBg}`,
  item: `${pageInkText} not-refused:hover:bg-page-mark focus-visible:bg-page-mark refused:cursor-default refused:text-page-quiet`,
  key: `${pagePaneBg} ${pageMutedText}`,
  live: pageInkFill,
  liveFrame: pageInkBorder,
  menu: `${pageHairBorder} ${pagePaperBg}`,
  menuRule: "bg-page-line",
  refusedAction: "refused:cursor-not-allowed refused:text-page-quiet",
  refusedLive: `${pageMutedText} hover:bg-page-mark`,
  rule: "bg-page-paper/35",
  ruleRefused: "bg-page-line",
} as const;

/** One of the other actions a split button's menu lists: what it is called, the key that runs it
 *  with its host in hand, and why it cannot run now, which the item's tooltip says (inside
 *  `NoTooltips`, its description). */
export interface SplitButtonItem {
  id: string;
  label: string;
  hotkey: string;
  /** Why the item cannot run now; set, the item is refused and says this as its tooltip, or
   *  inside `NoTooltips` as its accessible description. */
  refused?: string;
  run: () => void;
}

/** Each half is 42 px inside the frame's 1 px border: the 44 px tap target. */
const HALF = "min-h-[42px]";
/** The open menu's items, in the page: the panel is portalled out of the control. */
const MENU_ITEMS = "[data-ask-menu] [role=menuitem]";
const menuItems = () => [...document.querySelectorAll<HTMLElement>(MENU_ITEMS)];

/**
 * One control for what a host does: its action and, on the same button, a chevron that opens
 * every other action of the host in one menu, each with its key. It is a split button: two halves
 * of one shape with a thin light rule between them. The ask card draws it
 * (`ask-body/useAskCardMenu.tsx`): its action is Answer, or Ask back while the reader asks a question back.
 * While the action cannot be pressed (`actionBusy`, `actionRefusal` or `actionHeld`) the control
 * is an outline with the action in the refused shade and the chevron live, since the menu's
 * actions do not wait on an answer; it fills once the action can be pressed. Following
 * `RefusableButton`, the action uses `aria-disabled` rather than `disabled` so it stays focusable:
 * a press while busy or held is swallowed, and a press while refused calls `onActionRefusedPress`.
 * While refused, `actionRefusal` describes the action via `actionRefusalShownBy` when the host
 * draws the reason on screen, or a visually hidden span otherwise; outside `NoTooltips` it is also
 * the action's `title` and the chevron's is "More actions", while inside `NoTooltips` neither
 * draws a `title` and a refused menu item says why as its description.
 *
 * The menu groups its items (`groups`, each drawn under a rule from the one before) and is
 * walked with the arrow keys; each item's own key runs it from the open menu as well.
 */
export function SplitButton({
  action,
  actionBusy,
  actionHeld = false,
  actionMark,
  actionRefusal = null,
  actionRefusalShownBy,
  groups,
  menuOpen,
  onActionRefusedPress,
  onMenuOpenChange,
  wordsMark,
}: {
  action: string;
  /** The label while a press is in flight, or while an upload holds it: `aria-disabled`, and a
   *  press that does nothing (`RefusableButton`'s `busy`). */
  actionBusy?: string;
  /** `aria-disabled`, with the focus and the button's own label kept: a press does not reach the
   *  form's submit, while a press of a refused action still calls `onActionRefusedPress`
   *  (`RefusableButton`'s `held`). */
  actionHeld?: boolean;
  /** Attributes the action button alone carries, beside `wordsMark`: the host's name for the
   *  press in the browser's timings (`data-dd-action-name`, `data-timing-submit`), which no menu
   *  item takes. */
  actionMark?: Readonly<Record<string, string>>;
  /** Why the action cannot be pressed, or null while it can (`RefusableButton`'s `refusal`). */
  actionRefusal?: string | null;
  /** The id of the line on screen that already says `actionRefusal` (`AskAnswerArea`). */
  actionRefusalShownBy?: string;
  groups: readonly (readonly SplitButtonItem[])[];
  menuOpen: boolean;
  /** Told of a press the action's refusal swallowed, for a host whose line reads nothing until
   *  then (`AskAnswerArea`). */
  onActionRefusedPress?: () => void;
  onMenuOpenChange: (open: boolean) => void;
  /** The mark of the words each of its controls holds, where its host divides its own words
   *  from an author's (the ask body's `marks.pageChrome`, `features/ask-body/ask-text.tsx`):
   *  set on the action, on its own hidden reason, and on each menu item's label and hidden
   *  reason, never on a box that holds two of them - an item with its key among them - so no
   *  two read as one run. */
  wordsMark?: Readonly<Record<string, string>>;
}): ReactNode {
  const tooltips = useTooltips();
  const reasonId = useId();
  const ownActionReasonId = useId();
  const groupRef = useRef<HTMLDivElement>(null);
  const chevronRef = useRef<HTMLButtonElement>(null);
  const shown = groups.filter((group) => group.length > 0);
  const close = () => onMenuOpenChange(false);
  const run = (item: SplitButtonItem) => {
    if (item.refused !== undefined) return;
    chevronRef.current?.focus();
    close();
    item.run();
  };
  // The panel focuses its first control as it opens; the menu moves that on to its first item
  // that can run, so Enter at once never presses a refused one.
  useEffect(() => {
    if (!menuOpen) return;
    menuItems()
      .find((item) => item.getAttribute("aria-disabled") !== "true")
      ?.focus();
  }, [menuOpen]);
  // Refused, busy or held, the action stays focusable (`aria-disabled`), says why it refuses,
  // and the control is drawn in its outline look while the chevron stays live.
  const isBusy = actionBusy !== undefined;
  const isRefused = actionRefusal !== null;
  const cannotPress = isBusy || isRefused || actionHeld;
  const actionReasonId = isRefused ? (actionRefusalShownBy ?? ownActionReasonId) : undefined;
  const frameLook = tooltips
    ? cannotPress
      ? splitButtonRefusedFrame
      : splitButtonLiveFrame
    : cannotPress
      ? ON_PAGE.frame
      : ON_PAGE.liveFrame;
  const actionLook = tooltips
    ? cannotPress
      ? splitButtonRefusedAction
      : `${primaryButtonBg} ${primaryButtonEnabledHoverBg}`
    : cannotPress
      ? ON_PAGE.refusedAction
      : ON_PAGE.live;
  const ruleLook = tooltips
    ? cannotPress
      ? splitButtonRuleRefused
      : splitButtonRule
    : cannotPress
      ? ON_PAGE.ruleRefused
      : ON_PAGE.rule;
  const chevronLook = tooltips
    ? cannotPress
      ? splitButtonRefusedLive
      : `${primaryButtonBg} ${primaryButtonEnabledHoverBg}`
    : cannotPress
      ? ON_PAGE.refusedLive
      : ON_PAGE.live;
  return (
    <div
      className={`relative inline-flex shrink-0 rounded-lg border shadow-xs ${frameLook}`}
      data-control={CONTROL.splitButton}
      ref={groupRef}
    >
      <button
        aria-describedby={actionReasonId}
        aria-disabled={cannotPress ? true : undefined}
        className={`${HALF} rounded-l-[7px] pr-3.5 pl-4 text-sm font-semibold ${actionLook}`}
        data-ask-action=""
        onClick={(event) => {
          close();
          if (isBusy) {
            event.preventDefault();
            return;
          }
          if (isRefused) {
            event.preventDefault();
            onActionRefusedPress?.();
            return;
          }
          if (actionHeld) {
            event.preventDefault();
          }
        }}
        title={tooltips ? (actionRefusal ?? undefined) : undefined}
        type="submit"
        {...wordsMark}
        {...actionMark}
      >
        {actionBusy ?? action}
      </button>
      {!isRefused || actionRefusalShownBy !== undefined ? null : (
        <span className="sr-only" id={ownActionReasonId} {...wordsMark}>
          {actionRefusal}
        </span>
      )}
      <span aria-hidden="true" className={`w-px self-stretch ${ruleLook}`} />
      <button
        aria-expanded={menuOpen}
        aria-haspopup="menu"
        aria-label="More actions"
        className={`${HALF} flex items-center rounded-r-[7px] px-2.5 ${chevronLook}`}
        data-ask-menu-button=""
        onClick={() => onMenuOpenChange(!menuOpen)}
        onKeyDown={(event) => {
          if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
          event.preventDefault();
          onMenuOpenChange(true);
        }}
        // A press here must not take the reader's selection of words, which Define reads.
        onMouseDown={(event) => event.preventDefault()}
        ref={chevronRef}
        title={tooltips ? "More actions" : undefined}
        type="button"
      >
        <ChevronIcon expanded={menuOpen} />
      </button>
      {menuOpen ? (
        <AnchoredPanel
          anchorRef={groupRef}
          className={`z-50 w-60 rounded-lg border p-1 shadow-lg outline-none ${tooltips ? `${card} ${borderDefault}` : ON_PAGE.menu}`}
          label="More actions"
          onDismiss={close}
          returnFocusRef={chevronRef}
          role="menu"
        >
          {/* biome-ignore lint/a11y/noStaticElementInteractions: the keys of the menu around it (the panel is its `role="menu"`): arrows walk its items and each item's key runs it; the items are its buttons */}
          <div
            data-ask-menu=""
            onKeyDown={(event) => {
              const list = menuItems();
              const at = event.target instanceof HTMLElement ? list.indexOf(event.target) : -1;
              if (event.key === "ArrowDown" || event.key === "ArrowUp") {
                event.preventDefault();
                const step = event.key === "ArrowDown" ? 1 : -1;
                list[(at + step + list.length) % list.length]?.focus();
                return;
              }
              if (event.key === "Home" || event.key === "End") {
                event.preventDefault();
                (event.key === "Home" ? list[0] : list.at(-1))?.focus();
                return;
              }
              if (event.key === "Tab") {
                event.preventDefault();
                chevronRef.current?.focus();
                close();
                return;
              }
              const item = shown.flat().find((one) => one.hotkey === event.key);
              if (item !== undefined && !event.metaKey && !event.ctrlKey && !event.altKey) {
                event.preventDefault();
                event.stopPropagation();
                run(item);
              }
            }}
          >
            {shown.map((group, index) => (
              <div key={group[0]?.id ?? index}>
                {index === 0 ? null : (
                  <div
                    aria-hidden="true"
                    className={`mx-1 my-1 h-px ${tooltips ? menuRule : ON_PAGE.menuRule}`}
                  />
                )}
                {group.map((item) => {
                  // Inside `NoTooltips` why a refused item cannot run is its description, said
                  // after its name, in place of its tooltip.
                  const described = !tooltips && item.refused !== undefined;
                  return (
                    <button
                      aria-describedby={described ? `${reasonId}-${item.id}` : undefined}
                      aria-disabled={item.refused !== undefined}
                      // The key is drawn beside the label and told to a screen reader as the
                      // item's shortcut, so the item's name is its label alone.
                      aria-keyshortcuts={item.hotkey === "Esc" ? "Escape" : item.hotkey}
                      aria-label={item.label}
                      className={`group flex min-h-11 w-full items-center justify-between gap-6 rounded-md px-2.5 text-left text-sm outline-none sm:min-h-9 ${tooltips ? `${textSecondaryOnSurface} ${menuItemActiveBg} ${menuItemRefusedText}` : ON_PAGE.item}`}
                      data-ask-menu-item={item.id}
                      key={item.id}
                      onClick={() => run(item)}
                      role="menuitem"
                      title={tooltips ? item.refused : undefined}
                      type="button"
                    >
                      <span {...wordsMark}>{item.label}</span>
                      <kbd
                        className={`min-w-5 rounded px-1.5 py-0.5 text-center font-mono text-xs font-medium group-aria-disabled:opacity-50 ${tooltips ? kbdHint : ON_PAGE.key}`}
                      >
                        {item.hotkey}
                      </kbd>
                      {described ? (
                        <span className="sr-only" id={`${reasonId}-${item.id}`} {...wordsMark}>
                          {item.refused}
                        </span>
                      ) : null}
                    </button>
                  );
                })}
              </div>
            ))}
          </div>
        </AnchoredPanel>
      ) : null}
    </div>
  );
}
