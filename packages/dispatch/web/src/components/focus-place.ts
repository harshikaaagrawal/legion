import { type FocusEvent, type SyntheticEvent, useLayoutEffect, useRef } from "react";

import { REQUEST_DEADLINE_MS } from "../api/client";
import { moveTheBox, placeInView } from "../features/doc/readers-place";
import { commitsOnBlur, PANEL_ATTRIBUTE, takesText } from "../features/shell/keymap";
import { focusOnDocument } from "../features/shell/roving";
import { SEND_DEADLINE_MS } from "../features/writes/keyed-write";
import { inputMethodKey } from "../hooks/inputMethodKey";
import { CONTROL } from "./control-names";
import { ROW_SELECTOR } from "./row-marker";

/**
 * The page's focus hand-offs: a component's own hand-off for a control a press takes out of it
 * (`useFocusPlace`), and the press that arms it (`armHandOff`). A row is `row-marker.ts`'s one
 * rule, `ROW_SELECTOR`. Every component that hands its focus off arms the hand-off with its own
 * press, at its root (`armOnPress`), and a loss is the reader's only while a press that armed it
 * is still live there (`causedByReader`, `pressOnRowMark`): on the lost control, inside any row
 * around it, or inside the dialog, panel or selection bar it was lost from. Some hand-offs work
 * from a record of their own instead, and ask none of this, among them ControlRow's chips
 * hand-off, which keeps the last click inside a chip's box or on **Clear filters**, whether or
 * not it took anything off (`ControlRow`'s `handOff`), until what was clicked has left the page,
 * and the Agents page's follow of a row the reader's own pin moved (`AgentsPage`'s
 * `focusAfterPin`), which keeps a pin made from the row holding the focus until the commit that
 * draws it. A hold on what answers the press keeps it live (`holdHandOff`) - a hold over a write
 * holds the press that write began under (`pressOfWrite`), never a later press of the reader's -
 * and so does its control's own hold, up to the write deadline and only until a hold on what
 * answers the press has begun: a control still held once that hold has ended says only that
 * there is nothing left to do. Where no hold on what answers the press begins - a step of
 * `StepButton` or `Pager` that leaves its control held with no page to go to - its control's own
 * hold keeps the press live up to the write deadline. A Tab that moves the focus inside the region
 * a press was made in, while that press's own write is out, leaves the press live, since the
 * region's later going is that press's own doing. Nothing armed, a loss is answered as the page
 * answered it before it had any hand-off: the focus stays on the body, and nothing scrolls. A loss
 * under a press on a row's mark is the selection bar's to land while its landing is owed
 * (`yieldMarkPressTo`), and no component's hand-off moves the focus then.
 *
 * A loss the reader caused lands on the control now at the lost control's place in the
 * component's container - one that moved there from the lost control's own row, card or toolbar,
 * and not one that only took its index in the Tab order (`atPlaceOf`) - or the nearest one before
 * it, else on the fallback the component names, else on the own stop the component names for that
 * container, else on the region's own stop. Where neither the container nor the fallback offers a
 * control, and the component names no stop, the hand-off walks back the same way over the
 * region its container was in (`walkBackInRegion`). A component's hand-off answers only for its
 * own controls: a focus in a dialog, a panel or a selection bar drawn inside its container is
 * that region's, and in a selection bar the bar's own hand-off answers a loss the reader caused
 * (`SelectionBar`). So is a focus lost in a list or a panel a control of the container opened
 * outside it, while that list or panel stays (`portalRegionOf`). Each walk back passes over every
 * control that takes typed text (`takesText`) and every control the reader cannot see now
 * (`inSightNow`). It lands a control with `land`, which scrolls a control partly in sight to its
 * nearest edge and one wholly in sight not at all, as it lands and again once the commit it
 * landed in is done. A region's own stop takes the focus with no scroll (`focusOwnStop`). A loss
 * of a control the reader had scrolled out of their sight, read against what the reader could see
 * while the press was armed - a scroll of the window or of a box around it took it out of sight
 * after a read had found it in sight, where a move of the page's own draw with no scroll is none -
 * scrolls nothing and focuses no control (`outOfSight`).
 */

/** The form controls: the focus reaches one only while it is not `disabled` (`FOCUSABLE`), and a
 *  row holds one as a control either way (`ROW_CONTROL`). */
const FORM_FIELDS = ["button", "textarea", "input", "select"];

/** A link, a disclosure's summary or a form control the page has not taken out of the Tab order:
 *  `tabindex="-1"` is a page's word that the keyboard does not stop there - a tab of a tab list
 *  other than the selected one, and a control of a row of the issue page's outline while that row
 *  holds no Tab stops (`tabStops`), since the keys move the focus between those rows. A hand-off
 *  that counted them would land where no key could have taken the reader: at 390 px in Chromium,
 *  "66 more rows below" on the outline drew its rows in its place, a hand-off landed on the first
 *  one's "more · 106 words", and that row, holding the focus, opened its body and drew its words
 *  whole. */
const IN_TAB_ORDER = ':not([tabindex="-1"])';

/** An element given a Tab stop of its own: any `tabindex` but -1. */
const TAB_STOP = `[tabindex]${IN_TAB_ORDER}`;

/** A disclosure's summary: the first `<summary>` of a `<details>`, which the keyboard reaches as
 *  it reaches a button, to open and close its disclosure. */
const SUMMARY = "details > summary:first-of-type";

/** What the keyboard focus can reach: a link, a disclosure's summary, a form control that is not
 *  `disabled`, each left in the Tab order (`IN_TAB_ORDER`), or anything given a Tab stop of its
 *  own. A control refused with `aria-disabled` is one, since it keeps its Tab stop. */
const FOCUSABLE = [
  `a[href]${IN_TAB_ORDER}`,
  `${SUMMARY}${IN_TAB_ORDER}`,
  ...FORM_FIELDS.map((tag) => `${tag}:not(:disabled)${IN_TAB_ORDER}`),
  TAB_STOP,
].join(", ");

/** The controls the focus can reach inside `container`, in order. One under a `hidden` ancestor -
 *  a composer kept mounted, out of sight, for a send it has out - takes no focus, so it is never
 *  where a dialog's trap starts or wraps, nor where a hand-off lands. */
export function focusableIn(container: Element): HTMLElement[] {
  return [...container.querySelectorAll<HTMLElement>(FOCUSABLE)].filter(
    (element) => element.closest("[hidden]") === null
  );
}

/** The first control the focus can reach inside `container` (`focusableIn`) that `accept` takes,
 *  else undefined. It stops at that control rather than listing every one, as a panel's least
 *  height reads only its first row (`AnchoredPanel`'s `leastHeight`). */
export function firstFocusableIn(
  container: Element,
  accept: (control: HTMLElement) => boolean
): HTMLElement | undefined {
  for (const element of container.querySelectorAll<HTMLElement>(FOCUSABLE)) {
    if (element.closest("[hidden]") === null && accept(element)) return element;
  }
  return undefined;
}

/** A ref that focuses its element once, as it enters the page: React calls a ref callback again
 *  only when the callback itself is a new one, so this single function never pulls the focus back
 *  on a later render, after the reader has moved it on (the issue title's editor). */
export function focusOnMount(element: HTMLElement | null): void {
  element?.focus();
}

/** Where a hand-off sends the focus a control took away with it, nearest first: the control now
 *  at `index` in `controls` where it stands at the lost control's place (`atPlace`), then each
 *  control before that place, walking back. `index` is the lost control's place among `controls`
 *  as they stand now: how many of them come before the point it left. A component's hand-off
 *  counts the place of a control taken away off the spot it went from, once it has gone
 *  (`placeLeft`), so however many controls went together, the walk starts where they were. */
function placesFrom(
  controls: readonly HTMLElement[],
  index: number,
  atPlace: (control: Element) => boolean
): HTMLElement[] {
  const before = controls.slice(0, Math.min(index, controls.length)).reverse();
  const at = controls[index];
  return at === undefined || !atPlace(at) ? before : [at, ...before];
}

/** Whether `element` stands in a row (`ROW_SELECTOR`) inside `within` other than `within` itself. */
function inRowWithin(element: Element, within: Element): boolean {
  const row = element.closest(ROW_SELECTOR);
  return row !== null && row !== within && within.contains(row);
}

/** The rule that tells whether a control now at a lost control's index in the order of `within`,
 *  its region or its container, stands at the lost control's place. Such a control moved into the
 *  place by the same change from inside the lost control's own row, card or toolbar, as Blocked on
 *  you moves into the place Mark all read leaves, and as a row's Expand drawn outside its card
 *  moves into the place the card's Answer leaves. `rows` are the rows the lost control stood in
 *  inside `within`, nearest first. Where it stood in one, the control must stand in one of them
 *  that is still in the page: rows nest, and an ask card in an Inbox row is the lost control's row
 *  as much as the `<li>` around it. Where it stood in none, the control must stand in no row of
 *  `within` either. A control that only takes the lost control's index in the Tab order, from
 *  another row or item, is at no place of its, so the walk goes back before the place and the lost
 *  control's own row or card comes first: a project List row's Start next, which the list read
 *  after its write takes away, hands the focus to a control of its own row, not to the control of
 *  another row that took its index. */
function atPlaceOf(rows: readonly Element[], within: Element): (control: Element) => boolean {
  if (rows.length === 0) return (control) => !inRowWithin(control, within);
  const own = rows.filter((row) => row.isConnected && within.contains(row));
  return (control) => own.some((row) => row.contains(control));
}

/** `element`'s place among the controls the focus can reach in `container` (`focusableIn`'s
 *  order): how many of them come before it in the page, counted up to it and no further.
 *  `counted` says whether the element is one of them. One that is not - disabled, hidden, or
 *  given no Tab stop of its own - is placed where the control after it is counted. */
function placeIn(container: Element, element: Element): { index: number; counted: boolean } {
  let index = 0;
  for (const control of container.querySelectorAll(FOCUSABLE)) {
    if (control.closest("[hidden]") !== null) continue;
    if (control === element) return { counted: true, index };
    if (!(control.compareDocumentPosition(element) & Node.DOCUMENT_POSITION_FOLLOWING)) break;
    index += 1;
  }
  return { counted: false, index };
}

/** Where the keyboard focus sat: the element, the container it is counted in, its place among
 *  that container's focusable controls, and where it stood in that container (`spotsOf`), which
 *  also say the rows it stood in there (`rowsIn`): the place and the spots are read as it takes
 *  the focus and again after each commit while it holds it. The same is read of the region the
 *  container is in (`around`). */
interface Place {
  /** Where the element stood in the region its container is in (`RegionPlace`), else null where
   *  no region holds it. */
  readonly around: RegionPlace | null;
  readonly container: Element;
  readonly element: Element;
  index: number;
  /** The region of its own a portal's element stands in (`portalRegionOf`), else null: for a
   *  control of the container itself, and for a portal's element in no such region. */
  readonly portal: Element | null;
  spots: readonly Spot[];
}

/** Where a component's focused control stood in the region its container is in
 *  (`handOffRegionAround`): the region, the control's place among the controls the focus can
 *  reach there (`placeIn`), and where it stood in it (`spotsOf`). Read as the control takes the
 *  focus, since a container that went has no ancestors left to say its region, and again after
 *  each commit while it holds the focus, for the hand-off's own walk back over the region
 *  (`walkBackInRegion`) and for the region whose own stop takes the focus once that container
 *  has gone (`handOffRegionOf`). */
interface RegionPlace {
  index: number;
  readonly region: HTMLElement;
  spots: readonly Spot[];
}

/** Where `element`, a control of `container`, stands in the region `container` is in
 *  (`RegionPlace`); null where no region holds the element. */
function regionPlaceOf(container: Element, element: Element): RegionPlace | null {
  const region = handOffRegionAround(container);
  if (region === null || !region.contains(element)) return null;
  return { index: placeIn(region, element).index, region, spots: spotsOf(element, region) };
}

/** The walk back a component's hand-off makes over the region its container was in where its
 *  container offers no control: among the controls the region draws that are its own
 *  (`drawnIn`), from the place `element` left there (`placeLeft`), to the control now at that
 *  place where it moved there from the element's own row, or from no row where the element stood
 *  in none (`atPlaceOf`), else to the nearest one before it, passing over every control that
 *  takes typed text (`walkBack`) and every control the reader cannot see now (`inSightNow`), and
 *  landed with `land`. Where none of them takes the focus, the region's own stop takes it with
 *  no scroll (`focusOwnStop`). A region no longer in the page and drawn (`present`) moves
 *  nothing. */
function walkBackInRegion(element: Element, around: RegionPlace): void {
  const { region, spots } = around;
  if (!present(region)) return;
  const drawn = drawnIn(region);
  const back = walkBack(
    drawn,
    placeLeft({ ...around, element }, region, drawn),
    atPlaceOf(rowsIn(spots), region)
  );
  if (!landFirstInSight(back)) focusOwnStop(region);
}

/**
 * Keeps the keyboard focus off the page's body when a press takes away the element holding it
 * while the component around it stays - a page control that removes itself, a menu's trigger
 * that goes once its value is picked. The focus goes to the control now at that element's place
 * in its container where that control moved there from the element's own row, or from no row
 * where the element stood in none (`atPlaceOf`), else to the nearest one before that place,
 * passing over every control that takes typed text (`walkBack`): the reader never chose such a
 * field, and their next key would be typed into it. Where no other control stands there, the
 * focus goes to what `fallback` names for that container, told the element's place among the
 * container's controls as well (`Place`'s `index`): a table row's fallback is the row itself, a
 * row that has left the page names none, and a group's heading line that has left the table names
 * the control at that place in the heading line now at its place (`DataTable`). A fallback that
 * takes typed text, as a search box does, is passed over by the same rule, so it names no control.
 *
 * The hand-off keeps a sight rule as well. It passes over each of those controls, the fallback
 * included, that the reader cannot see now (`inSightNow`), and lands the first one in sight that
 * takes the focus with `land`. A control partly in sight is scrolled to its nearest edge, the
 * least distance that shows it whole, as it lands and again once the commit is done: a layout
 * effect after this one in that commit can scroll the page back under it, as the Inbox list's
 * `ViewportAnchor` does. A control wholly in sight scrolls nothing. The browser's own scroll of a
 * focused control would pull the page back to one out of sight: the Delivery page's **clear brush
 * window**, with the Window control scrolled out above the window, scrolled the page 46 to 147 px
 * back to that control. Where no control in sight takes the focus, the focus goes with no scroll
 * to the own stop (`focusOwnStop`) that `stopOf` names for the container, where it names one in
 * the page and drawn (`present`) - the table's own, for a heading line that has left it
 * (`DataTable`) - else to the own stop of the region the container is in (`handOffRegionOf`): the
 * dialog or panel holding it, else the shell's main content. A container that has left the page
 * has no ancestors left to say its region, so for one it is the region noted as the element took
 * the focus (`Place`'s `around`): the search bar's dialog a slot of its control row stood in, not
 * the page's main content behind it. Where that region is not in the page and drawn, nothing
 * moves. Where neither the walk nor `fallback` names any control, and `stopOf` names no stop -
 * the container gone, as the project List's head goes with the table when a column filter's pick
 * sends the List to read its issues, or holding none the focus can reach, as the Agents page's
 * header with its select-all disabled - the hand-off walks back over the region the container was
 * in as the element took the focus, from the place the element left there (`walkBackInRegion`).
 *
 * The component puts the handler this returns on its root as `onFocus`, which every focus inside
 * it bubbles to, from a portal too, since React bubbles through its own tree. `containerOf` names
 * the container a focused element is counted in, or null for one outside every container, whose
 * going moves nothing. A focus in a dialog, a panel or a selection bar drawn inside the container
 * (`inRegionWithin`) is no focus on a control of the component either, so its going moves nothing
 * here, and the hand-off never walks out of that region to the component's controls; in a
 * selection bar, the bar's own hand-off (`SelectionBar`) answers a loss the reader caused. An
 * element React bubbled up from a portal is no control of the container, so it is counted at the
 * place of the one counted before it there, in that one's spots, and not at all without one: a
 * nested panel's input is counted where the trigger that opened that panel is. A loss inside a
 * region of its own that such an element stands in (`portalRegionOf`) - the list a `MultiSelect`
 * among the container's controls opens - is that region's to answer while the region stays in the
 * page and drawn: the hand-off moves nothing then, and keeps the place, so the focus the region
 * hands on, as the list hands a focused option its pick takes away to its own text box, is
 * counted where the control that opened the region is. A loss that takes the region away with it
 * is the container's, and the walk starts at that control's place.
 *
 * The place is counted again once the element has gone, off the spot it went from in the
 * container (`placeLeft`): its place counted while it stood there takes in every control before
 * it that went with it - a link taken away with the button after it, in the one parent the
 * press takes away - and the walk would start at the control after them. Where no spot of it went
 * from a parent still in the container, the place counted while it stood there is used.
 *
 * The check runs after every commit of the component, so after the one that took the element
 * away, and moves the focus only when the element has left the page and the focus is on the
 * body. An element still in the page that no longer holds the focus is one the reader moved off,
 * so it is forgotten, and its going later moves nothing. Nor does the going of an element the
 * reader had scrolled out of their sight (`outOfSight`), read from the armed press's record: a
 * live update taking a control out of a row drawn beyond the view, or Mark all read going while
 * the reader is scrolled away, pulls neither a list nor the page back to the control at its
 * place. An element the page's own draw moved out of sight with no scroll of the window or of a
 * box around it is not one the reader scrolled away (`readSight`), so its going is handed on to a
 * control in sight, else to the own stop. Nor does a going the reader did not cause
 * (`causedByReader`): a loss is the reader's only while a press that armed the hand-off is live
 * (`armHandOff`), which is why the component puts `armOnPress` on the same root as this handler,
 * and any other loss leaves the focus on the body with no scroll. Nor does a loss under a press on
 * a row's mark while the selection bar's own landing is owed (`yieldMarkPressTo`): that landing
 * puts the mark at the place in the focus.
 * Such a loss is held back, not dropped: each later commit of the component reads it again while
 * the press that armed it is live (`causedByReader`), so where the bar owes nothing by then and
 * the focus is still on the body, the hand-off answers it as it answers any loss. The press's end
 * ends that wait: a frame and a task after its arm where nothing holds it (`armHandOff`), and
 * never later than its bound (`ACTION_BOUND_MS`), so a loss held back never waits longer.
 */
export function useFocusPlace(
  containerOf: (element: Element) => Element | null,
  fallback: (container: Element, index: number) => HTMLElement | null,
  stopOf?: (container: Element) => HTMLElement | null
): (event: FocusEvent) => void {
  const place = useRef<Place | null>(null);
  useLayoutEffect(() => {
    const held = place.current;
    if (held === null) return;
    if (held.element === document.activeElement) {
      // Read again from the page this commit left, so a control drawn or taken away before it
      // moves its place with it. A portal's element keeps the place it was handed.
      if (held.container.contains(held.element)) {
        const { counted, index } = placeIn(held.container, held.element);
        if (counted) held.index = index;
        held.spots = spotsOf(held.element, held.container);
        const { around } = held;
        if (around?.region.contains(held.element)) {
          around.index = placeIn(around.region, held.element).index;
          around.spots = spotsOf(held.element, around.region);
        }
      }
      return;
    }
    // Lost inside a list or a panel a control of the container opened outside it, which stays:
    // the list's to hand on, as `MultiSelect` does in an effect of this commit or a later one. The
    // place is kept for the focus the list hands on (`portalRegionOf`).
    if (held.portal !== null && !held.element.isConnected && present(held.portal)) return;
    place.current = null;
    if (held.element.isConnected || !focusOnDocument() || outOfSight(held.element)) return;
    if (!causedByReader(held.element)) return;
    // The selection bar's landing is owed: the loss is held back for it, and read again at the
    // next commit, until the press ends (above).
    if (armed?.yieldsTo?.() === true) {
      place.current = held;
      return;
    }
    let walked: HTMLElement[] = [];
    if (held.container.isConnected) {
      const controls = focusableIn(held.container);
      walked = walkBack(
        controls,
        placeLeft(held, held.container, controls),
        atPlaceOf(rowsIn(held.spots), held.container)
      );
    }
    const fallbackControl = fallback(held.container, held.index);
    const candidates =
      fallbackControl === null || takesText(fallbackControl)
        ? walked
        : [...walked, fallbackControl];
    const named = stopOf?.(held.container) ?? null;
    const stop = named !== null && present(named) ? named : null;
    if (candidates.length === 0 && stop === null) {
      if (held.around !== null) walkBackInRegion(held.element, held.around);
      return;
    }
    if (landFirstInSight(candidates)) return;
    const region = stop ?? handOffRegionOf(held);
    if (region !== null) focusOwnStop(region);
  });
  return (event) => {
    const element = event.target;
    const container = containerOf(element);
    if (container === null || inRegionWithin(container, element)) {
      place.current = null;
      return;
    }
    const before = place.current;
    const carried = before?.container === container ? before : null;
    if (!container.contains(element)) {
      // A portal's element: at the place of the control counted before it, or nowhere.
      place.current =
        carried === null
          ? null
          : { ...carried, element, portal: portalRegionOf(container, element) };
      return;
    }
    const { counted, index } = placeIn(container, element);
    place.current = {
      around: regionPlaceOf(container, element),
      container,
      element,
      index: counted ? index : (carried?.index ?? -1),
      portal: null,
      spots: spotsOf(element, container),
    };
  };
}

/** An element of role `dialog`, modal or not - the search bar, the Inbox drawer, every `useDialog`
 *  dialog, the panel a `PanelTrigger` opens, a popover such as `ContextRing`'s - or any other
 *  panel an `AnchoredPanel` draws, which carries the keymap's `PANEL_ATTRIBUTE`: a `MultiSelect`
 *  list's, which has no role of its own. Each is a region of its own, and a press inside it is a
 *  press in it (`PRESS_REGION`). */
const DIALOG = `[role="dialog"], [${PANEL_ATTRIBUTE}]`;

/** Every row around `element` by `row-marker.ts`'s one rule (`ROW_SELECTOR`), itself included,
 *  nearest first: rows nest, as an ask card's `<article>` in an Inbox row's `<li>`, and a loss
 *  is read against each of them (`pressPlaces`). */
function rowsAround(element: Element): Element[] {
  const rows: Element[] = [];
  for (
    let row = element.closest(ROW_SELECTOR);
    row !== null;
    row = row.parentElement?.closest(ROW_SELECTOR) ?? null
  ) {
    rows.push(row);
  }
  return rows;
}

/** The one checkbox a row draws for its mark (the project List's `Select <key>`, the Inbox's
 *  mark): the reader empties a selection from a row by it, from the bar itself otherwise. */
const MARK = 'input[type="checkbox"]';

/** Whether `element` is a row's mark: the one checkbox a row draws (`MARK`), inside a row by
 *  `row-marker.ts`'s one rule (`ROW_SELECTOR`). A press on one is read apart (`pressOnRowMark`),
 *  and the selection bar arms the hand-off for one (`SelectionBar`). */
export function isRowMark(element: Element): boolean {
  return element.matches(MARK) && element.closest(ROW_SELECTOR) !== null;
}

/** The rows each drawn selection bar's host holds in its selection, by the bar's element: the
 *  elements of the marked rows the page draws now - a row of the list by `row-marker.ts`'s one rule
 *  (`ROW_SELECTOR`), and an element the list names as its row with no row marker on it
 *  (`armHandOff`'s `rows`) while its row is marked. Read from the host's own selection, never from
 *  a checkbox drawn in a row: an element can draw a checkbox that is no mark (a question's own
 *  options, in the Inbox's reading view), and a row can be marked with no checkbox drawn in it
 *  (that reading view). Each bar registers its host's reading for its element while it is drawn
 *  (`registerBarSelection`, `SelectionBar`), and a press armed at that element reads it there. */
const barSelections = new WeakMap<Element, () => readonly Element[]>();

/** Registers `marked`, the rows the host of the selection bar `bar` holds in its selection
 *  (`barSelections`), for `bar`'s element. Answers what takes it away again; that does nothing
 *  once another reading has been registered for the same element. */
export function registerBarSelection(bar: Element, marked: () => readonly Element[]): () => void {
  barSelections.set(bar, marked);
  return () => {
    if (barSelections.get(bar) === marked) barSelections.delete(bar);
  };
}

/** The list the selection bar `bar` stands over: the nearest element around the bar that holds
 *  one of `marked`, the rows its host holds in its selection (`barSelections`), else null. A page
 *  draws its bar beside the list whose rows it marks: the Inbox in the element that holds its list
 *  column, the project List inside its section. */
function markedListAround(bar: Element, marked: readonly Element[]): Element | null {
  for (let around = bar.parentElement; around !== null; around = around.parentElement) {
    for (const row of marked) {
      if (around.contains(row)) return around;
    }
  }
  return null;
}

/** The selection bar, by the name its component draws on it (`SelectionBar`). */
const SELECTION_BAR = `[data-control="${CONTROL.selectionBar}"]`;

/** The regions of their own a focus can sit in: a dialog or a panel (`DIALOG`), or the selection
 *  bar. A press that empties a selection could land in one and still be the reader's own, and a
 *  focus in one drawn inside a component's container is that region's (`inRegionWithin`). */
const PRESS_REGION = `${DIALOG}, ${SELECTION_BAR}`;

/** Whether the page draws `element`: under no `hidden` ancestor, and given a box. */
function rendered(element: Element): boolean {
  return element.closest("[hidden]") === null && element.getClientRects().length > 0;
}

/** The controls the focus can reach in `region` that the page draws and that are the region's
 *  own - none of a dialog or a panel inside it (`DIALOG`) - since a loss is answered inside the
 *  region it was lost in. A hand-off's walk back over a region counts places among these and
 *  lands only on these (`walkBackInRegion`), so a control drawn at one width alone - `md:hidden`,
 *  say - neither holds a place nor is handed a focus it cannot show. */
function drawnIn(region: Element): HTMLElement[] {
  return focusableIn(region).filter(
    (control) => (control.closest(DIALOG) ?? region) === region && rendered(control)
  );
}

/** Whether `region` is still a place the focus can be answered in: in the page and drawn. A
 *  dialog kept mounted under `hidden` - the phone thread holding a reply - has gone as much as
 *  one taken away. */
function present(region: Element): boolean {
  return region.isConnected && rendered(region);
}

/** The region a component's container is in: the dialog or panel holding `container`
 *  (`DIALOG`), else the shell's main content - the `main` element around `container`, else the
 *  page's - else null. */
function handOffRegionAround(container: Element): HTMLElement | null {
  const region =
    container.closest(DIALOG) ?? container.closest("main") ?? document.querySelector("main");
  return region instanceof HTMLElement ? region : null;
}

/** The region whose own stop takes the focus where a component's hand-off finds no control in
 *  sight to land on (`useFocusPlace`), while that region is in the page and drawn (`present`),
 *  else null: the one `held`'s container is in (`handOffRegionAround`), and for a container that
 *  has left the page the one noted as the element took the focus (`around`). The region around a
 *  container that has gone is read off nothing: it has no `closest` dialog or `main` of its own,
 *  and the page's main content would take the focus out of the dialog it stood in. */
function handOffRegionOf({ around, container }: Place): HTMLElement | null {
  const region = container.isConnected ? handOffRegionAround(container) : (around?.region ?? null);
  return region !== null && present(region) ? region : null;
}

/** Whether `element` sits in a region of its own (`PRESS_REGION`) that `container` holds and is
 *  not: a dialog, a panel or a selection bar a page draws inside a component's container, as the
 *  Delivery page draws its Session groups dialog in its control row's slot. Such a focus is the
 *  region's, so a component's hand-off notes it nowhere (`useFocusPlace`). A region around
 *  `container`, as the search bar's dialog is around its control row, is none of these. */
function inRegionWithin(container: Element, element: Element): boolean {
  const region = element.closest(PRESS_REGION);
  return region !== null && region !== container && container.contains(region);
}

/** The region of its own (`DIALOG`) that `element`, a portal's element React bubbled up to a
 *  component's container from outside it, stands in, where that region is not around
 *  `container`: the list a `MultiSelect` among the container's controls opens, or the panel a
 *  `PanelTrigger` among them opens, each drawn on the page's body; else null. A loss inside it is
 *  the region's to answer while the region stays (`useFocusPlace`). */
function portalRegionOf(container: Element, element: Element): Element | null {
  const region = element.closest(DIALOG);
  return region !== null && !region.contains(container) ? region : null;
}

/** How many of `controls` come before `node` in the page. */
function countBefore(controls: readonly Element[], node: Node): number {
  let index = 0;
  for (const control of controls) {
    if (
      control === node ||
      !(control.compareDocumentPosition(node) & Node.DOCUMENT_POSITION_FOLLOWING)
    ) {
      break;
    }
    index += 1;
  }
  return index;
}

/** Whether the keyboard focus is lost: on the body, or still on an element that has left the
 *  page. Chromium, Firefox and WebKit, as Playwright runs them, name the body at once when the
 *  focused element or a parent of it is removed (measured: read at once, in a microtask, a task and
 *  a frame); an element hidden or disabled under the focus stays named until the task after the
 *  next frame. The element that has left the page is checked as well, so an engine that names it
 *  until its focus fixup is read the same way. A list (`MultiSelect`), as it closes over its own
 *  text box and after a press on one of its rows, and the Inbox's hand-off of a focus its reading
 *  column's question took with it (`Inbox.tsx`) ask it. A component's hand-off (`useFocusPlace`),
 *  ControlRow's chips hand-off and the selection bar's (`SelectionBar`), among others, ask
 *  `focusOnDocument()` instead, the body alone, which agrees with this after a removal, since
 *  every engine names the body at once then (measured above). */
export function focusLost(): boolean {
  const focused = document.activeElement;
  return focused === null || focused === document.body || !focused.isConnected;
}

/** Focuses `element` with no scroll of the engine's own and runs the caller's scroll once it
 *  holds the focus. A later layout effect can undo that scroll: the Inbox's `ViewportAnchor`
 *  puts the row it holds back where the commit found it. Run the scroll rule again after the
 *  commit, while the element still holds the focus. The engine's own focus scroll can centre
 *  a cut control or scroll a frame later; neither gets to move this landing. */
function land(element: HTMLElement, show: () => void): boolean {
  if (!focusNoScroll(element)) return false;
  show();
  queueMicrotask(() => {
    if (document.activeElement === element) show();
  });
  return true;
}

/** Shows a generic component hand-off at its nearest edge. A control wholly in sight scrolls
 *  nothing, as does one wholly out of sight when the hand-off only shows cut controls. Both axes
 *  go through a call that records the page's own move: down, it is placed as the browser's own
 *  `scrollIntoView({ block: "nearest" })` places it (`placeInView`); across, each box around it
 *  and then the window scrolls the least that shows it whole (`scrollAcross`, by `moveTheBox`). */
function showWhole(element: HTMLElement, clips: Map<Element, boolean>, onlyCut: boolean): void {
  const boxes = clippingBoxes(element, clips);
  const sight = sightOf(boxes);
  const drawn = boxOf(element);
  if (liesWithin(drawn, sight) || (onlyCut && !meets(drawn, sight))) return;
  placeInView(element, { block: "nearest" });
  for (const box of [...boxes, null]) {
    scrollAcross(box, boxOf(element), box === null ? viewport() : scrollportOf(box));
  }
}

/** Lands the first of `candidates`, in their order, that the reader can see now (`inSightNow`)
 *  and that takes the focus (`land`): a component's hand-off lands so (`useFocusPlace`,
 *  `walkBackInRegion`). Answers whether one took it. */
export function landFirstInSight(candidates: readonly HTMLElement[]): boolean {
  // One read of each box's style for the whole hand-off (`clippingBoxes`).
  const clips = new Map<Element, boolean>();
  return candidates.some(
    (candidate) =>
      inSightNow(candidate, clips) && land(candidate, () => showWhole(candidate, clips, true))
  );
}

/** Lands a component's named control and shows it at its nearest edge even if it starts
 *  wholly out of sight. ControlRow's chips use this after the Inbox's `ViewportAnchor` has put
 *  the control row back where the commit found it. */
export function landWhole(element: HTMLElement): boolean {
  const clips = new Map<Element, boolean>();
  return land(element, () => showWhole(element, clips, false));
}

/** Scrolls every clipping box around `element` and the window the least distance that shows
 *  `element` whole, below `head` if given. A box that must scroll brings `element` into its room
 *  (`roomIn`), clear of the box's own scroll padding as well as of the head; a control that
 *  already lies whole in a box's sight moves nothing there, even inside that padding. The window's
 *  scroll padding is not read: the root's bottom padding keeps what the browser scrolls into view
 *  clear of the review sheet below 1280 px, and a landing scrolls the window by the cut alone.
 *  `over`, if given, is an element fixed over the window that no box holds, as the selection bar
 *  stands under the header below `sm`: the window shows `element` whole below its bottom edge as
 *  below a head no box holds, below the lower of the two, and a box's own sight does not read it.
 *  `foot`, if given, is its mirror at the bottom edge, as the selection bar stands at the foot of
 *  the screen (`SelectionBar`'s `barAtFoot`): the window, and each box whose scrollport the bar
 *  stands over - the Inbox's list column from 1280 px - shows `element` whole above the bar's top
 *  edge (`aboveFoot`), so a mark partly under the bar is scrolled wholly above it. A bar that
 *  stands beside `element` rather than under it, below a box's scrollport, or with no box covers
 *  nothing there.
 *  When `origin` is given, its box moves to `origin.top` where `element` lies whole in sight
 *  there, else to the closest position to it that brings `element` into the room, rather than
 *  anchoring to an approximate virtual jump. */
export function scrollToNearest(
  element: Element,
  head: Element | null = null,
  origin?: { readonly box: HTMLElement; readonly top: number },
  over: Element | null = null,
  foot: Element | null = null
): void {
  const boxes = clippingBoxes(element);
  const headBox = head === null ? undefined : boxes.find((box) => box.contains(head));
  for (const box of boxes) {
    const drawn = boxOf(element);
    const sight = aboveFoot(
      belowHead(scrollportOf(box), box === headBox ? head : null),
      foot,
      drawn
    );
    const from = box === origin?.box ? origin.top - box.scrollTop : 0;
    scrollNearestIn(box, drawn, sight, from, roomIn(box, sight));
  }
  const drawn = boxOf(element);
  scrollNearestIn(
    null,
    drawn,
    aboveFoot(
      belowHead(belowHead(viewport(), headBox === undefined ? head : null), over),
      foot,
      drawn
    )
  );
}

/** Lands the selection bar's target at its nearest visible edge, inside the room of each box
 *  that must scroll and by the cut alone in the window, below `over` and above `foot` there if
 *  given (`scrollToNearest`). The table can supply the scroll position before it had to draw a
 *  virtual row: show the measured checkbox at the closest position to that starting point, not
 *  to the draw's jump. */
export function landNearest(
  element: HTMLElement,
  head: Element | null = null,
  origin?: { readonly box: HTMLElement; readonly top: number },
  over: Element | null = null,
  foot: Element | null = null
): boolean {
  let firstOrigin = origin;
  return land(element, () => {
    scrollToNearest(element, head, firstOrigin, over, foot);
    firstOrigin = undefined;
  });
}

/** Scrolls `scroller` - the window where null - only on the axes where the target needs to move.
 *  A target that lies whole in `sight` once scrolled by `from` moves by `from` alone, so one
 *  already whole in sight is not moved where `from` is 0; any other moves the least distance from
 *  `from` that brings it into `room`, the part of `sight` clear of a box's own scroll padding
 *  (`roomIn`), which is all of it for the window. Both axes move in the one call that records the
 *  page's own move (`moveTheBox`), across by the least distance that shows the target whole in
 *  `sight` (`acrossBy`). */
function scrollNearestIn(
  scroller: HTMLElement | null,
  drawn: Edges,
  sight: Edges,
  from = 0,
  room = sight
): void {
  // Whole in `sight` once scrolled by `from`, with `nearestDelta`'s rounding.
  const fits =
    Math.ceil(drawn.bottom - sight.bottom) <= from && from <= Math.floor(drawn.top - sight.top);
  const top = fits ? from : nearestDelta(drawn.top, drawn.bottom, room.top, room.bottom, from);
  moveTheBox(scroller, top, acrossBy(drawn, sight));
}

/** Scrolls `scroller` - the window where null - the least distance across that shows `drawn`
 *  whole in `sight`, and not at all where it stands whole across, through the call that records
 *  the page's own move (`moveTheBox`). */
function scrollAcross(scroller: HTMLElement | null, drawn: Edges, sight: Edges): void {
  moveTheBox(scroller, 0, acrossBy(drawn, sight));
}

/** The least distance across that shows `drawn` whole in `sight`, and 0 where it stands whole
 *  across. */
function acrossBy(drawn: Edges, sight: Edges): number {
  return nearestDelta(drawn.left, drawn.right, sight.left, sight.right);
}

/** The closest scroll delta to `from` that fits the target between the two visible edges.
 *  Round toward the edge where needed so an engine rounding scroll offsets cannot leave a cut.
 *  If the target spans both edges and cannot fit, leave it where it is. */
function nearestDelta(start: number, end: number, low: number, high: number, from = 0): number {
  const min = Math.ceil(end - high);
  const max = Math.floor(start - low);
  if (min <= max) return Math.max(min, Math.min(from, max));
  if (start < low && end > high) return 0;
  return Math.abs(from - min) <= Math.abs(from - max) ? min : max;
}

/** A box's edges, in pixels from the viewport's top left corner. */
interface Edges {
  readonly bottom: number;
  readonly left: number;
  readonly right: number;
  readonly top: number;
}

/** The box of `element`, where it stands now. */
function boxOf(element: Element): Edges {
  const { bottom, left, right, top } = element.getBoundingClientRect();
  return { bottom, left, right, top };
}

/** The window's visible edges, without space reserved for a sheet by CSS scroll padding. */
function viewport(): Edges {
  return { bottom: window.innerHeight, left: 0, right: window.innerWidth, top: 0 };
}

/** The inside of a clipping box's border and scrollbars, in window coordinates. */
function scrollportOf(box: Element): Edges {
  const drawn = boxOf(box);
  const top = drawn.top + box.clientTop;
  const left = drawn.left + box.clientLeft;
  // Without client dimensions, use the measured bounds (happy-dom's layout stubs).
  return {
    bottom: box.clientHeight ? top + box.clientHeight : drawn.bottom,
    left,
    right: box.clientWidth ? left + box.clientWidth : drawn.right,
    top,
  };
}

/** The part of `edges` below `head`: a list's sticky head, or an element fixed over the window
 *  (`scrollToNearest`'s `over`). */
function belowHead(edges: Edges, head: Element | null): Edges {
  return head === null
    ? edges
    : { ...edges, top: Math.max(edges.top, head.getBoundingClientRect().bottom) };
}

/** The part of `edges` above `foot`, an element fixed over the bottom edge of the window
 *  (`scrollToNearest`'s `foot`), where it stands under `drawn`: where its box meets `drawn`'s
 *  columns and its top edge stands inside `edges`. A foot with no box, one beside `drawn`, and one
 *  wholly below or above `edges` take nothing off them. */
function aboveFoot(edges: Edges, foot: Element | null, drawn: Edges): Edges {
  if (foot === null) return edges;
  const cover = foot.getBoundingClientRect();
  const under =
    cover.height > 0 &&
    cover.left < drawn.right &&
    cover.right > drawn.left &&
    cover.top > edges.top &&
    cover.top < edges.bottom;
  return under ? { ...edges, bottom: cover.top } : edges;
}

/** The room a landing scrolls a control into in `box`, a clipping box, where `sight` is what the
 *  box shows below its sticky head (`belowHead`): below the larger of the head's bottom and the
 *  box's computed `scroll-padding-top`, and above the smaller of the sight's bottom and the box's
 *  bottom less its computed `scroll-padding-bottom`, each padding measured in from its edge of the
 *  box's scrollport. This is the one read of a scroll padding in this file, and it reads boxes
 *  only: the window's is never read (`scrollToNearest`). The browser's own focus scroll in a box
 *  keeps the same room. The project List's box keeps 64 px at its top (`DataTable`), its head
 *  about 50, and in WebKit a landing flush under the head let the engine scroll the box again by
 *  itself, with no call of the page's, until the checkbox stood below the 64 px or the box could
 *  scroll no further. A padding of `auto`, the value of a box that sets none, keeps nothing, and
 *  a percentage is of the scrollport's height. */
function roomIn(box: Element, sight: Edges): Edges {
  const port = scrollportOf(box);
  const padding = (value: string): number => {
    const size = Number.parseFloat(value);
    if (!Number.isFinite(size)) return 0;
    return value.endsWith("%") ? (size * (port.bottom - port.top)) / 100 : size;
  };
  const { scrollPaddingBottom, scrollPaddingTop } = getComputedStyle(box);
  return {
    ...sight,
    bottom: Math.min(sight.bottom, port.bottom - padding(scrollPaddingBottom)),
    top: Math.max(sight.top, port.top + padding(scrollPaddingTop)),
  };
}

/** What is in the reader's sight through the boxes around an element that can hide it. */
function sightOf(boxes: Iterable<Element>, edgesOf = boxOf): Edges {
  let { bottom, left, right, top } = viewport();
  for (const box of boxes) {
    const edges = edgesOf(box);
    top = Math.max(top, edges.top);
    left = Math.max(left, edges.left);
    bottom = Math.min(bottom, edges.bottom);
    right = Math.min(right, edges.right);
  }
  return { bottom, left, right, top };
}

/** A point in the visible part of a selection mark, or null if its edge only touches the view
 *  or it is entirely outside it. The sticky head clips the mark even though it is not one of
 *  the mark's ancestors, and so does `foot`, a bar fixed over the bottom edge where it stands
 *  under the mark (`scrollToNearest`'s `foot`): the part under it is no part the reader sees. */
export function visibleMarkPoint(
  mark: HTMLElement,
  clips: Map<Element, boolean>,
  head: Element | null,
  foot: Element | null = null
): { x: number; y: number } | null {
  const drawn = boxOf(mark);
  const sight = aboveFoot(
    belowHead(sightOf(clippingBoxes(mark, clips), scrollportOf), head),
    foot,
    drawn
  );
  const left = Math.max(drawn.left, sight.left);
  const right = Math.min(drawn.right, sight.right);
  const top = Math.max(drawn.top, sight.top);
  const bottom = Math.min(drawn.bottom, sight.bottom);
  if (left < right && top < bottom) return { x: (left + right) / 2, y: (top + bottom) / 2 };
  // happy-dom's unmeasured mark is a point, not a laid-out rectangle.
  if (drawn.top === drawn.bottom && drawn.left === drawn.right && liesWithin(drawn, sight)) {
    return { x: drawn.left, y: drawn.top };
  }
  return null;
}

/** Whether `drawn` meets `sight`: a box whose edge only touches the edge of what is in sight
 *  counts as meeting it. */
function meets(drawn: Edges, sight: Edges): boolean {
  return (
    drawn.bottom >= sight.top &&
    drawn.top <= sight.bottom &&
    drawn.right >= sight.left &&
    drawn.left <= sight.right
  );
}

/** Whether `drawn` lies wholly within `sight`. */
function liesWithin(drawn: Edges, sight: Edges): boolean {
  return (
    drawn.top >= sight.top &&
    drawn.bottom <= sight.bottom &&
    drawn.left >= sight.left &&
    drawn.right <= sight.right
  );
}

/** Whether any part of `element` is in the reader's sight: its box meets the viewport and every
 *  box in `boxes`, the boxes around it that can hide it (`Sight`). An element whose edge only
 *  touches the edge of what is in sight counts as in sight. */
function inSight(element: Element, boxes: Iterable<Element>): boolean {
  return meets(boxOf(element), sightOf(boxes));
}

/** The overflow values that clip what overflows a box. */
export const CLIPPING_OVERFLOW: Record<string, true> = {
  auto: true,
  clip: true,
  hidden: true,
  scroll: true,
};

/** The boxes around `element` that clip what overflows them, nearest first: every ancestor whose
 *  overflow clips (`CLIPPING_OVERFLOW`), short of the body and the root, whose overflow is the
 *  viewport's. `clips` keeps whether each ancestor read clips, so a walk that measures many
 *  controls of one list reads each box's style once. */
function clippingBoxes(element: Element, clips?: Map<Element, boolean>): HTMLElement[] {
  return clippingBoxesFrom(element.parentElement, clips);
}

/** The boxes that clip what overflows them from `nearest` outward, `nearest` itself included
 *  (`clippingBoxes`). */
function clippingBoxesFrom(
  nearest: HTMLElement | null,
  clips?: Map<Element, boolean>
): HTMLElement[] {
  const boxes: HTMLElement[] = [];
  for (
    let box = nearest;
    box !== null && box !== document.body && box !== document.documentElement;
    box = box.parentElement
  ) {
    let clipping = clips?.get(box);
    if (clipping === undefined) {
      const { overflowX, overflowY } = getComputedStyle(box);
      clipping = CLIPPING_OVERFLOW[overflowX] === true || CLIPPING_OVERFLOW[overflowY] === true;
      clips?.set(box, clipping);
    }
    if (clipping) boxes.push(box);
  }
  return boxes;
}

/** Where `box`, the box of what `inside` holds - a selection's words, under the node that holds
 *  them all - stands in the reader's sight now: `box` itself while any of it meets the viewport
 *  and every box that clips what `inside` holds, `inside` included where it is an element
 *  (`clippingBoxesFrom`), else null once the reader can see none of it. A box whose edge only
 *  touches the edge of what is in sight counts as in sight. Define's answer follows its words by
 *  it, and closes once they are out of sight (`DefinePopover`). */
export function boxInSight(box: DOMRect, inside: Node): DOMRect | null {
  const nearest = inside instanceof HTMLElement ? inside : inside.parentElement;
  return meets(box, sightOf(clippingBoxesFrom(nearest))) ? box : null;
}

/** The element the focus was last noted on while a press is armed, and whether the reader has
 *  scrolled it out of their sight: read at every animation frame while the press is armed
 *  (`armPress`), against every box around it that clips it, which `boxes` keeps, while it is in
 *  the page and drawn. A hand-off reads it when it answers a loss of that element, which may have
 *  gone by then, so it holds what the last read before that saw (`outOfSight`). */
interface Sight {
  readonly boxes: readonly Element[];
  readonly element: HTMLElement;
  /** The scroll positions of the window and of each box in `boxes`, each as left then top - the
   *  window's `scrollX` and `scrollY`, then each box's `scrollLeft` and `scrollTop` - as of the
   *  last read that found the element in sight, the read at the focus included (`readSight`);
   *  null until a read has found it in sight. */
  scrolls: number[] | null;
  /** Whether the last read found the element not scrolled out of the reader's sight. */
  seen: boolean;
}

/** Saves the scroll positions of the window and of each of `watched`'s boxes now in its `scrolls`
 *  (`Sight`): what a scroll moves and the page's own draw of its content does not. The array is
 *  made at the first save and written in place at each save after it, since a read runs at every
 *  animation frame while a press is armed (`readSight`). */
function saveScrolls(watched: Sight): void {
  const scrolls: number[] = watched.scrolls ?? [];
  scrolls[0] = window.scrollX;
  // Not the reader's place: a snapshot the next read compares to tell that a scroll moved.
  scrolls[1] = window.scrollY;
  let at = 2;
  for (const box of watched.boxes) {
    scrolls[at] = box.scrollLeft;
    scrolls[at + 1] = box.scrollTop;
    at += 2;
  }
  watched.scrolls = scrolls;
}

/** Whether the window and each of `boxes` stand now at the scroll positions `scrolls` saved
 *  (`saveScrolls`), read in the order it saved them and no further than the first that differs. */
function stillAt(scrolls: readonly number[], boxes: readonly Element[]): boolean {
  // Not the reader's place: the offsets `saveScrolls` kept, compared to tell that a scroll moved.
  if (window.scrollX !== scrolls[0] || window.scrollY !== scrolls[1]) return false;
  let at = 2;
  for (const box of boxes) {
    if (box.scrollLeft !== scrolls[at] || box.scrollTop !== scrolls[at + 1]) return false;
    at += 2;
  }
  return true;
}

/** Reads again whether the reader has scrolled `watched`'s element out of their sight, against
 *  the boxes it keeps. One out of sight now is scrolled out of the reader's sight only where a
 *  scroll took it out: a read since it took the focus has found it in sight, and the window's
 *  scroll position, or that of a box in `boxes`, differs from what it was at the last read that
 *  found it in sight (`scrolls`). Until a read has found it in sight no scroll took it from
 *  them. A control focused below the fold is one the engine is still to scroll into view -
 *  WebKit does so a frame after the focus - and a scroll the page makes first can leave it there.
 *  A move caused by the page's own draw, without a scroll, does not count as the reader
 *  scrolling a control out of sight. Merging epics, for example, can move a focused heading
 *  control below the list's visible area without changing any scroll position. */
function readSight(watched: Sight): void {
  if (inSight(watched.element, watched.boxes)) {
    saveScrolls(watched);
    watched.seen = true;
    return;
  }
  watched.seen = watched.scrolls === null || stillAt(watched.scrolls, watched.boxes);
}

/** Whether the reader had scrolled `element` out of their sight, as the armed press last read it
 *  (`ArmedPress`'s `sight`): a scroll of the window or of a box that clips it took it out of
 *  sight after a read had found it in sight (`readSight`), and an element the page's own draw
 *  moved out of sight with no scroll is not one. False for an element it has not noted, and with
 *  nothing armed. The two component hand-offs (`useFocusPlace`, `SelectionBar`) ask it before
 *  they move the focus, so neither pulls a list or the page back to a place the reader scrolled
 *  away from. A read at the loss would be wrong, since an element that has left the page has the
 *  viewport's top-left corner for its box, which counts as in sight. */
export function outOfSight(element: Element): boolean {
  const watched = armed?.sight ?? null;
  return watched?.element === element && !watched.seen;
}

/** Whether the reader had scrolled the element the armed press last noted the focus on out of
 *  their sight, by the same rule as `outOfSight`, as the press last read it (`ArmedPress`'s
 *  `sight`), whatever element that is: false with nothing armed or nothing noted. The selection
 *  bar asks it as it goes after a press on a control outside it that its press holds took the
 *  focus from it (`repeatTookFocusFrom`): the element that press focused can have left the page,
 *  and the focus with it, before the bar can read its own going (`SelectionBar`). */
export function focusedOutOfSight(): boolean {
  const watched = armed?.sight ?? null;
  return watched !== null && !watched.seen;
}

/** A control that cannot be pressed now: held while its write is out (`aria-disabled`,
 *  `held-press.ts`), or disabled, itself or through the fieldset around it. */
const HELD = '[aria-disabled="true"], :disabled';

/** Whether `event` is a press of the reader's: what arms a component's hand-off at its root
 *  (`armOnPress`), and what ends an armed press (`armHandOff`). A pointer press is one, and so is
 *  any key on a control that takes no typed text - Enter, Space, Escape, the arrows, a page key.
 *  In a field that takes typed text (`takesText`) a character typed is none, whatever it is
 *  typed with, and only a key that acts on the page rather than on the text is one: Escape, Tab,
 *  Enter in a single-line `<input>`, which commits it, as the issue title's editor does, and a
 *  key held with Ctrl, Meta or Alt that types no character (`typesCharacter`), a shortcut such as
 *  Ctrl+Enter or Meta+Enter that sends. A character or editing key there - a printable key, one
 *  held with AltGr or Option, Space, Backspace, Delete, the arrows, Home and End, Enter in a
 *  `<textarea>` or a content-editable element, which inserts a line - only edits the field. A
 *  `change` or an `input` is one on every control but a field whose value is typed text alone
 *  (`commitsOnBlur`), where a `change` is the field's commit on blur, which Chromium fires as an
 *  update takes the focused field away, and an `input` is typing: elsewhere each comes at the
 *  reader's pick, which Playwright and assistive tech make without a key or a pointer. Firefox
 *  fires `input` alone as the digit that completes a date is typed, and a value set without keys
 *  fires `input` and then a `change` the page may already have taken the control away from at that
 *  `input`. Why a walk-back passes over a date or time box all the same is `takesText`'s. An
 *  input method's key (`inputMethodKey`) is none anywhere: a key pressed in a composition, or the
 *  Enter or Escape that ends one, which Safari sends after the composition's end with keyCode 229,
 *  commits or cancels what the reader was composing and acts on nothing of the page's. */
function isPress(event: Event): event is Event & { readonly target: Element } {
  const { target } = event;
  if (!(target instanceof Element)) return false;
  if (event.type === "change" || event.type === "input") return !commitsOnBlur(target);
  if (!(event instanceof KeyboardEvent)) return true;
  if (inputMethodKey(event)) return false;
  if (!takesText(target)) return true;
  const { key } = event;
  return (
    key === "Escape" ||
    key === "Tab" ||
    (key === "Enter" && target instanceof HTMLInputElement) ||
    ((event.ctrlKey || event.metaKey || event.altKey) && !typesCharacter(event))
  );
}

/** Whether `event`, a key held with Ctrl, Meta or Alt, types a character all the same. It does
 *  while AltGr is held (`AltGraph`), which Windows reports as Ctrl and Alt together and Linux on
 *  its own, as a German layout types `@` with AltGr and Q; and while Alt is held without Ctrl or
 *  Meta on a key that is one character, as macOS's Option types `@`, `[`, `{` or `|`. */
function typesCharacter(event: KeyboardEvent): boolean {
  return (
    event.getModifierState("AltGraph") ||
    (event.altKey && !event.ctrlKey && !event.metaKey && event.key.length === 1)
  );
}

/** The control `element` is held through while it is in the page: the nearest of itself and the
 *  elements around it that cannot be pressed now (`HELD`) - the button a span or an icon of it is
 *  drawn in - else null. */
function heldControl(element: Element): Element | null {
  return element.isConnected ? element.closest(HELD) : null;
}

/** Whether `element` is in the page and cannot be pressed now (`HELD`). */
function isHeld(element: Element): boolean {
  return heldControl(element) !== null;
}

/** The longest an armed press's action keeps it live, counted from the arm (`armHandOff`) and
 *  again from each write its action begins where the action says so (`actionWriteBegins`): the
 *  app's write deadline (`SEND_DEADLINE_MS`), the longest its control's hold keeps it live, and
 *  then the request deadline (`REQUEST_DEADLINE_MS`), which bounds the hold through the re-read
 *  that answers the write (`useReadBound`). It is the longest one write that lands within its
 *  deadline, and then its re-read, can take, and it bounds every hold over the press the same
 *  way. So an action of several writes, as the List's Start next, keeps its press live while it
 *  writes and ends it that long after the last write it began, and a single write longer than
 *  that ends it there. */
const ACTION_BOUND_MS = SEND_DEADLINE_MS + REQUEST_DEADLINE_MS;

/** The keys that only modify another key: one pressed alone acts on nothing, so it leaves an
 *  armed press armed (`armHandOff`), and the selection bar's hand-off owes its landing through it
 *  (`SelectionBar`'s `useLastMarkedPlace`). */
export const LONE_MODIFIERS: Readonly<Record<string, true>> = {
  Alt: true,
  Control: true,
  Meta: true,
  Shift: true,
};

/** The press that armed the component hand-offs (`armHandOff`): what tells a loss the reader
 *  caused from one an update made under them (`causedByReader`, `pressOnRowMark`), and what the
 *  reader could see of the focused element while it was armed (`outOfSight`). */
interface ArmedPress {
  /** Adds `root` to the roots the press was armed at (`roots`), and, where no root already added
   *  holds it in the page, the controls held in it now (`HELD`) to those held before the press
   *  (`holds`): the same press heard at a component's root inside another's is armed at both. A
   *  selection bar's root comes with `rows`, the elements its list names as rows that are no rows
   *  by their markup (`armHandOff`), read with the list it stands over. */
  readonly addRoot: (root: Element, rows?: () => readonly Element[]) => void;
  /** Whether `pressed` is empty space inside a selection bar root this press was armed at while
   *  its write is out (landing on no control in `ROW_CONTROL` inside the bar): clicking empty
   *  space in the bar's line focuses that box and acts on no control, so it keeps the bar's held
   *  press live rather than ending or replacing it with an unheld one. */
  readonly blankInBar: (pressed: Element) => boolean;
  /** The control the press landed on: the nearest of the element it landed on and the elements
   *  around it that a row holds as a control by markup (`ROW_CONTROL`) - the button a span or an
   *  icon of it is drawn in - else that element. */
  readonly control: Element;
  /** Ends the press now: its timers, its watch, its listeners and its frame loop stop. */
  readonly end: () => void;
  /** Begins a hold on what answers the press (`holdHandOff`): it keeps the press live until the
   *  function it answers runs, and running that again does nothing. Once the press has ended it
   *  holds nothing. */
  readonly hold: () => () => void;
  /** Whether `pressed` is, or is inside, a control the press holds now by a hold that began after
   *  it (`HELD`): its own control, held where it was not as the press was made, or a control in a
   *  root it was armed at that was not held when the press first read a root around it
   *  (`addRoot`) - the Inbox bar's Snooze selected asks, held while the snooze its pick in the
   *  open list sent is out - or, for a press armed at a selection bar, a control in a marked row
   *  of the list the bar stands over that was not held as the bar's root was read
   *  (`markedListAround`): a marked Inbox card's own Snooze, which the bar's Snooze holds while
   *  its write is out. A row is marked where the bar's host holds it in its selection
   *  (`barSelections`). A row the bar's list names that is no row by its markup counts as such a
   *  row while its host holds it: the Snooze in the head of the Inbox's reading view,
   *  which the bar's Snooze holds over the row the view shows. A press there takes nothing but the
   *  hold, and leaves this press the cause (`armHandOff`). It needs neither the press's control
   *  nor the list it was made in still in the page: the pick takes both away. */
  readonly holds: (pressed: Element) => boolean;
  /** The focused element and the dialog, panel or selection bar around it (`PRESS_REGION`), read
   *  at the arm and at every focus while the press is armed, which `pressRegionOf` reads for an
   *  element that has left the page. */
  note: { readonly element: Element; readonly region: Element | null } | null;
  /** The roots the press was armed at (`armOnPress`): the root of each component that hands its
   *  focus off whose React tree the press bubbled through. A press in a portal - a pick in a list
   *  a control of the component opened, which the page draws outside it - is a press inside that
   *  component all the same, as React reads it, so a place that holds one of these holds the
   *  press (`causedByReader`): the bulk Snooze picked in the Inbox bar's list is a press in the
   *  bar, whose going after the write lands is the reader's. */
  readonly roots: ReadonlySet<Element>;
  /** What the reader can see of the focused element (`Sight`), read at the arm and at every
   *  animation frame while the press is armed, while that element is in the page and drawn; null
   *  while no element has held the focus since the arm. */
  sight: Sight | null;
  /** The element that held the focus when the reader's first press on a control the press holds
   *  outside its own control (`holds`) came, or when the focus first moved onto such a control:
   *  a click or a tap on a marked row's held Start next while the selection bar's Take out of
   *  epic has its writes out. Null where the focus was then on the body or on an element that has
   *  left the page, and while no such press or move has come. A later press of that kind keeps
   *  it, as the second click of a double click does. A move of the focus onto any other element
   *  forgets it, save the move the pointer's press itself makes (`onFocus`): onto the pressed
   *  control, or onto an element around it where the control takes no focus from a pointer, as a
   *  button takes none in WebKit. A press that drops the focus onto the body fires no `focusin`,
   *  and keeps it. */
  takenFrom: Element | null;
  /** Counts the press's action bound (`ACTION_BOUND_MS`) from now, as its action begins another
   *  write (`actionWriteBegins`); nothing once the bound has passed or the press has ended. */
  readonly wrote: () => void;
  /** For a press on a row's mark, what says whether the selection bar's own landing is owed
   *  (`yieldMarkPressTo`), else null: a component's hand-off holds a loss under the press back
   *  for that landing while it says so, and reads it again at each commit until the press ends. */
  yieldsTo: (() => boolean) | null;
}

/** The armed press while one is (`armHandOff`), else null. */
let armed: ArmedPress | null = null;

/**
 * Arms the component hand-offs for the reader's press on `pressed`: a loss counts as the reader's
 * only while a press that armed them is live, and with nothing armed a loss is answered as the
 * page answered it before it had any hand-off, on the body with nothing scrolled
 * (`causedByReader`). A component calls it at its own root through `armOnPress`, which hands it
 * that root (`root`); the selection bar also arms it for a press on a row's mark
 * (`SelectionBar`), with no root. A selection bar's root hands it `rows` as well: the elements the
 * list it stands over names as its rows where their markup makes them none (`SelectionBar`'s
 * `rows`, the Inbox's reading view for the row it shows), read at the arm with that list.
 *
 * The press records the control it landed on (`ArmedPress`'s `control`), the root of the
 * component it was armed at (`roots`) with the controls already held in it, the region it was
 * made in (`madeIn`: the dialog, panel or selection bar around that control, `PRESS_REGION`, else
 * the main element holding it, else none), whether that control was already held (`heldBefore`),
 * and the focused element with the region around it (`note`). A second press while one is armed
 * ends the one before it, save two, which add only the root they are armed at. A press on the
 * armed control again - a checkbox's `click` and then its `change`, or the same click heard at a
 * component's root inside another's - restarts nothing. Nor does a press on a control the armed
 * press holds now by a hold that began after it, or on anything inside that control (`holds`):
 * its own control, a control of a root it was armed at that was not held as it was armed, or,
 * for a press armed at a selection bar, such a control in a marked row of the list the bar stands
 * over (`markedListAround`) or in a marked row of the `rows` it was handed, which counts for
 * nothing else. A double click or a repeated Enter on a held control takes the press without a
 * write, so the first press stays the cause, with its bounds as they were: a second Enter on the
 * Inbox bar's Snooze selected asks, held while the snooze picked in its list is out, though that
 * pick took the list's text box it was made in away, a double click on a marked Inbox card's own
 * Snooze, which that snooze holds too, and a press on the Snooze in the head of the Inbox's
 * reading view, which the bar's Snooze holds over the row the view shows. A
 * press on a control held before the arm is the reader's next act, and arms anew, and so is any
 * other press in that list: another row's own Dismiss, a row's link, a control in a marked row
 * the bar's action does not hold. A press on a control the armed press holds outside its own
 * control notes where it took the focus from (`takenFrom`), which the selection bar reads as it
 * goes (`repeatTookFocusFrom`). A press on a row's mark takes what says whether the selection
 * bar's own landing is owed (`yieldMarkPressTo`), and while it is, a component's hand-off leaves
 * a loss under that press to the bar's landing (`useFocusPlace`).
 *
 * The press is live from the arm until a frame and a task after the last of what keeps it live
 * ends (`afterComponents`), so the commit that draws its answer and the effects after it are
 * still its own. A press that holds nothing ends a frame and a task after the arm. A hold on what
 * answers it (`holdHandOff`), begun while it is live, keeps it live until the hold ends, and one
 * begun once it has ended keeps nothing live. Its control held by a hold that began after the arm
 * keeps it live too, up to the app's write deadline (`SEND_DEADLINE_MS`) from the arm, and only
 * until a hold on what answers it has begun: once every such hold has ended its action is
 * answered, and a control still held after that - the project List's Move, which its own press
 * leaves with no epic to move to - says only that there is nothing to do, which keeps no press
 * live. The control's hold is watched rather than polled, with a watch on the page's
 * `aria-disabled`, `disabled` and children, so the control going, its fieldset enabled again or
 * its write refused ends that hold. Nothing pulls the focus back to a control a refused write lets
 * go. At `ACTION_BOUND_MS` from the arm, or from the last write its action began where the action
 * says so (`actionWriteBegins`), the press stops counting whatever is still on and ends a frame
 * and a task later.
 *
 * The reader's next act disarms it, read by listeners on the document installed only while a
 * press is armed: a pointer press anywhere outside the armed control, the controls it holds
 * (`holds`), and empty space inside a selection bar root it was armed at while its write is out
 * (`blankInBar`, where a click focuses the bar's line and acts on no control, so the bar's later
 * going still hands the focus on as from the bar, while a press on another control in the bar or
 * anywhere outside it still ends it), and any key that is a press of theirs (`isPress`) and no
 * modifier pressed alone, other than a key on one of those. Tab, with Shift or without, moves the
 * focus off that control to another, so it disarms the press as well, save while the press's write
 * is out - a hold on
 * what answers it on, or its control held as above - where it waits for the focus to land
 * (`focusin`, or the Tab's own `keyup`): a landing inside the region the press was made in keeps
 * it live, since that region's later going is the press's own doing, as the project List's
 * selection bar goes once the writes of its Take out of epic land and the list read after them
 * settles, and a landing anywhere else disarms it. Escape arms nothing at a component's root
 * (`armOnPress`): a control it takes away is the reader leaving it. The selection bar alone arms
 * on it (`SelectionBar`), whose hand-off counts Escape from a control inside it as the reader's.
 *
 * While armed, the press reads at every animation frame what the reader can see of the focused
 * element (`readSight`): one out of sight counts as scrolled away only once a read has found it in
 * sight and the window's scroll position, or that of a box that clips it, has moved since the last
 * read that did. An element never yet in sight is not counted as scrolled away, since WebKit
 * scrolls a focused control into view a frame after the focus, and neither is one the page's own
 * draw moved out of sight with no scroll. The read stops while that element is not in the page
 * and drawn, so what the last read before it went saw stands, and the loop stops with the press.
 */
export function armHandOff(
  pressed: Element,
  root?: Element,
  rows?: () => readonly Element[]
): void {
  const control = pressed.closest(ROW_CONTROL) ?? pressed;
  const before = armed;
  if (
    before !== null &&
    (before.control === control || before.holds(pressed) || before.blankInBar(pressed))
  ) {
    if (root !== undefined) before.addRoot(root, rows);
    return;
  }
  before?.end();
  armed = armPress(control, root, rows);
}

/** The React handler a component that hands its focus off puts on its root, the one that carries
 *  its `useFocusPlace` handler, as `onClickCapture`, `onChangeCapture` and `onKeyDownCapture`
 *  (`ARM_ON_PRESS`): it arms the hand-off for the element a press landed on (`armHandOff`), at
 *  that root, before the press's own handler runs. A pick fires `change`, and Enter and Space on
 *  a button fire `click`; a `change` that is no press - the `input` React reports as a text
 *  field's change, at every character typed - arms nothing (`isPress`). A key arms where it is a
 *  press of a control that acts at the key itself rather than at a `click`: Enter on any element,
 *  as a list's text box picks its active row at Enter's `keydown` (`MultiSelect`), and Space on
 *  one that takes no typed text (`takesText`), where it presses rather than types; any other key
 *  arms nothing, and Escape none either, since a control it takes away is the reader leaving it.
 *  An input method's key (`inputMethodKey`) arms nothing, Enter included: the Enter that ends a
 *  composition, which Safari sends after its end with keyCode 229, commits what the reader was
 *  composing into the text box and presses nothing (`isPress`). So a keyboard reader arms what a
 *  pointer reader arms. It makes nothing interactive. A selection bar's root hands it the rows its
 *  list names (`rows`, `armHandOff`); every other root arms with none. */
export function armOnPress(event: SyntheticEvent, rows?: () => readonly Element[]): void {
  const pressed = event.nativeEvent;
  if (pressed instanceof KeyboardEvent) {
    const { key, target } = pressed;
    if (!(target instanceof Element) || inputMethodKey(pressed)) return;
    if (key === "Enter" || (key === " " && !takesText(target))) {
      armHandOff(target, event.currentTarget, rows);
    }
    return;
  }
  if (isPress(pressed)) armHandOff(pressed.target, event.currentTarget, rows);
}

/** What a component that hands its focus off spreads onto its root, the one that carries its
 *  `useFocusPlace` handler: `armOnPress` as `onChangeCapture`, `onClickCapture` and
 *  `onKeyDownCapture`, so no root arms for one kind of press and not another. */
export const ARM_ON_PRESS = {
  onChangeCapture: armOnPress,
  onClickCapture: armOnPress,
  onKeyDownCapture: armOnPress,
} as const;

/** The key a write's handle on its press holds that press under (`WritePress`): no other module
 *  can name it, so no caller reads the press through the handle. */
const pressOfHandle = Symbol("press of a write");

/** A handle on the press a write began under (`WritePress`): it holds the press weakly, so the
 *  context a write keeps through its whole run - a keyed write's, handed from its `onMutate` to
 *  its `onSuccess` - never keeps a finished press, and the page it read, alive. A press that is
 *  not over is never collected: the listeners it puts on the document hold it until it ends. */
interface PressHandle {
  readonly [pressOfHandle]: WeakRef<ArmedPress>;
}

/** The handle of each press a write has begun under (`pressOfWrite`), so the same press always
 *  gives the same handle, and a caller tells two writes' presses apart by their handles. */
const handleOfPress = new WeakMap<ArmedPress, PressHandle>();

/** The press a write began under, as every hold over that write takes it (`holdHandOff`): a
 *  handle on the press armed as the write began (`pressOfWrite`), which shows nothing of the
 *  press and holds it weakly (`PressHandle`), else null. */
export type WritePress = PressHandle | null;

/** The press `handle` stands for, else null: null for no handle, and for one whose press has
 *  been collected, which had ended. */
function pressOf(handle: WritePress): ArmedPress | null {
  return handle?.[pressOfHandle].deref() ?? null;
}

/** The press a write that begins now begins under: the armed press (`armHandOff`), else null.
 *  Every hold over that write takes this press (`holdHandOff`), however late it begins - through
 *  the re-read after the write's answer (`useReadBound`), or until the update that carries the
 *  write is drawn (`useHoldUntilDrawn`) - and never the press armed by then: the reader may have
 *  pressed again while the write was out, and that later press is no doing of this write's. A
 *  keyed write reads it in its `onMutate`, which TanStack calls in the `mutate` the reader's press
 *  makes, and is handed it back in its `onSuccess` (`useKeyedWrite`). */
export function pressOfWrite(): WritePress {
  if (armed === null) return null;
  let handle = handleOfPress.get(armed);
  if (handle === undefined) {
    handle = { [pressOfHandle]: new WeakRef(armed) };
    handleOfPress.set(armed, handle);
  }
  return handle;
}

/** Begins a hold on what answers the write `press` began (`pressOfWrite`), or, with no `press`
 *  given, on what answers the press armed now, for a hold that begins as its write does. Begun
 *  while that press is live, it keeps the press live until the function it answers runs, up to
 *  `ACTION_BOUND_MS` from the arm or from the last write its action began
 *  (`actionWriteBegins`), and from its start the press's control's own hold counts no longer. A
 *  hold of a press that has ended, or of none, does nothing: a later press of the reader's is
 *  never kept live by an earlier write's hold. Every hold on what answers a write begins one: the
 *  control held while the write is out and through the commit after its answer
 *  (`useHeldThroughAnswer`), begun in the commit that draws the write; through the re-read that
 *  draws what the write changed (`useReadBound`) and until the update that carries the write is
 *  drawn (`useHoldUntilDrawn`), each begun as the write's answer comes, of the press the write
 *  began under; and through the whole run of a project List action (`issues-table-actions.ts`'s
 *  `perform`). So the row or the form that what answers the write takes away is still the
 *  press's doing (`causedByReader`). A refusal answers a press as a write does: a project List
 *  action refused with no write begins one and ends it at once with the refusal
 *  (`issues-table-actions.ts`'s `moveTo`), so the press's control, which its press leaves held
 *  with nothing to do, keeps it live no longer. Answers what ends the hold; ending it again does
 *  nothing. */
export function holdHandOff(press?: WritePress): () => void {
  const held = press === undefined ? armed : pressOf(press);
  return held === null ? () => undefined : held.hold();
}

/** Counts the bound of `press` (`ACTION_BOUND_MS`) from now, as the action that holds it
 *  (`holdHandOff`) begins another write: the project List's actions say so before each write
 *  they send, of the press the action began under (`issues-table-actions.ts`'s `perform`). So a
 *  press stays live while its action writes - Start next writes one step at a time, each step a
 *  write and its re-read within the bound - and ends `ACTION_BOUND_MS` after the last write its
 *  action began. No other write of the page moves it. A press that has ended, or whose bound has
 *  passed, is left as it is: a single write longer than the bound still ends the press there. */
export function actionWriteBegins(press: WritePress): void {
  pressOf(press)?.wrote();
}

/** A new record of what the reader can see of `element` (`Sight`), read now (`readSight`) against
 *  every box around it that clips it (`clippingBoxes`): seen, and with the scroll positions of the
 *  window and of those boxes now where any of it is in sight now, else with none. */
function sightOfFocused(element: HTMLElement): Sight {
  const sight: Sight = { boxes: clippingBoxes(element), element, scrolls: null, seen: true };
  readSight(sight);
  return sight;
}

/** Arms a press on `control`, armed at `root` where a component's root armed it, with the `rows`
 *  a selection bar's root names (`armHandOff`): starts its timers, its watch, its listeners and
 *  its frame loop, and answers it. */
function armPress(
  control: Element,
  root: Element | undefined,
  rows: (() => readonly Element[]) | undefined
): ArmedPress {
  /** Whether `control` was already held (`HELD`) as the press was made: that hold took the press
   *  without a write, so it keeps the press armed no longer than a press on a control held by
   *  nothing. */
  const heldBefore = isHeld(control);
  const madeIn = control.closest(PRESS_REGION) ?? control.closest("main");
  const roots = new Set<Element>();
  /** The controls of `roots` already held as each root was added (`addRoot`): their holds began
   *  before the press, so a press on one is the reader's next act (`holds`). A root that a root
   *  already added holds in the page adds none: within the press that armed both, the outer
   *  root's read already took what is held in it, and a root first heard after the arm - the
   *  project List's table body, reached by a press on its Start next that the selection bar's
   *  Take out of epic holds - would count a control held since the arm as held before it. A
   *  portal's root first heard after the arm, which no root added holds in the page, still adds
   *  the controls held in it as it is heard. */
  const heldAtArm = new Set<Element>();
  /** The list the selection bar the press was armed at stands over (`markedListAround`), else
   *  null, the rows that bar's list names that are no rows by their markup (`namedRows`, from
   *  `armHandOff`'s `rows`), and the controls held in either as the bar's root was added
   *  (`heldInList`): a control in a marked row of that list, or in a marked named row, that a hold
   *  begun after that holds is the press's own (`holds`), as a control of a root is. A row is
   *  marked where the bar's host holds it in its selection (`barSelections`, read as the bar's root
   *  is added and again at each read of `holds`); a bar no host registered marks none. The Inbox's
   *  cards draw each ask's own Snooze in the list beside the bar, not in it, and the bar's Snooze
   *  holds the marked cards' Snoozes while its write is out, as it holds the Snooze in the head of
   *  the reading view, which carries no row marker, over the row the view shows. The list and the
   *  named rows count for that alone and are no roots: a press on anything else in them is the
   *  reader's next act, and no place in them holds the press (`pressMadeIn`). */
  let markedList: Element | null = null;
  let namedRows: readonly Element[] = [];
  let markedRows: () => readonly Element[] = () => [];
  const heldInList = new Set<Element>();
  const addRoot = (added: Element, rowsOfBar?: () => readonly Element[]) => {
    if (roots.has(added)) return;
    let covered = false;
    for (const each of roots) covered ||= each.contains(added);
    roots.add(added);
    if (!covered) for (const held of added.querySelectorAll(HELD)) heldAtArm.add(held);
    if (markedList !== null || !added.matches(SELECTION_BAR)) return;
    markedRows = barSelections.get(added) ?? markedRows;
    markedList = markedListAround(added, markedRows());
    namedRows = rowsOfBar?.() ?? [];
    for (const list of [markedList, ...namedRows]) {
      for (const held of list?.querySelectorAll(HELD) ?? []) heldInList.add(held);
    }
  };
  if (root !== undefined) addRoot(root, rows);
  const holds = (pressed: Element) => {
    if (!heldBefore && heldControl(control)?.contains(pressed) === true) return true;
    const held = heldControl(pressed);
    if (held === null) return false;
    if (!heldAtArm.has(held)) {
      for (const each of roots) {
        if (each.contains(held)) return true;
      }
    }
    if (heldInList.has(held)) return false;
    const marked = markedRows();
    return (
      (markedList?.contains(held) === true &&
        rowsAround(held).some((row) => marked.includes(row))) ||
      namedRows.some((row) => row.contains(held) && marked.includes(row))
    );
  };
  /** What cancels the press's end, from the moment nothing keeps it live until the end runs. */
  let ending: (() => void) | null = null;
  /** Whether the write deadline has passed: from then on the control's hold counts no longer. */
  let late = false;
  /** Whether a hold on what answers the press has begun (`holdHandOff`): from then on the
   *  control's hold counts no longer either, so once every such hold has ended the press ends as
   *  one that holds nothing does. */
  let answerBegun = false;
  /** Whether the action bound has passed (`ACTION_BOUND_MS`): from then on nothing that is still
   *  on keeps the press live, and no write of its action counts the bound again (`wrote`). */
  let pastBound = false;
  /** Whether a Tab of the reader's is still to land while the press's write is out. */
  let tabbing = false;
  /** What the reader's pointer pressed last on a control the press holds outside its own control,
   *  from that `pointerdown` until the first focus or key after it: the focus that pointer press
   *  moves is its own, and keeps `takenFrom` (`onFocus`). */
  let pointed: Element | null = null;
  /** The animation frame the next read of what the reader can see waits for, else 0. */
  let frame = 0;
  /** Whether the press has ended: from then on none of its timers, watches or listeners acts. */
  let over = false;
  let watching = false;
  /** The holds on what answers the press, begun while it is live (`hold`), that are still on. */
  const answers = new Set<object>();
  /** Reads again whether anything still keeps the press armed; nothing once it has ended or its
   *  bound has passed. */
  let changed = () => read();
  const watcher = new MutationObserver(() => changed());
  /** Whether the press's write is out: a hold on what answers it is on, or, up to the write
   *  deadline and until such a hold has begun, its control is held by a hold that began after the
   *  arm. */
  const writeOut = () =>
    answers.size > 0 || (!late && !answerBegun && !heldBefore && isHeld(control));
  const read = () => {
    if (answers.size > 0) answerBegun = true;
    // The watch on the control's hold runs only while that hold alone can keep the press live
    // (`writeOut`): never for a control already held at the arm, and not once a hold on what
    // answers the press has begun or the write deadline has passed.
    if (answerBegun || late || heldBefore) {
      watcher.disconnect();
      watching = false;
    } else if (!watching) {
      watching = true;
      watcher.observe(document.body, {
        attributeFilter: ["aria-disabled", "disabled"],
        childList: true,
        subtree: true,
      });
    }
    if (writeOut()) {
      ending?.();
      ending = null;
      return;
    }
    ending ??= afterComponents(end);
  };
  const look = () => {
    frame = 0;
    const watched = press.sight;
    if (over || watched === null || !watched.element.isConnected || !rendered(watched.element)) {
      return;
    }
    readSight(watched);
    frame = window.requestAnimationFrame(look);
  };
  const noteFocused = (element: Element) => {
    press.note = { element, region: element.closest(PRESS_REGION) };
    if (!(element instanceof HTMLElement) || press.sight?.element === element) return;
    press.sight = sightOfFocused(element);
    if (frame === 0) frame = window.requestAnimationFrame(look);
  };
  const settleTab = (landing: Element | null) => {
    if (!tabbing) return;
    tabbing = false;
    if (landing === null || madeIn?.contains(landing) !== true) end();
  };
  /** Notes `from`, the element that held the focus, as where a press on a control the press holds
   *  outside its own control, or a move of the focus onto one, took the focus from (`takenFrom`),
   *  unless an earlier one did. The body, or an element that has left the page, notes nothing. */
  const takeFocusFrom = (from: EventTarget | null) => {
    if (press.takenFrom !== null || !(from instanceof Element)) return;
    if (from !== document.body && from.isConnected) press.takenFrom = from;
  };
  // Empty space inside a selection bar root this press was armed at while its write is out: a
  // pointer press there focuses the bar's `tabindex="-1"` line and activates no control, so it
  // keeps the held press live rather than ending or replacing it with an unheld one; when the bar
  // then goes with the rows, the focus is handed on as from the bar rather than left on the body.
  // Any press on another control in the bar (`ROW_CONTROL`) or outside the bar still ends it.
  const blankInBar = (pressed: Element): boolean => {
    if (!writeOut() || pastBound) return false;
    for (const each of roots) {
      if (each.matches(SELECTION_BAR) && each.contains(pressed)) {
        const hit = pressed.closest(ROW_CONTROL);
        return hit === null || !each.contains(hit);
      }
    }
    return false;
  };
  const onPointer = ({ target }: PointerEvent) => {
    if (
      !(
        target instanceof Element &&
        (control.contains(target) || holds(target) || blankInBar(target))
      )
    ) {
      end();
    } else if (control.contains(target) || blankInBar(target)) {
      pointed = null;
    } else {
      pointed = target;
      takeFocusFrom(document.activeElement);
    }
  };
  const onKey = (event: KeyboardEvent) => {
    pointed = null;
    if (!isPress(event) || LONE_MODIFIERS[event.key] === true) return;
    const { key, target } = event;
    if (key === "Tab") {
      if (madeIn !== null && writeOut()) tabbing = true;
      else end();
    } else if (!control.contains(target) && !holds(target)) {
      end();
    }
  };
  const onKeyUp = (event: KeyboardEvent) => {
    if (event.key === "Tab") settleTab(document.activeElement);
  };
  const onFocus = (event: globalThis.FocusEvent) => {
    const { relatedTarget, target } = event;
    if (!(target instanceof Element)) return;
    settleTab(target);
    if (armed !== press) return;
    noteFocused(target);
    // The focus a pointer's press on a held control moves is that press's own: onto the control,
    // or onto an element around it where the control takes no focus from a pointer.
    const pressed = pointed;
    pointed = null;
    if (pressed !== null && target.contains(pressed)) return;
    if (!control.contains(target) && holds(target)) takeFocusFrom(relatedTarget);
    else press.takenFrom = null;
  };
  const end = () => {
    if (over) return;
    over = true;
    changed = () => undefined;
    watcher.disconnect();
    window.clearTimeout(deadline);
    window.clearTimeout(bound);
    ending?.();
    window.cancelAnimationFrame(frame);
    document.removeEventListener("pointerdown", onPointer, true);
    document.removeEventListener("keydown", onKey, true);
    document.removeEventListener("keyup", onKeyUp, true);
    document.removeEventListener("focusin", onFocus, true);
    if (armed === press) armed = null;
  };
  const press: ArmedPress = {
    addRoot,
    blankInBar,
    control,
    end,
    hold: () => {
      if (over) return () => undefined;
      const hold = {};
      answers.add(hold);
      changed();
      return () => {
        if (answers.delete(hold)) changed();
      };
    },
    holds,
    note: null,
    roots,
    sight: null,
    takenFrom: null,
    wrote: () => {
      if (over || pastBound) return;
      window.clearTimeout(bound);
      bound = window.setTimeout(atBound, ACTION_BOUND_MS);
    },
    yieldsTo: null,
  };
  const deadline = window.setTimeout(() => {
    late = true;
    changed();
  }, SEND_DEADLINE_MS);
  /** The action bound: whatever is still on counts no longer, and the press ends a frame and a
   *  task later. */
  const atBound = () => {
    if (over) return;
    pastBound = true;
    changed = () => undefined;
    watcher.disconnect();
    ending?.();
    ending = afterComponents(end);
  };
  let bound = window.setTimeout(atBound, ACTION_BOUND_MS);
  document.addEventListener("pointerdown", onPointer, true);
  document.addEventListener("keydown", onKey, true);
  document.addEventListener("keyup", onKeyUp, true);
  document.addEventListener("focusin", onFocus, true);
  const focused = document.activeElement;
  if (focused !== null && focused !== document.body) noteFocused(focused);
  read();
  return press;
}

/** The dialog, panel or selection bar (`PRESS_REGION`) `element`'s focus was lost from: the one
 *  around it while it is in the page, and for one that has left the page the one the armed press
 *  noted around it as it took the focus (`ArmedPress`'s `note`), since the region around an
 *  element that has gone has gone from it unless it went with it. So the going a component's
 *  hand-off reads after its commit (`useFocusPlace`, `SelectionBar`) is read in the region the
 *  element was in. */
function pressRegionOf(element: Element): Element | null {
  const note = armed?.note ?? null;
  if (!element.isConnected && note?.element === element) return note.region;
  return element.closest(PRESS_REGION);
}

/** The places a press could have taken `element`'s focus from and still be the reader's own doing:
 *  the element itself, every row around it (`rowsAround`, by `ROW_SELECTOR`), and the
 *  dialog, panel or selection bar it was lost from (`pressRegionOf`). Every row counts, not the
 *  nearest alone: a press in an Inbox row outside the ask card it holds is a press in that row, so
 *  a loss inside the card is the reader's own. A press in a list's panel is in that panel, so a
 *  pick that takes the panel away is the reader's own, and the focus goes back to the trigger
 *  that opened it. */
function pressPlaces(element: Element): Element[] {
  const places: Element[] = [element, ...rowsAround(element)];
  const region = pressRegionOf(element);
  if (region !== null) places.push(region);
  return places;
}

/**
 * Whether the reader caused the loss of `element`'s focus: the armed press (`armHandOff`) is
 * still live, and one of `element`'s places (`pressPlaces`) - the element, any row it was in, or
 * the dialog, panel or selection bar it was lost from - holds the press (`pressMadeIn`), as a pick
 * in a list portalled out of the selection bar is a press in the bar. A loss the reader caused
 * keeps the hand-off that pulls the focus to the control now at the lost one's place; one they did
 * not - a live update taking a row away, a refetch emptying a bar - and every loss with nothing
 * armed leaves the focus on the body, and scrolls nothing, except in the pending-writes indicator,
 * whose own hand-off answers those too (below). A component hand-off that can move the
 * focus to another row reads this one rule unless it answers its own press without it, as these
 * do, for example: the Agents page's follow of a row the reader's own pin moved (`AgentsPage`'s
 * `focusAfterPin`), which runs only in the commit after that pin, from its own record of it, and
 * hands a focused control of the moved row the reader cannot see whole to the row now at that
 * row's place (`controlsLikeRow`); and the issue page's Unpin (`IssuePins`), which hands the
 * focus to the next pin's link, else the one before, else the section's heading, in the press
 * itself, before its row goes. The pending-writes indicator
 * (`features/writes/PendingWritesIndicator.tsx`'s `usePanelFocusReturn`) reads this rule, and
 * keeps a hand-off of its own for a loss the reader did not cause, one that answers no press: a
 * late write that lands or is refused while its Stop trying holds the focus takes that control off
 * the page, and the browser leaves the focus on the body, where a keyboard reader loses their
 * place. For such a loss it moves the focus, with no scroll, to the first button in the lost
 * control's row that takes it, as the Retry a refused write's row offers, else the panel's first
 * button, which can be another write's Stop trying, else the element the focus came from, else
 * the page's main region (`app.tsx`'s `main-content`). For a loss the reader's press caused it
 * goes the same way, but passes over a button, or the element the focus came from, that the
 * reader cannot see now (`inSightNow`), and moves nothing once they had scrolled the lost control
 * out of their sight (`outOfSight`). A hand-off to the lost control's own row, as AskCard's is,
 * is no move to another row.
 */
export function causedByReader(element: Element): boolean {
  return armed !== null && pressPlaces(element).some((place) => pressMadeIn(place));
}

/** Whether the armed press (`armHandOff`) is live and was made inside `place`: `place` is the
 *  press's control or holds it, or holds a root the press was armed at (`ArmedPress`'s `roots`).
 *  It reads `place` alone, never the places around it: where no focused element says where a
 *  press was - WebKit leaves the focus on the body after a click on a button - a component asks
 *  it of its own element, as the Inbox's anchor does of the page's control row
 *  (`ViewportAnchor`'s `pressedRow`). */
export function pressMadeIn(place: Element): boolean {
  const press = armed;
  if (press === null) return false;
  if (place.contains(press.control)) return true;
  for (const root of press.roots) {
    if (place.contains(root)) return true;
  }
  return false;
}

/** Whether a press is armed (`armHandOff`): with none, no place holds a press (`pressMadeIn`),
 *  so a component asks this before it searches the page for the place to ask that of
 *  (`ViewportAnchor`'s `pressedRow`). */
export function pressArmed(): boolean {
  return armed !== null;
}

/** Whether the reader's press on a control the armed press (`armHandOff`) holds outside its own
 *  control, or a move of the focus onto such a control, took the focus from inside `place`, and
 *  the focus has stayed since where such presses put it (`ArmedPress`'s `takenFrom`): false with
 *  nothing armed. Such a press takes nothing but its hold and leaves the armed press the cause.
 *  So the selection bar hands on as its own the focus that a click or a tap on a marked row's
 *  held Start next took from it while Take out of epic's writes are out (`SelectionBar`). The
 *  press's own events say it, never a later read of where the focus is: that press can put the
 *  focus on the body or on the row around the Start next, from which a render of the bar cannot
 *  tell where it came from. */
export function repeatTookFocusFrom(place: Element): boolean {
  const from = armed?.takenFrom ?? null;
  return from !== null && place.contains(from);
}

/** Whether a press on `target` is one the armed press (`armHandOff`) counts as its own rather
 *  than the reader's next act: on its own control, or on a control it holds (`ArmedPress`'s
 *  `holds`) - the second press on a control the press's write holds, as a double click on a
 *  marked row's held Start next while Take out of epic's writes are out is. False with nothing
 *  armed. The armed press ends on every other press (`onPointer`, `onKey`), and the selection
 *  bar's hand-off ends what it owes on this same test (`SelectionBar`'s `useLastMarkedPlace`). */
export function pressIsArmedOwn(target: EventTarget | null): boolean {
  return (
    armed !== null &&
    target instanceof Element &&
    (armed.control.contains(target) || armed.holds(target))
  );
}

/** Whether the armed press (`armHandOff`) was on a row's mark, while that mark is still in the
 *  page: the selection bar reads this beside `causedByReader`, since unticking the last row by
 *  its mark empties the bar while the focus may rest in it (a checkbox a click leaves unfocused,
 *  as WebKit does). The bar arms the hand-off for a press on a row's mark itself (`SelectionBar`):
 *  unticking a mark leaves its row where it was, and a mark gone from the page with its row is no
 *  mark the reader can have just pressed. */
export function pressOnRowMark(): boolean {
  return armed?.control.isConnected === true && isRowMark(armed.control);
}

/** Hands the armed press (`armHandOff`), where it was made on a row's mark that is still in the
 *  page (`pressOnRowMark`), what says whether the selection bar's own landing is owed, or will be
 *  once the bar goes (`SelectionBar`'s `useLastMarkedPlace`, which hands it on in each commit of
 *  its page, and so in the one that answers the press). While that says so, the bar's landing
 *  wins over a component's hand-off of a loss under this press (`useFocusPlace`), which moves
 *  nothing then, and the bar lands the mark at the place: the project List's table hands a focus
 *  its row took with it to the control before that row's place (`DataTable`), in the commit that
 *  takes the rows the bar's press was writing away and ahead of the bar's own read of that
 *  commit. That hand-off holds the loss back and reads it again at each later commit until this
 *  press ends, so where the bar owes nothing by then, as once it forgets a control whose row went
 *  while the bar stayed, it answers the loss as it always has. With no landing owed, it answers
 *  the loss at once. */
export function yieldMarkPressTo(landingOwed: () => boolean): void {
  if (armed !== null && pressOnRowMark()) armed.yieldsTo = landingOwed;
}

/** Where a node stood in the page while it was there: the parent holding it and the siblings
 *  either side of it, `previous` and `next`, null at either end. */
interface Spot {
  readonly next: Node | null;
  readonly node: Node;
  readonly parent: Node;
  readonly previous: Node | null;
}

/** Where `element` stands in `within` - a component's container, or the region it is in - and
 *  where each parent of it up to `within`'s own children stands, nearest first: read while the
 *  element is still in the page, so that the spot a press later takes it, or a parent of it,
 *  away from is known (the place counted off it in `placeLeft`), and so are the rows around it
 *  (`rowsIn`). */
function spotsOf(element: Element, within: Element): Spot[] {
  const spots: Spot[] = [];
  let node: Node = element;
  for (let parent = node.parentNode; parent !== null && node !== within; parent = node.parentNode) {
    spots.push({ next: node.nextSibling, node, parent, previous: node.previousSibling });
    node = parent;
  }
  return spots;
}

/** The rows (`ROW_SELECTOR`) the element `spots` were read for stood in, nearest first: those of
 *  the spots' own nodes that are rows. Read from the spots rather than from the page, since a
 *  control taken away on its own has no row around it by the time its loss is answered, while
 *  the spots hold the parent chain as it stood while it was still there (`atPlaceOf`). */
function rowsIn(spots: readonly Spot[]): Element[] {
  const rows: Element[] = [];
  for (const { node } of spots) {
    if (node instanceof Element && node.matches(ROW_SELECTOR)) rows.push(node);
  }
  return rows;
}

/** Whether `spot`'s node has left the page while the parent it stood in is still in `within`: a
 *  component's container, or the region it is in (`placeLeft`). */
function goneFrom(spot: Spot, within: Element): boolean {
  return !spot.node.isConnected && spot.parent.isConnected && within.contains(spot.parent);
}

/** What a row holds as its controls, by markup alone: what the focus can reach (`FOCUSABLE`), and
 *  a button or form field disabled now as well, which keeps its place in the row (`rowControls`).
 *  The control a press landed on is the nearest of these around it (`armHandOff`). */
const ROW_CONTROL = [
  ...["a[href]", SUMMARY, ...FORM_FIELDS].map((tag) => `${tag}${IN_TAB_ORDER}`),
  TAB_STOP,
].join(", ");

/** The controls `row` holds, in order, by markup alone (`ROW_CONTROL`): the row itself first
 *  where it is one, then each inside it. Counted by markup and not by what the page draws, so
 *  the same place in two rows names the same control whatever either draws (`controlsLikeRow`). */
function rowControls(row: Element): Element[] {
  const inside = [...row.querySelectorAll(ROW_CONTROL)];
  return row.matches(ROW_CONTROL) ? [row, ...inside] : inside;
}

/** The longest an armed press waits for an animation frame before it goes on without one
 *  (`afterComponents`). WebKit can hold a page's frames back while nothing on it is drawn -
 *  measured in headless WebKit, one wait for a frame lasted 775 ms, and another had none in 2 s
 *  while the page's timers ran - and a press is not to stay live that long past its answer. */
const FRAME_WAIT_MS = 100;

/** Runs `then` once the components have had their turn with what a press did: a frame, or
 *  `FRAME_WAIT_MS` where no frame comes, and then a task later. Answers what cancels it.
 *
 *  That is after the commit a press of the reader's makes and after its effects: React commits
 *  an update made in an event of theirs before the next paint and runs its passive effects at
 *  the end of that commit. A commit at normal priority - one an update outside any event makes,
 *  as a write's answer or a read's own bound does - runs its passive effects in a task of
 *  React's scheduler, which can come after this. A component whose hand-off must run in such a
 *  commit commits it synchronously, so the hand-off runs with it: the project List's bar goes
 *  that way (`features/project/issues-table-actions.ts`). Once cancelled it does nothing, even
 *  where a timer it set fires after all: a cancel made under another clock than the one the
 *  timer was set on - a unit test's fake clock, installed or put back between the two - leaves
 *  that timer set, and a zero-delay timer set on the fake clock and left there holds up every
 *  zero-delay timer after the real clock is back. An armed press can outlive the test that made
 *  it (`armHandOff`), so its end is cancelled under the next test's clock. */
function afterComponents(then: () => void): () => void {
  let task: number | undefined;
  let cancelled = false;
  const go = () => {
    if (task !== undefined || cancelled) return;
    window.cancelAnimationFrame(frame);
    window.clearTimeout(late);
    task = window.setTimeout(() => {
      if (!cancelled) then();
    }, 0);
  };
  const frame = window.requestAnimationFrame(go);
  const late = window.setTimeout(go, FRAME_WAIT_MS);
  return () => {
    cancelled = true;
    window.cancelAnimationFrame(frame);
    window.clearTimeout(late);
    window.clearTimeout(task);
  };
}

/** The place of a control taken away from `spot`, itself or with a parent, among `controls`: how
 *  many of them come before the point it was taken from - before the sibling after it while that
 *  is still in the page, else up to and through the sibling before it, else through the parent it
 *  was taken from. */
function placeOfRemoval(controls: readonly Element[], spot: Spot): number {
  const next = spot.next?.isConnected ? spot.next : null;
  const through = spot.previous?.isConnected ? spot.previous : spot.parent;
  let index = 0;
  for (const control of controls) {
    const before =
      next === null
        ? through.contains(control) ||
          control.compareDocumentPosition(through) & Node.DOCUMENT_POSITION_FOLLOWING
        : control.compareDocumentPosition(next) & Node.DOCUMENT_POSITION_FOLLOWING;
    if (!before) break;
    index += 1;
  }
  return index;
}

/** The controls the row now standing at a moved row's place offers the focus that `control`, a
 *  control of the moved row `from`, holds, in the order the focus is offered them: the same
 *  control - the one at `control`'s place among the row's controls (`rowControls`), of its tag
 *  and role, so the reader can go on - and then that row's first control. Only controls `row`
 *  draws are offered, and none at all where it draws none. Read by markup in both rows, so every
 *  engine finds the same one. The Agents page hands the focus on this way where a pin's move
 *  leaves it on a control the reader cannot see whole (`AgentsPage`'s `focusAfterPin`). */
export function controlsLikeRow(row: Element, control: Element, from: Element): HTMLElement[] {
  const controls = focusableIn(row).filter(rendered);
  const first = controls[0];
  if (first === undefined) return [];
  const same = rowControls(row)[rowControls(from).indexOf(control)];
  const alike =
    same instanceof HTMLElement &&
    same !== first &&
    controls.includes(same) &&
    same.tagName === control.tagName &&
    same.getAttribute("role") === control.getAttribute("role");
  return alike ? [same, first] : [first];
}

/** Focuses `target` without a scroll: a hand-off's landing (`land`), a region's own stop
 *  (`focusOwnStop`), the mark the selection bar's hand-off parks the focus on while its row is
 *  leaving (`SelectionBar`'s `park`), and
 *  the control the Agents page hands a pin's moved focus to (`controlsLikeRow`).
 *  Answers whether it took the focus. */
export function focusNoScroll(target: HTMLElement): boolean {
  target.focus({ preventScroll: true });
  return document.activeElement === target;
}

/** Focuses `region` at its own stop without a scroll. A region with no Tab stop of its own is
 *  given `tabindex="-1"` for it. A component's hand-off ends there where no control in sight
 *  takes the focus (`useFocusPlace`, `walkBackInRegion`), and so does the selection bar's
 *  hand-off in a list (`focusListStop`). */
export function focusOwnStop(region: HTMLElement): void {
  if (!region.hasAttribute("tabindex")) region.tabIndex = -1;
  focusNoScroll(region);
}

/** The controls a loss the reader caused walks back to, nearest first: the control now at `index`
 *  in `controls`, then each control before that place (`placesFrom`), save every control that
 *  takes typed text (`takesText`). The reader never chose such a field, and their next key would
 *  be typed into it. A column filter's pick that sends the project List off to read its issues
 *  takes its table away, and the List's walk back over the main content reaches the toolbar's
 *  Clear filters first: the toolbar draws its Search issues box first and Clear filters last,
 *  after the chips (`ControlRow`), and the walk leaves that box out. Where only such fields stand
 *  there, it offers nothing: a component's hand-off then tries its `fallback`, else walks back
 *  over its region, else lands on that region's own stop (`useFocusPlace`). A component's hand-off
 *  also passes over every control the walk offers that the reader cannot see now (`inSightNow`),
 *  as it reaches it: a landing scrolls its control into view (`land`), and the nearest control
 *  before the lost place can lie far from where the reader is. */
function walkBack(
  controls: readonly HTMLElement[],
  index: number,
  atPlace: (control: Element) => boolean
): HTMLElement[] {
  return placesFrom(controls, index, atPlace).filter((control) => !takesText(control));
}

/** Whether the reader can see any part of `element` now: its box meets the viewport and every box
 *  around it that clips it (`clippingBoxes`, which reads each box's style once in `clips`). A
 *  component's hand-off (`useFocusPlace`) reads it of each control its walk back reaches, as it
 *  reaches it, and of its fallback too; so do the table's fallback for a heading line that left it,
 *  of each heading line's control it may name (`DataTable`'s `headingAtPlace`), and the
 *  pending-writes panel's hand-off, of each control it may land on
 *  (`features/writes/PendingWritesIndicator.tsx`). */
export function inSightNow(element: Element, clips: Map<Element, boolean>): boolean {
  return inSight(element, clippingBoxes(element, clips));
}

/** Whether the reader can see the whole of `element` now: its box lies within the viewport and
 *  within every box around it that clips it (`clippingBoxes`, which reads each box's style once
 *  in `clips`). A landing partly in sight and not wholly in it is scrolled to its nearest edge
 *  (`land`); one wholly in sight scrolls nothing, and the Agents page reads it of the control a
 *  pin's move left the focus on. */
export function inSightWhole(element: Element, clips: Map<Element, boolean>): boolean {
  return liesWithin(boxOf(element), sightOf(clippingBoxes(element, clips)));
}

/** The place among `controls`, the controls the focus can reach in `within` now, that `lost`
 *  left: a component's control in its container, or in the region its container is in
 *  (`useFocusPlace`, `walkBackInRegion`). It is where the control still stands, for one hidden
 *  rather than taken away (`countBefore`), else off the spot it went from, the nearest of its
 *  spots whose node has gone from a parent still in `within` (`goneFrom`, `placeOfRemoval`), else
 *  the place counted while it stood there. That count was made while the control still stood in
 *  the page, so it takes in every control before it that went or was hidden with it since: a link
 *  taken away with the button after it, in the one parent a press takes away. */
function placeLeft(
  lost: { readonly element: Element; readonly index: number; readonly spots: readonly Spot[] },
  within: Element,
  controls: readonly Element[]
): number {
  if (lost.element.isConnected) return countBefore(controls, lost.element);
  const spot = lost.spots.find((each) => goneFrom(each, within));
  return spot === undefined ? lost.index : placeOfRemoval(controls, spot);
}
