/**
 * The composer census (INFRA-1503), its trees: every mount of a field a draft store keeps the
 * reader's typing for (`DRAFT_FIELDS`), the props that name where its draft lives, and every way
 * its address changes or the mount ends, followed up the component tree to the routes that
 * `app.tsx` draws from `ROUTES` (`route-data.ts`). Each mount's own lines come first: the address
 * props passed to it, and what in its host draws, hides or keys it. Then each place a component
 * above a mount is drawn, once: the props it is handed that decide where a mount below lives or
 * whether it is drawn, and what at that place draws, hides or keys it. Each mount and each place
 * is walked up from once (`walk.ts`), and the forms (`forms.ts`) read the same walk.
 *
 * A page of `ROUTES` has no element of its own: `app.tsx` draws each entry's component at each of
 * the entry's paths through one `<Route element={<Page route={route} />}>`, in a map over
 * `ROUTES`. So the census reads `ROUTES` from its source, as it reads every module, and a page's
 * place is that `<Route>`, in the component that draws it, with one route line for each path of
 * its entry (`readRoutePaths`, `readRouteDrawing`).
 */
import * as ts from "typescript";

import {
  attribute,
  type Comp,
  calleeName,
  callsOf,
  componentFunction,
  declOf,
  dependsOn,
  drawnIn,
  lookup,
  modOf,
  moduleRefs,
  type Program,
  readIdentifiers,
  resolveExport,
  resolveLocal,
  spreads,
  tagOf,
  text,
  where,
} from "./program";
import { type Item, type TreeKind, type Walked, walkUp } from "./walk";

/**
 * The fields the reader types a draft into that the draft stores keep (`draft-store.ts`), and how
 * the census finds their mounts:
 * - `MentionComposer`, every composer's field, whose drafts the two stores of each query client
 *   keep (`unsent-drafts.ts`), and `AskReplyComposer`, the reply form under a settled ask, whose
 *   drafts are the asks' replies (`reply-drafts.ts`): each element drawing one is a mount of the
 *   component it is drawn in, and its address props are the props of its own that its `homes`
 *   calls read. A `MentionComposer` mount is named by its send name.
 * - The answer field the ask body draws (`ask-body/AskBody.tsx`), the shared field
 *   (`MentionField`) under the prop that makes it the answer box (`askAnswer`), which writes the
 *   handle the Inbox finds the box by (`data-ask-answer`), whose drafts are the asks' answers
 *   (`answer-drafts.ts`), held by the form hook (`useAskAnswerForm`): each element under the prop
 *   is a mount of the component it is drawn in, named by the prop, and its address props are what
 *   is handed the hook where the hook's `homes` calls read it - by the host, where it calls the
 *   hook, else by each component that draws the host and hands it the hook's answer as its
 *   `formProp` (the card hands the body its `form`).
 *
 * A composer's mounts are followed up to the routes. The two ask fields' are followed up to the
 * component that holds each and not past it: the answer field's to the ask body (`ASK_BODY`),
 * the reply composer's to the ask card (`ASK_CARD`), whose thread holds it, and to the Inbox
 * reading pane's approval request too (`APPROVAL_EXCHANGE`), which draws the ask's inline thread
 * alone (`AskThread`), with no card around it. Every host draws an ask in one card, which draws
 * one body, or its thread in that one box, and their drafts are the ask's, by its id, in stores
 * that outlive every body, card and box (`answer-drafts.ts`, `reply-drafts.ts`). So a place
 * above the body, the card or the box that hides, ends or keys it, or draws it for another ask,
 * does to its field what its own conditionals do to it, and the body, the card or the box drawn
 * for that ask again holds the ask's drafts. A field drawn outside them is followed up to the
 * routes.
 */
interface FieldBase {
  readonly homes: ReadonlySet<string>;
  /** The components the census follows the field's mounts up to and not past. */
  readonly upTo?: ReadonlySet<string>;
}

type DraftField =
  | (FieldBase & {
      readonly component: string;
      /** The prop a mount is named by among its host's. */
      readonly sendName?: string;
    })
  | (FieldBase & {
      readonly handle: string;
      readonly hook: string;
      /** The prop a host that calls `hook` nowhere takes the hook's answer by, from each
       *  component that draws it. */
      readonly formProp?: string;
    });

/** The ask body, which holds an ask's answer field. */
const ASK_BODY = "features/ask-body/AskBody.tsx#AskBody";

/** The ask card, whose thread holds an ask's reply composer. */
const ASK_CARD = "features/inbox/AskCard.tsx#AskCard";

/** The Inbox reading pane's approval request, which holds an ask's reply composer, in the
 *  inline thread it draws with no card (`AskThread`). */
const APPROVAL_EXCHANGE = "features/inbox/ReadingPane.tsx#ApprovalExchange";

const DRAFT_FIELDS: readonly DraftField[] = [
  {
    component: "features/conversation/MentionComposer.tsx#MentionComposer",
    homes: new Set(["useComposerSend", "mountDraft", "useKeptDrafts", "useDraftHomes"]),
    sendName: "mutationKey",
  },
  {
    component: "features/inbox/AskThread.tsx#AskReplyComposer",
    homes: new Set(["useReplyDraft"]),
    upTo: new Set([ASK_CARD, APPROVAL_EXCHANGE]),
  },
  {
    formProp: "form",
    handle: "askAnswer",
    homes: new Set(["useAnswerDraft"]),
    hook: "features/inbox/useAskAnswerForm.ts#useAskAnswerForm",
    upTo: new Set([ASK_BODY]),
  },
];

/** A mount of a draft field (`DRAFT_FIELDS`), named by its host and the element it is. A mount
 *  drawn in a helper of its module is a mount of each component that draws the helper. */
export interface Mount {
  readonly element: ts.Node;
  readonly host: Comp;
  /** The mount as its host draws it, by its send name or its handle where it has one:
   *  `<MentionComposer mutationKey={…}>`, `<AskReplyComposer>`, `<MentionField askAnswer={true}>`. */
  readonly shown: string;
  /** The host and `shown`, which name the mount among all of them. */
  readonly name: string;
  /** The lines that say where its draft lives as its host draws it. */
  readonly address: readonly Item[];
  /** The components its field is followed up to and not past (`DraftField.upTo`). */
  readonly upTo: ReadonlySet<string> | undefined;
  /** The walk up from it in its host, which the trees and the forms both read. */
  readonly walked: Walked;
}

/** One place a component is drawn by another, above at least one mount. */
export interface Edge {
  readonly child: Comp;
  readonly parent: Comp | undefined;
  readonly element: ts.Node;
  readonly lines: Item[];
  /** The mounts, by name, the place stands above. */
  readonly hosts: Set<string>;
  /** The walk up from the place in its parent, which the trees and the forms both read: at a page
   *  of `ROUTES`, its route lines, read from `ROUTES` rather than walked (`routeWalk`); none where
   *  no component draws the place (the app's root). */
  readonly walked: Walked | undefined;
  routed: boolean;
}

/** An item of the trees, with the mounts it stands above. */
export interface TreeItem {
  readonly kind: TreeKind;
  /** The component whose code holds the expression. */
  readonly host: string;
  /** The place the item is about: a mount by its name (`Mount.name`), or the component drawn at
   *  a place above mounts. */
  readonly mount: string;
  readonly expression: string;
  readonly at: string;
  readonly mounts: readonly string[];
}

export interface Trees {
  readonly program: Program;
  readonly mounts: readonly Mount[];
  readonly edges: readonly Edge[];
  readonly items: readonly TreeItem[];
  /** What the census met and cannot read, each with where it is: a field's mount it places in no
   *  component; a component element, a helper or a slot between a mount and the routes whose
   *  drawing it cannot follow; a component above a mount that no element draws, that is no page
   *  of `ROUTES` and that `UNFOLLOWED_DRAWINGS` does not name; an entry of `ROUTES` whose
   *  component it cannot find; an `app.tsx` with no `<Route>` in a map over `ROUTES` that it can
   *  read; and an entry of `UNFOLLOWED_DRAWINGS` that no climb stops at. Each is a mount or an
   *  item the census may be missing. */
  readonly unread: readonly string[];
}

/** The props `unit` (a field's component, or the hook that holds a field's draft) reads where its
 *  draft lives, through the `homes` calls. */
function readAddressProps(
  unit: Pick<Comp, "cls" | "fn" | "mod">,
  homes: ReadonlySet<string>
): Set<string> {
  const props = new Set<string>();
  /** The props an argument reads, directly or through a local computed from them; a hook's or
   *  a callback's result is the field's own state, not where the host put it. */
  const walk = (node: ts.Node, seen: Set<ts.Node>) => {
    for (const ident of readIdentifiers(node, true)) {
      const found = lookup(ident, unit);
      if (found.kind === "prop") props.add(found.prop);
      if (found.kind !== "local" || seen.has(found.decl)) continue;
      seen.add(found.decl);
      const init = found.decl.initializer;
      if (init === undefined || ts.isArrowFunction(init) || ts.isFunctionExpression(init)) {
        continue;
      }
      const hook = calleeName(init);
      if (hook !== undefined && /^use[A-Z]/.test(hook)) continue;
      walk(init, seen);
    }
  };
  const visit = (node: ts.Node) => {
    if (
      ts.isCallExpression(node) &&
      ts.isIdentifier(node.expression) &&
      homes.has(node.expression.text)
    ) {
      for (const argument of node.arguments) walk(argument, new Set());
    }
    ts.forEachChild(node, visit);
  };
  if (unit.fn.body !== undefined) visit(unit.fn.body);
  return props;
}

/** The props of its component an item reads, which that component's users decide. An item read
 *  inside a slot's receiver reads the receiver's props, not this component's. */
function propsRead(item: Item): Set<string> {
  if (item.inside) return new Set();
  return new Set(item.deps.filter((dep) => dep.kind === "prop").map((dep) => dep.name));
}

function addLine(lines: Item[], line: Item): void {
  const same = (other: Item) =>
    other.kind === line.kind && other.at === line.at && other.expression === line.expression;
  if (!lines.some(same)) lines.push(line);
}

function isTreeKind(kind: Item["kind"]): kind is TreeKind {
  return kind !== "slot" && kind !== "helper" && kind !== "element";
}

/** A mount as the census finds it, before it is named, with the prop it is named by among its
 *  host's. */
interface Placed extends Omit<Mount, "name" | "shown"> {
  readonly naming: string | undefined;
}

/** A mount's name: its host and the element it is, with the prop it is named by (a composer's
 *  send name, the answer field's handle), which no two mounts of one host share; a mount drawn
 *  under none is named by its place among its host's. */
function mountNames(mounts: readonly Placed[]): Mount[] {
  const taken = new Map<string, number>();
  return mounts.map(({ naming, ...mount }) => {
    const { element, host } = mount;
    const send = naming === undefined ? undefined : attribute(element, naming);
    const base = `<${text(tagOf(element) as ts.Node)}${send === undefined ? "" : ` ${text(send)}`}>`;
    const count = (taken.get(`${host.name} ${base}`) ?? 0) + 1;
    taken.set(`${host.name} ${base}`, count);
    const shown = count === 1 ? base : `${base} #${count}`;
    return { ...mount, name: `${host.name} ${shown}`, shown };
  });
}

/** The lines of the props `props` a mount's element is passed, and of its spreads: where its
 *  draft lives, as its host draws it. A value the host computes from nothing of its own never
 *  moves the address, so it is no line. */
function passedLines(element: ts.Node, host: Comp, props: readonly string[]): Item[] {
  const lines: Item[] = [];
  for (const prop of props) {
    const passed = attribute(element, prop);
    if (passed?.initializer === undefined) continue;
    const deps = dependsOn(passed.initializer, host);
    if (deps.length === 0) continue;
    lines.push({
      at: where(passed),
      deps,
      expression: text(passed),
      inside: false,
      kind: prop === "key" ? "key" : "address prop",
      unit: host,
    });
  }
  for (const spread of spreads(element)) {
    lines.push({
      at: where(spread),
      deps: dependsOn(spread.expression, host),
      expression: text(spread),
      inside: false,
      kind: "address prop",
      unit: host,
    });
  }
  return lines;
}

/** The lines of what `host` hands the hook `hook` where the hook reads where a field's draft
 *  lives (`props`): each such property of the object `host` calls it with, each spread into that
 *  object, or the whole argument where it is no object literal. */
function handedLines(host: Comp, hook: string, props: ReadonlySet<string>): Item[] {
  const line = (node: ts.Node, shown: string): Item => ({
    at: where(node),
    deps: dependsOn(node, host),
    expression: `${hook}(${shown})`,
    inside: false,
    kind: "address prop",
    unit: host,
  });
  const lines: Item[] = [];
  for (const call of callsOf(hook, host)) {
    const argument = call.arguments[0];
    if (argument === undefined) continue;
    if (!ts.isObjectLiteralExpression(argument)) {
      lines.push(line(argument, text(argument)));
      continue;
    }
    for (const property of argument.properties) {
      const name = ts.isSpreadAssignment(property) ? undefined : property.name?.getText();
      if (name === undefined || props.has(name)) {
        lines.push(line(property, `{ ${text(property)} }`));
      }
    }
  }
  return lines;
}

/** The lines of what is handed the hook `hook` where it reads where a field's draft lives
 *  (`props`), for a mount drawn in `host`: what `host` hands it, or, where `host` calls it
 *  nowhere, what each component hands it that draws `host` with the hook's answer as its
 *  `formProp`. */
function formLines(
  program: Program,
  host: Comp,
  hook: string,
  props: ReadonlySet<string>,
  formProp: string | undefined
): Item[] {
  const own = handedLines(host, hook, props);
  if (own.length > 0 || formProp === undefined) return own;
  const callers = new Map<string, Comp>();
  for (const { element } of program.usesById.get(host.id) ?? []) {
    if (attribute(element, formProp) === undefined) continue;
    for (const caller of drawnIn(program, element)) callers.set(caller.id, caller);
  }
  return [...callers.values()].flatMap((caller) => handedLines(caller, hook, props));
}

/** Whether a node sits outside every function and class: the app's root, as `main.tsx`
 *  renders it. */
function atTopLevel(node: ts.Node): boolean {
  for (let current = node.parent; !ts.isSourceFile(current); current = current.parent) {
    if (ts.isFunctionLike(current) || ts.isClassLike(current)) return false;
  }
  return true;
}

/** Every element of the program under `handle`, a plain element's attribute that marks a field. */
function handled(program: Program, handle: string): ts.Node[] {
  const found: ts.Node[] = [];
  for (const mod of program.mods.values()) {
    const visit = (node: ts.Node) => {
      if (
        (ts.isJsxSelfClosingElement(node) || ts.isJsxElement(node)) &&
        attribute(node, handle) !== undefined
      ) {
        found.push(node);
      }
      ts.forEachChild(node, visit);
    };
    visit(mod.sf);
  }
  return found;
}

/** The route table as data, the component record the router draws each entry's page from, and
 *  the module that draws the routes, each by its id or its path under the census's root. */
const ROUTES_ID = "route-data.ts#ROUTES";
const ROUTE_COMPONENTS_ID = "route-table.tsx#ROUTE_COMPONENTS";
const APP = "app.tsx";

/** An entry of `ROUTES` as the census reads it, where its id, module, component and every path
 *  are literals. */
function routeEntry(
  entry: ts.ObjectLiteralExpression
): { id: string; module: string; component: string; paths: string[] } | undefined {
  const value = (name: string) =>
    entry.properties.find(
      (property): property is ts.PropertyAssignment =>
        ts.isPropertyAssignment(property) && property.name.getText() === name
    )?.initializer;
  const literal = (name: string) => {
    const init = value(name);
    return init !== undefined && ts.isStringLiteralLike(init) ? init.text : undefined;
  };
  const list = value("paths");
  const elements: readonly ts.Expression[] =
    list !== undefined && ts.isArrayLiteralExpression(list) ? list.elements : [];
  const paths = elements.filter(ts.isStringLiteralLike).map((path) => path.text);
  const id = literal("id");
  const module = literal("module");
  const component = literal("component");
  if (id === undefined || module === undefined || component === undefined) return undefined;
  if (paths.length === 0 || paths.length !== elements.length) return undefined;
  return { component, id, module, paths };
}

/** The paths of each entry of `ROUTES`, by the id of the component its `module` exports as its
 *  `component`, read from the literals `route-data.ts` holds. A `ROUTES` that is no list of
 *  entries, an entry the census cannot read, and an entry whose component it finds in no module
 *  are unread. */
function readRoutePaths(program: Program, unread: Set<string>): Map<string, string[]> {
  const paths = new Map<string, string[]>();
  const decl = declOf(program, ROUTES_ID);
  let list = decl !== undefined && ts.isVariableDeclaration(decl) ? decl.initializer : undefined;
  // `[…] as const satisfies readonly RouteEntry[]`
  while (
    list !== undefined &&
    (ts.isSatisfiesExpression(list) ||
      ts.isAsExpression(list) ||
      ts.isParenthesizedExpression(list))
  ) {
    list = list.expression;
  }
  if (list === undefined || !ts.isArrayLiteralExpression(list) || list.elements.length === 0) {
    unread.add(`${ROUTES_ID}: no list of entries the census reads, so it places no page`);
    return paths;
  }
  for (const entry of list.elements) {
    const read = ts.isObjectLiteralExpression(entry) ? routeEntry(entry) : undefined;
    if (read === undefined) {
      unread.add(
        `${where(entry)}: an entry of ROUTES whose id, paths, module and component are not all literals the census reads`
      );
      continue;
    }
    const mod = program.mods.get(read.module);
    const id = mod === undefined ? undefined : resolveExport(program, mod, read.component);
    if (id === undefined || !program.comps.has(id)) {
      unread.add(
        `${where(entry)}: the entry "${read.id}" of ROUTES draws ${read.component} of ${read.module}, which is no component the census reads`
      );
      continue;
    }
    paths.set(id, [...(paths.get(id) ?? []), ...read.paths]);
  }
  return paths;
}

/** The `<Route>` of `app.tsx` that draws the pages of `ROUTES`, the element it draws each one as
 *  (`<Page route={route} />`), and the components that draw it (`AppShell`). */
interface RouteDrawing {
  readonly route: ts.Node;
  readonly page: ts.Node;
  readonly parents: readonly Comp[];
}

/** The one `<Route>` of `app.tsx` in a map over `ROUTES`, read as drawing each entry's page at
 *  each of its paths: its `path` is the item of a map over the entry's `paths`, and its element's
 *  tag is `Page`, where `Page` is `ROUTE_COMPONENTS[<entry>.id]` (`route-table.tsx`). A `<Route>`
 *  in a map over `ROUTES` that is written otherwise or drawn by no component, none, or more than
 *  one, is unread. */
function readRouteDrawing(program: Program, unread: Set<string>): RouteDrawing | undefined {
  const app = program.mods.get(APP);
  if (app === undefined) {
    unread.add(`${APP}: no module the census reads, so it places no page of ROUTES`);
    return undefined;
  }
  const scope = { mod: app };
  const resolves = (node: ts.Node, id: string) =>
    ts.isIdentifier(node) &&
    lookup(node, scope).kind === "module" &&
    resolveLocal(program, app, node.text) === id;
  const paramOf = (node: ts.Node | undefined) => {
    if (node === undefined || !ts.isIdentifier(node)) return undefined;
    const found = lookup(node, scope);
    return found.kind === "param" ? found.fn.parameters[found.index] : undefined;
  };
  /** The function around `node` that a `map` or a `flatMap` of a list hands each item to, where
   *  `isList` holds of that list. */
  const mapAround = (node: ts.Node, isList: (list: ts.Expression) => boolean) => {
    for (let current = node.parent; !ts.isSourceFile(current); current = current.parent) {
      const call = current.parent;
      if (
        (ts.isArrowFunction(current) || ts.isFunctionExpression(current)) &&
        ts.isCallExpression(call) &&
        call.arguments[0] === current &&
        ts.isPropertyAccessExpression(call.expression) &&
        /^(map|flatMap)$/.test(call.expression.name.text) &&
        isList(call.expression.expression)
      ) {
        return current;
      }
    }
    return undefined;
  };
  const passedExpression = (passed: ts.JsxAttribute | undefined) =>
    passed?.initializer !== undefined && ts.isJsxExpression(passed.initializer)
      ? passed.initializer.expression
      : undefined;
  const read: RouteDrawing[] = [];
  let inMap = 0;
  const visit = (node: ts.Node) => {
    ts.forEachChild(node, visit);
    if (!ts.isJsxSelfClosingElement(node) && !ts.isJsxElement(node)) return;
    if (text(tagOf(node) as ts.Node) !== "Route") return;
    const perEntry = mapAround(node, (list) => resolves(list, ROUTES_ID));
    if (perEntry === undefined) return;
    inMap += 1;
    const entry = perEntry.parameters[0];
    /** Whether `of` reads the field `name` of the entry: `route.paths`, `route.id`. */
    const field = (of: ts.Node | undefined, name: string) =>
      entry !== undefined &&
      of !== undefined &&
      ts.isPropertyAccessExpression(of) &&
      of.name.text === name &&
      paramOf(of.expression) === entry;
    const path = mapAround(node, (list) => field(list, "paths"))?.parameters[0];
    const page = passedExpression(attribute(node, "element"));
    const tag = page === undefined ? undefined : tagOf(page);
    const local = tag !== undefined && ts.isIdentifier(tag) ? lookup(tag, scope) : undefined;
    const drawn =
      local?.kind === "local" && local.element === undefined ? local.decl.initializer : undefined;
    const parents = drawnIn(program, node);
    let why: string | undefined;
    if (path === undefined || paramOf(passedExpression(attribute(node, "path"))) !== path) {
      why = "takes its path from no map over its entry's paths";
    } else if (
      page === undefined ||
      drawn === undefined ||
      !ts.isElementAccessExpression(drawn) ||
      !resolves(drawn.expression, ROUTE_COMPONENTS_ID) ||
      !field(drawn.argumentExpression, "id")
    ) {
      why = "draws no ROUTE_COMPONENTS[<entry>.id] of route-table.tsx as its element";
    } else if (parents.length === 0) {
      why = "is drawn by no component the census reads";
    }
    if (why === undefined && page !== undefined) {
      read.push({ page, parents, route: node });
    } else {
      unread.add(
        `${where(node)}: the <Route> in the map over ROUTES ${why}, so the census cannot say which page it draws where`
      );
    }
  };
  visit(app.sf);
  if (inMap === 0) {
    unread.add(`${APP}: no <Route> in a map over ROUTES, so the census places no page of ROUTES`);
  }
  if (read.length > 1) {
    for (const { route } of read) {
      unread.add(
        `${where(route)}: one of ${read.length} <Route> elements in a map over ROUTES, where the census reads one`
      );
    }
  }
  return read.length === 1 ? read[0] : undefined;
}

/** The walk up from a page of `ROUTES` in `parent`, read from `ROUTES` rather than walked: one
 *  route line for each path of its entry, at the `<Route>` that draws it there. */
function routeWalk(route: ts.Node, paths: readonly string[], parent: Comp): Walked {
  return {
    items: paths.map(
      (path): Item => ({
        at: where(route),
        deps: [],
        expression: `<Route path=${JSON.stringify(path)}>`,
        inside: false,
        kind: "route",
        route: true,
        unit: parent,
      })
    ),
    receivers: new Set(),
    unread: [],
  };
}

/** A drawing of a component that the census does not follow yet: where the component is drawn,
 *  and why the census cannot see that drawing. */
interface UnfollowedDrawing {
  readonly drawnAt: string;
  readonly why: string;
}

/** The components above mounts that are drawn for real, by `<module>#<name>`, where the census
 *  sees no element that draws them, so a climb that reaches one stops there without a word. Every
 *  other component a climb reaches that no element draws and that is no page of `ROUTES` is
 *  unread. So is an entry here that no climb reaches, or whose component the census now sees
 *  drawn, so the list holds no more than it must. A later change teaches the census both
 *  drawings, adds the coverage rows they then need, and removes both entries from this list. */
const UNFOLLOWED_DRAWINGS: Readonly<Record<string, UnfollowedDrawing>> = {
  "features/dashboard/DashboardTab.tsx#DashboardTab": {
    drawnAt:
      "`<DashboardTab>` in ViewDashboardSlot (features/issue-page/slots/view-dashboard.tsx) and in IssueDetail (features/issue/IssuePage.tsx)",
    why: "each draws a `lazy(() => import(…))` constant that loads the module's default export, with no `.then`, and the census resolves a lazy() constant only through `.then((module) => ({ default: module.<Name> }))` (`lazyTarget` in program.ts)",
  },
  "features/issue-page/slots/view-threads.tsx#ViewThreadsSlot": {
    drawnAt:
      "`<View>` in StageSlot (features/issue-page/slots/stage.tsx), where `View` is `views[preset]` and the prop `views` defaults to the record `VIEW_SLOTS`",
    why: "the census counts as a use only an element whose tag names a component of a module (`tagComp` in program.ts), not a local read out of a record of components",
  },
};

/** Reads every mount of a draft field (`DRAFT_FIELDS`) and the tree above it, and what it cannot
 *  read. */
export function readTrees(program: Program): Trees {
  /** The places a component is drawn, by its element and the component drawing it. */
  const edges = new Map<ts.Node, Map<string, Edge>>();
  /** The places a page of `ROUTES` is drawn, by its id and the component drawing the `<Route>`:
   *  every page is drawn by the one element whose tag is `Page`, which tells no page's place from
   *  another's. */
  const routePlaces = new Map<string, Map<string, Edge>>();
  const wanted = new Map<string, Set<string>>();
  const hostsOf = new Map<string, Set<string>>();
  const unread = new Set<string>();
  const routePaths = readRoutePaths(program, unread);
  const routeDrawing = readRouteDrawing(program, unread);
  const unfollowedReached = new Set<string>();
  /** Records what a walk cannot read, each line as being above `above`. */
  const unreadAbove = (walked: Walked, above: string) => {
    for (const line of walked.unread) unread.add(`${line}, above ${above}`);
  };

  /** Climbs from `startId`, whose `props` decide where a mount below it lives or whether it is
   *  drawn, through every component that draws it, to the routes and the app's root, or to
   *  `upTo` and not past it. */
  const climb = (
    startId: string,
    props: ReadonlySet<string>,
    host: string,
    upTo: ReadonlySet<string> | undefined
  ) => {
    const queue: { id: string; props: Set<string> }[] = [{ id: startId, props: new Set(props) }];
    for (let step = queue.shift(); step !== undefined; step = queue.shift()) {
      if (upTo?.has(step.id) === true) continue;
      const labels = hostsOf.get(step.id) ?? new Set<string>();
      const newHost = !labels.has(host);
      labels.add(host);
      hostsOf.set(step.id, labels);
      const known = wanted.get(step.id) ?? new Set<string>();
      const fresh = [...step.props].filter((prop) => !known.has(prop)).sort();
      for (const prop of fresh) known.add(prop);
      wanted.set(step.id, known);
      if (fresh.length === 0 && !newHost) continue;
      const child = program.comps.get(step.id) as Comp;
      /** Adds the mount to the place `parent` draws `child` at `element` (`places`, by the
       *  parent), reads the place's own lines when a climb first reaches it, `walk` being the walk
       *  up from it, and climbs on to `parent` with the props they read, unless it is a route. */
      const reach = (
        places: Map<string, Edge>,
        element: ts.Node,
        parent: Comp | undefined,
        walk: (drawer: Comp) => Walked
      ) => {
        const reached = places.get(parent?.id ?? "");
        const edge: Edge = reached ?? {
          child,
          element,
          hosts: new Set(),
          lines: [],
          parent,
          routed: false,
          walked: parent === undefined ? undefined : walk(parent),
        };
        if (reached === undefined) places.set(parent?.id ?? "", edge);
        edge.hosts.add(host);
        const { walked } = edge;
        if (parent === undefined || walked === undefined) return;
        const next = new Set<string>();
        // The place's own lines, read when a climb first reaches it: its key, its spreads, and
        // what its walk up passes.
        if (reached === undefined) {
          const items: Item[] = [];
          const key = attribute(element, "key");
          if (key?.initializer !== undefined) {
            items.push({
              at: where(key),
              deps: dependsOn(key.initializer, parent),
              expression: `<${child.name} ${text(key)}>`,
              inside: false,
              kind: "key",
              unit: parent,
            });
          }
          for (const spread of spreads(element)) {
            items.push({
              at: where(spread),
              deps: dependsOn(spread.expression, parent),
              expression: `<${child.name} ${text(spread)}>`,
              inside: false,
              kind: "address prop",
              unit: parent,
            });
          }
          unreadAbove(walked, `<${child.name}> in ${parent.name}`);
          for (const item of [...items, ...walked.items]) {
            if (item.route) edge.routed = true;
            for (const prop of propsRead(item)) next.add(prop);
            addLine(edge.lines, item);
          }
        }
        for (const prop of fresh) {
          const passed = attribute(element, prop);
          if (passed === undefined) continue;
          const line: Item = {
            at: where(passed),
            deps: passed.initializer === undefined ? [] : dependsOn(passed.initializer, parent),
            expression: text(passed),
            inside: false,
            kind: "address prop",
            unit: parent,
          };
          for (const name of propsRead(line)) next.add(name);
          addLine(edge.lines, line);
        }
        if (!edge.routed) queue.push({ id: parent.id, props: next });
      };
      // A page of ROUTES is drawn as a value, by the one `<Route>` of app.tsx's map over ROUTES,
      // at each path of its entry; a use of it elsewhere is climbed as any other.
      const paths = routePaths.get(step.id);
      if (paths !== undefined && routeDrawing !== undefined) {
        const { page, parents, route } = routeDrawing;
        const places = routePlaces.get(step.id) ?? new Map<string, Edge>();
        routePlaces.set(step.id, places);
        for (const parent of parents) {
          reach(places, page, parent, (drawer) => routeWalk(route, paths, drawer));
        }
      }
      const uses = program.usesById.get(step.id) ?? [];
      if (paths === undefined && uses.length === 0) {
        if (UNFOLLOWED_DRAWINGS[step.id] !== undefined) {
          unfollowedReached.add(step.id);
        } else {
          unread.add(
            `${where(child.cls ?? child.fn)}: ${child.name}, drawn by no element the census reads and no page of ROUTES, above ${host}`
          );
        }
      }
      for (const use of uses) {
        const parents: (Comp | undefined)[] = drawnIn(program, use.element);
        if (parents.length === 0) {
          if (!atTopLevel(use.element)) {
            unread.add(
              `${where(use.element)}: <${child.name}>, drawn by no component the census reads, above ${host}`
            );
          }
          parents.push(undefined);
        }
        const places = edges.get(use.element) ?? new Map<string, Edge>();
        edges.set(use.element, places);
        for (const parent of parents) {
          reach(places, use.element, parent, (drawer) => walkUp(program, use.element, drawer));
        }
      }
    }
  };

  // Each element drawing a field's component, or under a field's handle, is a mount of each
  // component it is drawn in; one drawn in none the census reads, a field component read as a
  // value rather than drawn, or a field whose host keeps its draft nowhere the census reads, is a
  // mount it cannot place.
  const placedMounts: Placed[] = [];
  for (const field of DRAFT_FIELDS) {
    if ("component" in field) {
      const comp = program.comps.get(field.component);
      if (comp === undefined) throw new Error(`${field.component} not found`);
      const props = [...readAddressProps(comp, field.homes), "key"].sort();
      for (const { element } of program.usesById.get(comp.id) ?? []) {
        const hosts = drawnIn(program, element);
        if (hosts.length === 0) {
          unread.add(`${where(element)}: <${comp.name}>, drawn by no component the census reads`);
        }
        for (const host of hosts) {
          const address = passedLines(element, host, props);
          placedMounts.push({
            address,
            element,
            host,
            naming: field.sendName,
            upTo: field.upTo,
            walked: walkUp(program, element, host),
          });
        }
      }
      for (const ref of moduleRefs(program, comp.id)) {
        unread.add(`${where(ref)}: ${comp.name}, read as a value, not drawn as an element`);
      }
      continue;
    }
    const decl = declOf(program, field.hook);
    const fn = decl === undefined ? undefined : componentFunction(decl);
    if (decl === undefined || fn === undefined) throw new Error(`${field.hook} not found`);
    const hook = field.hook.slice(field.hook.lastIndexOf("#") + 1);
    const props = readAddressProps({ fn, mod: modOf(program, decl) }, field.homes);
    for (const element of handled(program, field.handle)) {
      const shown = `<${text(tagOf(element) as ts.Node)} ${field.handle}>`;
      const hosts = drawnIn(program, element);
      if (hosts.length === 0) {
        unread.add(`${where(element)}: ${shown}, drawn by no component the census reads`);
      }
      for (const host of hosts) {
        const address = [
          ...passedLines(element, host, ["key"]),
          ...formLines(program, host, hook, props, field.formProp),
        ];
        if (address.every((line) => line.kind === "key")) {
          unread.add(
            `${where(element)}: ${shown} in ${host.name}, which hands ${hook} nowhere the census can see`
          );
        }
        placedMounts.push({
          address,
          element,
          host,
          naming: field.handle,
          upTo: field.upTo,
          walked: walkUp(program, element, host),
        });
      }
    }
  }
  const mounts = mountNames(placedMounts);
  const items: TreeItem[] = [];
  for (const mount of mounts) {
    unreadAbove(mount.walked, mount.name);
    const lines: Item[] = [...mount.address];
    const carried = new Set<string>();
    for (const line of lines) {
      for (const name of propsRead(line)) carried.add(name);
    }
    for (const item of mount.walked.items) {
      for (const name of propsRead(item)) carried.add(name);
      addLine(lines, item);
    }
    for (const line of lines) {
      if (!isTreeKind(line.kind)) continue;
      items.push({
        at: line.at,
        expression: line.expression,
        host: line.unit.name,
        kind: line.kind,
        mount: mount.name,
        mounts: [mount.name],
      });
    }
    climb(mount.host.id, carried, mount.name, mount.upTo);
  }
  // An entry of UNFOLLOWED_DRAWINGS that no climb stopped at holds nothing the census needs: its
  // component is drawn where the census now sees it, or above no mount.
  for (const id of Object.keys(UNFOLLOWED_DRAWINGS)) {
    if (unfollowedReached.has(id)) continue;
    const why =
      (program.usesById.get(id) ?? []).length > 0 || routePaths.has(id)
        ? "the census now sees it drawn"
        : "no climb reaches it";
    unread.add(
      `${id}: an entry of UNFOLLOWED_DRAWINGS (composer-census/trees.ts), but ${why}: take it off the list`
    );
  }
  // Read once every mount has climbed, since a later mount's climb adds itself to a place an
  // earlier one already reached.
  const allEdges = [...edges.values(), ...routePlaces.values()].flatMap((places) => [
    ...places.values(),
  ]);
  for (const edge of allEdges) {
    for (const line of edge.lines) {
      if (!isTreeKind(line.kind)) continue;
      items.push({
        at: line.at,
        expression: line.expression,
        host: line.unit.name,
        kind: line.kind,
        mount: edge.child.name,
        mounts: [...edge.hosts],
      });
    }
  }
  return { edges: allEdges, items, mounts, program, unread: [...unread] };
}
