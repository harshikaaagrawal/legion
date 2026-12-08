# Edits allowed in a copied file

A file under `src/` is a copy when the `sjawhar/proof-sdk` fork's commit 24a5fc94915cda5704897c497af6312c140db40d holds it at the same path; `src/directive-factories.ts` and `src/html-flow.ts` are copies from micromark (below), and the rest are legion's own.
That commit stays the audit source when the upstream pin (`docs/upstream.md`) moves.
The copies keep their MIT license (`LICENSE`), as do the declarations the upstream tarball packs beside the fork's sources; legion's own files, `scripts/` and `tests/` are Apache-2.0.

A file copied from the fork differs from its counterpart only by the kinds of edit below, and by no others.
Its record under `copies/diffs/` holds that difference, and `bun run check:copies` holds the copy to it (below, "The copies check"): every hunk of a record is one of these kinds.
Biome formats, lints and organizes the copies as it does every file of `src/`, and the check formats both sides of a copy before it compares them, so a format change is never a difference.

1. The import specifiers of upstream modules.

2. `bun test` registration in the copied suites: `src/tests/harness.ts` replaces each file's own `test()` tally and its `process.exit` tail.

3. `src/tests/headless-no-dom.test.ts` imports `../lib-headless.js` in place of the fork's built `dist/headless.js`; its banner, the comment beside that import and the case's name follow.

4. `src/editor/schema/block-ids.ts` extends the upstream code-block and frontmatter schemas itself (`codeBlockSchemaExt`, `frontmatterSchema`) and reads `withDomAttributes` from `./dom-attributes`.

5. `src/editor/schema/block-ids.ts`'s default id generator is `uuidV4` from `./uuid`, in place of `crypto.randomUUID`.

6. The copy-attributes fix in `src/block-schema.ts` and `src/tests/block-schema.test.ts`: `typedBlockSpec` moved out of `blockSchemaPlugins`'s `$nodeSchema` callback and exported, `attributeText` lifted out of `markdownAttrs`, the new `domAttributeName`, `domAttrs` and `parsedDomAttrs`, the parse rule's `getAttrs` and `contentElement`, the `withDomAttributes` wrapper on `toDOM`, and the suite's cases for all of it.

7. `src/lib.ts` installs its peer cursors through `collabCursorPlugin` from `./collab-cursor-plugin` instead of calling `yCursorPlugin` itself.
    It builds the editor a batch of top-level blocks at a time through `./progressive-build`: `constructProofEditor` builds it hidden and empty, its construction's `bind` fills it, `createProofEditor` runs the two back to back, and the options and handle members that build needs (`beforeBuild`, `betweenBatches`, `onBatch`, `reveal`) are new; the peer cursors go in a task of their own once the binding has adopted the build.
    Right after the view exists it puts the editable in the box of `./view-container` (`keepTheEditableInItsBox`), so a change of the plugin set leaves the editable, and the reader's focus, where they are.

8. `src/lib.ts` installs `trailingNewlineInputPlugin` from `./trailing-newline-input`.

9. `src/lib.ts` installs `recordMarkHistoryPlugin` from `./record-mark-history`.

10. `src/lib.ts` routes `removeMark` and the new `retypeMark` through `./record-mark-retype`.

11. `src/lib.ts` installs `editorHighlightsPlugin`, routes `setActiveMarks`, `setActiveBlocks`, the pulses of `focusMark` and `focusBlock`, and the handle's new `setBlockMarks` through `./editor-highlights`, and re-exports `BlockMark` from `./display-decorations`.

12. `src/lib.ts` installs `editorChangeDecorationsPlugin`, routes the handle's new `setChangeDecorations` through `./editor-change-decorations`, and re-exports `ChangeDecorations`, `TextDecoration` and `BlockWidget` from `./display-decorations`.

13. `src/lib.ts` installs `referenceDecorationsPlugin`, routes the handle's new `setReferences` through `./reference-decorations`, and re-exports its `EditorReferences`, `ReferenceCandidate` and `ReferenceTarget`; `src/lib.css` holds the rules that draw a reference's title on one line, cut with an ellipsis, and hide the stored text under it.

14. `src/dispatch-marks.ts`'s `dispatchAsk` schema declares `excludes: ''`, so two readers' asks may cover the same text; `removeAskMark` removes that mark's instance by id, not every `dispatchAsk` over its range, and the parse runner closes its own span of nested asks, not every open ask.

15. `src/dispatch-mark-events.ts` reads the mark a click or a hover names from `./record-mark-target` instead of taking the innermost mark span.

16. `src/dispatch-action-bar.ts`'s Comment, Suggest and Ask buttons and its exported `commentOnSelection` take one path, `ActionBarController.act`, which marks nothing for an empty or stale range or a read-only view, and `src/lib.ts` exposes `commentOnSelection` on the handle.

17. Comments on a read-only document.
    `src/lib.ts`'s `readOnly` option and `setReadOnly` give way to the `access` option and `setAccess` (`'edit' | 'comment' | 'read'`), which make the view editable for `'edit'` alone and hand the mode to the bar's own `setAccess`.
    The bar hides itself on a read-only view unless its access is `'comment'` and the selection holds text, and then offers Comment alone, which writes no mark and reports a `quote-comment` action with the selection's range.
    The bar's touch focus loss (`editorLostFocus`) hides it on an editable view alone.
    `src/dispatch-marks.ts`'s `MarkAction` carries the `quote-comment` kind.
    `src/tests/dispatch-action-bar-position.test.ts`'s view double declares `editable: true`, its element double declares `hidden`, and it has a case for a touch view that turns read-only with comment access after losing focus.

18. `src/block-schema.ts` exports `typedBlockRefusal`, the refusal `visit` throws, and `src/lib-headless.ts`'s `readOnly` option reads typed blocks through `remarkReadOnlyDirectives` from `./read-only-directives` in place of `remarkTypedBlocks`, as the `'readOnly'` mode of the parse list's typed-block step (59).

19. `src/lib-headless.ts` takes `renderBlock` and passes it through `createProofSchema` to `blockSchemaPlugins`, as `src/lib.ts` passes it directly, and re-exports `HostBlockRenderer`, with the case in `src/tests/block-schema.test.ts` that a host drawing keeps the block's copy attributes.

20. `src/block-schema.ts`'s `remarkTypedBlocks` reads its source through `markdownSource` from `./typed-block-drawing`, and `src/lib-headless.ts`'s default mode runs `remarkUnfitTypedBlocks` after `remarkTypedBlocks`, as the `'strict'` mode of the parse list's typed-block step (59).

21. Asks whose content breaks the ask's rule.
    `src/lib.ts` installs no `typedBlockRemarkPlugin`: its typed-block step is `remarkLiveTypedBlocks` from `./read-only-directives`, the `'live'` mode of the parse list's typed-block step (59), after the mark plugins.
    `src/lib.ts` calls `relaxAskContentCheck(schema)` from `./ask-content` before it binds the shared document, and installs `./ask-content-plugin`'s `keepUnselectedAskBlocks` (`.use(keepUnselectedAskBlocks)`) and its `brokenAskInputGuards` through the view's direct props, composed as kinds 65 and 66 describe.
    `src/lib-headless.ts` builds its schema through `createProofSchema` (`./proof-schema.ts`), which calls `relaxAskContentCheck` after building the schema, and `src/lib-headless.ts`'s `parseMarkdown` and `readOnly` comments name the live editor's step.
    `src/lib-remark-directive-plugin.ts` drops `typedBlockRemarkPlugin`.
    `src/typed-block-commands.ts`'s `retype` and `canRetype` take the body through `retypedBody`, which requires the typed node's content to match it, so a block is never retyped into an ask it cannot be.

22. `src/lib-remark-directive-plugin.ts` registers `directiveContainerSyntax` from `./directive-container` in place of micromark-extension-directive's flow container; `containerDirectiveSyntax`, that package's import and the `micromark-util-types` import it needed are gone, and the plugin's doc comment says which construct it registers.

23. `src/block-schema.ts`'s default mode refuses a `:::name{...}` paragraph line standing inside `maxDirectiveNesting` directives (imported from `./directive-container`), an opener the tokenizer left as text: `rejectUnsupportedDirectiveSyntax` counts the `containerDirective` nodes around each paragraph, and `unsupportedDirectiveReason` takes that count.

24. `src/directive-factories.ts` joins micromark-extension-directive 4.0.0's `lib/factory-name.js`, `lib/factory-label.js` and `lib/factory-attributes.js` into one module, in that order, each after a comment naming its file, under the package's MIT notice, with the three files' imports in one block at the top and each JSDoc `@import` an `import type`.

25. `src/lib.ts` installs `mermaidCodeBlockPlugin` from `./mermaid-code-block-view` in place of upstream's `mermaidDiagramsPlugin` and takes the host's `drawMermaid` option (typed `MermaidDrawer`, imported from `./mermaid-svg`) for it, and `src/lib.css` drops its `.proof-mermaid-svg` rules, which that view's shadow-root sheet carries.

26. The `block[]` attribute kind, which reads, writes and checks its values through `./block-pointers`.
    In `src/block-schema.ts`: `BlockAttributeKind` gains `block[]`, `BlockAttributeSchema` gains `targets`, `validateBlockSchema` refuses `targets` on any other kind and a `parent` (`PARENT_ATTRIBUTE`, imported from `@legion/contracts`) that is no `block[]` attribute, and `parseAttribute`'s `block[]` case calls `parseBlockPointers` and `attributeText`, with its one conditional expression written as statements, joining the pointers with one space.
    In `src/typed-block-commands.ts`: `TypedBlockCommandContext.documentRef`; `validateValue`'s `block[]` case calling `@legion/contracts`' `blockPointersProblem`, then its `parentProblem`, which refuses a parent holding more than one reference; `findBlock` moved to `./block-pointers`, which returns the first holder of a repeated id; and `insert`, `retype` and `setAttributes` building their transaction first and handing it, with the block it replaces or changes, to `dispatchUnlessRefused`, which throws `blockPointerRefusal`'s refusal before it dispatches, so a refused command leaves the document unchanged.
    `blockPointerRefusal` treats that block's pointers as already held only when its type is unchanged.
    In `src/lib.ts`: `CreateProofEditorOptions.documentRef`, passed to `createTypedBlockCommands`.
    In `src/tests/block-schema.test.ts`: the imports of `DISPATCH_BLOCK_POINTER_VALUES`, `EditorState`, `createTypedBlockCommands` and `validateBlockSchema`, `planTaskSchema`, and the suite's five cases for the kind, the shared table's and the plan task command's driven by `DISPATCH_BLOCK_POINTER_VALUES`.

27. The manifest's `since` and `creatable_since`, read by `src/block-schema.ts`, `src/typed-block-commands.ts` and `src/lib.ts`.
    The `BlockSchema` types name the manifest's nodes and marks and each element's numbers.
    A block the editor makes takes no default of an attribute the editor may not create yet (`typedBlockSpec`'s `version`).
    Such an attribute holds `null`, which y-prosemirror leaves out of the element it writes, where `undefined` would be written as a key with no value, and so does a staged attribute (one whose `creatable_since` is above its `since`) with no default once the editor may create it, so that a build which does not read it is given no key for it (`writtenDefault`, read by `schemaAttrs` and `directiveAttrs`).
    The markdown a block writes leaves out an attribute that holds `null` (`markdownAttrs`).
    The commands offer, insert, retype into and write only the typed blocks, attributes and enum values the editor may create (`creatable`, `creatableValue`).
    `src/lib.ts`'s `installCreationGate` makes a markdown parse through `parserCtx` (a text/plain paste, a suggestion's accept) and an editable editor's `setMarkdown` throw for content holding a node, mark, typed block, attribute or enum value the editor may not create yet (`assertCreatable`), and puts `creatableDomParser` in `schema.cached`, so an HTML paste or drop reads no such node or mark, and `parsedDomAttrs` reads no typed block's section holding such an attribute or value.
    A read-only editor's `setMarkdown`, the collab sync and the headless engine still read all of them.

28. Editors that write no marks of Proof's own.
    `src/lib.ts`'s `proofMarks` option (true by default): set to `false`, the editor installs neither `authoredTrackerPlugin`, nor `markPopoverPlugin` and `arrowCommentPlugin`, nor `dispatchActionBarPlugin`, and registers no popover hook.
    So it offers no Comment, Suggest or Ask on a selection and writes no mark from one, records no authorship on what a person types, and its `commentOnSelection` answers false; `CreateProofEditorOptions` and `commentOnSelection`'s comment say so.
    Dispatch sets it for a priority's description, which it saves as markdown; `tests/proof-marks.test.ts` holds both settings.

29. A bare `dispatch://` address is read whole by the headless engine and by the live editor's paste and `setMarkdown`: `remarkKeepAddressesWhole` from `./whole-addresses` runs right after remark-gfm, as a plugin of the parse list that both copies register (59).

30. Annotations, casts and assertions that make a file type-check, each of which erases before runtime.

31. `src/lib.ts` imports `linkSchema` from `@milkdown/preset-commonmark` and uses it right before `commonmark`, with a comment saying why, and `src/lib-headless.ts` gets the same `linkSchema`-first order and `new Set(plugins)` deduplication loop through `createProofSchema` (`./proof-schema.ts`), so `link` is the schemas' first mark and a link whose words hold a mark is drawn as one anchor that holds them.

32. `src/lib-headless.ts`'s markdown writer (`serializeProcessor`) installs `remarkWithoutEmptyTexts` from `./without-empty-texts` after `remarkStringify`, with a comment saying why, so the headless engine writes a link that opens a marked run back as the same words.

33. The order of each file's `import` and `export … from` declarations, of the names each one lists, and the blank lines between them, as Biome's assist (`organizeImports`) sets it.

34. `src/lib-remark-directive-plugin.ts` writes each of its three `(data.X ??= []).push(…)` as `if (!data.X) data.X = [];` and then `data.X.push(…)`, as Biome's `lint/suspicious/noAssignInExpressions` asks.

35. `src/lib.css` keeps both `white-space` declarations of `.milkdown .editor.ProseMirror`, `pre-wrap` being the fallback of a browser without `break-spaces`, under a `biome-ignore lint/suspicious/noDuplicateProperties` comment that says so.

36. `src/tests/block-ids.test.ts` writes the body of each `forEach` callback in braces, so that it returns nothing, as Biome's `lint/suspicious/useIterableCallbackReturn` asks.

37. `src/lib-remark-frontmatter-plugin.ts`'s `libraryRemarkFrontmatterPlugin` carries no `MilkdownPlugin` annotation, and that type's import from `@milkdown/ctx` is gone: `$remark` answers a pair, its options' context and its plugin, which is no one `MilkdownPlugin`, so the file type-checks without it.

38. Soft breaks read as lines.
    `src/dispatch-soft-breaks.ts` adds `remarkSoftBreakAsLine`, which splits a text node at each soft break around a `break` node (`splitSoftBreaks`).
    `src/lib-headless.ts`'s `parseMarkdown` takes a `softBreaks` policy (`SoftBreaks`, `'space'` by default), whose `'line'` installs it through the parse list's soft-break step (59), with a parser built for each policy (`buildParser`).
    `src/tests/soft-break-import.test.ts` has the case for `'line'`.

39. A reference-style link reads as the inline link its definition gives: `remark-inline-links` runs after `remarkHtmlBlockParagraphs` in `src/lib-headless.ts`'s parse, as a plugin of the parse list that `src/lib.ts` registers too (59), in place of the commonmark preset's own registration of it.

40. Raw HTML.
    `remarkStrictHtmlFlow` after the directive plugin and `remarkHtmlBlockParagraphs` after the mark plugins, both from `./html-blocks`, run in `src/lib.ts`'s parse and in `src/lib-headless.ts`'s, as plugins of the parse list (59): a complete HTML tag opens no block while it interrupts (`src/html-flow.ts`), and a block of HTML reads as a paragraph of its characters.
    `src/lib-headless.ts`'s `parseMarkdown` takes a `rawHtml` policy (`RawHtml`, `'refuse'` by default), whose `'text'` installs `remarkRawHtmlAsText` from `./raw-html` through the parse list's raw-HTML step (59), so an HTML comment draws as nothing.

41. Marks on inline leaves, and links inside links.
    Each document that `src/lib-headless.ts`'s `parseMarkdown` answers, and each that `src/lib.ts`'s `parserCtx`, `setMarkdown` and `setDocumentJSON` read, goes through `withoutLeafMarks` from `./editor/schema/leaf-marks`, so no inline leaf carries a mark.
    `remarkHoistNestedLinks` from `./nested-links` runs in `src/lib-headless.ts`'s parse and in `src/lib.ts`'s, as a plugin of the parse list (59), so a link inside a link label stands beside the runs around it.

42. A refused parse leaves no broken parser behind: `src/lib.ts`'s `installSelfHealingParser` puts a parse in `parserCtx` that builds its `ParserState` again after one throws, and `src/lib-headless.ts`'s `parseMarkdown` drops the parser of a policy whose parse threw; the doc comments of both say why.

43. `src/lib-headless.ts`'s `milkdownMarkOpens` counts the marks its parse has opened, through `countMarkOpens` and `withCountedRunner` on each node and mark spec of its schema, for `tests/dispatch-marks.test.ts`.

44. `src/dispatch-marks.ts`'s `normalizeSplitDispatchSpans` and `visit` read each child once and write a parent's children back once (`writeBack`), rather than splicing for each child they move or read.

45. A record mark's placement.
    `src/dispatch-marks.ts`'s `RecordMarkPlacement`, which the selection bar's `MarkAction` carries as `placement`, and which `src/dispatch-action-bar.ts`'s `runAction` reads with `placementOf` from `./record-mark-retype`.
    `src/lib.ts`'s handle's new `remarkMark`, which writes a fresh mark through that module's `remarkRecordMark`, and its re-exports of `RecordMarkPlacement`, `RemarkOutcome` and `RemarkRefusal`.

46. Block ids stamped where an edit changed the document.
    The block-id plugin, which `src/editor/schema/block-ids.ts` held and `./block-ids-plugin.ts` holds now (62), keeps, as its state, how many blocks carry each id (`BlockIdCounts`, `countEveryBlock`, `adjustCount`), reads and stamps only the spans a batch changed (`changedSpans`, `diffSpans`, `mergeSpans`, `forEachInSpans`, `OUTSIDE`), and reports the nodes it read (`setBlockIdVisitCounter`, and `read` in its meta); its doc comments say so.
    `src/tests/block-ids.test.ts` has the case of a batch that deletes a block and copies another.

47. `src/lib.ts`'s handle's new `setDocumentJSON`, which reads a document another reader built through `./document-json`, and its re-exports of `DocumentJSON` and `DocumentMarkJSON`.

48. A destroyed handle.
    Each write on `src/lib.ts`'s handle, the typed-block commands' among them, does nothing once its view is destroyed, and answers so where it answers.
    `destroy` destroys the view before the editor, answers the editor's own teardown as a promise, and does nothing again after its first call; the handle's doc comment says so.

49. `src/lib.ts`'s `focusMark` and `focusBlock` scroll without animation (`FOCUS_SCROLL`), with comments saying why.

50. The reference picker.
    `src/lib.ts` installs `referencePickerPlugin` and routes the handle's new `setReferencePicker` and `insertReference` through `./reference-picker`, and re-exports `EditorReferencePicker`, `ReferenceInsertion`, `ReferencePickerCaret`, and `OfferedReference` from `./reference-decorations`.
    `src/lib.css` caps a reference in a table cell at `24em`, and draws one that opens no page, a `span`, with the cursor of the words around it.

51. `src/lib.ts` installs `caretAfterTypingPlugin` from `./caret-after-typing`, and the install of its peer cursors waits out the reader's composition (`afterTheComposition`) and reads the page first (`readThePage`), both from `./progressive-build`.

52. `src/lib.css` holds the rule that ends a peer's caret label at the caret (`.proof-collab-cursor__label--inward`), which `./collab-cursor-plugin` puts on a label that would pass the end of its box.

53. Readings, and the ask node that holds an ask's answer.
    In `src/block-schema.ts`: the `ask` attribute kind, read through `askReferenceProblem` from `./block-pointers`; a type's `parents`, which `validateBlockSchema` checks, and which put the type in no node group but after the content of each parent it names (`admittedAfterContent`, `typedBlockContent`, `TypedBlockSpecContext`); an attribute whose `markdown` is false, which markdown neither carries nor sets; a server attribute, which holds no default (`writtenDefault`); and a paste of a typed block naming something of another issue than the document's, which is not read as that block (`otherIssueRefusal`, and `blockSchemaPlugins`' `documentRef`).
    In `src/typed-block-commands.ts`: `validateValue`'s `ask` case, `dispatchUnlessRefused`'s `otherIssueRefusal`, and a block menu that offers no type naming parents.
    In `src/lib.ts`: the comment on `documentRef` naming `otherIssueRefusal`, and the pass of `documentRef` to `blockSchemaPlugins`.
    In the suites: `src/tests/block-schema.test.ts`'s cases for the ask attribute, the attribute markdown never carries, the reading, the ask or decision holding readings, and the refusal of another issue; and `src/tests/typed-block-commands.test.ts`'s insert case, whose ask holds no `state`.

54. `src/block-schema.ts` re-exports the `BlockSchema` types from `@legion/contracts` in place of declaring them, with a comment saying why.

55. `src/lib-remark-directive-plugin.ts` calls `boundBlockNesting()` from `./block-nesting` as it loads, and its comments say why.

56. `src/lib.ts` re-exports no `setBlockIdGenerator`, and `src/editor/schema/block-ids.ts`'s comment on it names this package's tests as its callers: no fixture generator of this repository calls it.

57. `src/tests/typed-block-commands.test.ts`'s case that `retypeBlock` leaves a block whose body the typed block's content rule refuses as it is (21's `retype`).

58. `src/lib.ts` installs `clipboardPastePlugin` from `./clipboard-paste`, the paste behaviour a patch of `@milkdown/plugin-clipboard` used to hold, right before `gfm`, with a comment saying why: its paste handler answers before the gfm preset's table plugins and Milkdown's clipboard plugin.

59. One list of remark plugins.
    `src/lib.ts` and `src/lib-headless.ts` register every remark plugin of their parse from the one list of `./remark-plugins`, legion's own, in its order, so the live editor and the headless engine read a body alike, and import none of the plugins the list registers.
    `src/lib.ts` uses `commonmark` and `gfm` without the remark plugins Milkdown registers in them, each `$remark` whole, its options' context with it, so the paragraph's writer writes an empty paragraph and an empty cell as the headless engine writes them (`PRESET_REMARK_PLUGINS`, `commonmarkPreset` and `gfmPreset`), registers `milkdownRemarkPlugins` once, right after `gfm`, in place of its `$remark` plugins (`remarkProofMarksPlugin`, whose import from `proof-sdk-upstream` is gone, `remarkDispatchMarksPlugin`, `libraryRemarkFrontmatterPlugin`, `libraryRemarkDirectivePlugin` and the typed-block step), with the soft-break step's `'inline'` mode, which reads a soft break as the commonmark preset's `remarkLineBreak` did, and parses in `setMarkdown` through a processor of its own from `applyParseRemarkPlugins` over `unified().use(remarkParse)` in place of a copy of `remarkCtx` with `remarkSoftBreakAsSpace`, each with a comment saying why.
    `src/lib-headless.ts`'s `buildParser` registers the list through `applyParseRemarkPlugins` in place of its chain of `.use(...)` calls and its policy branches, and its `serializeProcessor` registers the list's syntax extensions through `applySerializerRemarkPlugins`, in the list's order, in place of remark-gfm, remark-frontmatter and `remarkContainerDirectives`, each with a comment saying why.
    `src/dispatch-soft-breaks.ts`'s comment on `isSoftBreak` says that the one list's soft-break step is either that transform or `remarkLineBreak`'s reading (`'inline'`), never both, so where the transform runs a soft break is a line ending in a text node.
    `src/lib-remark-directive-plugin.ts` drops `libraryRemarkDirectivePlugin` and its `$remark` import, and `src/dispatch-marks.ts` drops `remarkDispatchMarksPlugin` and the `$remark` of its import from `@milkdown/kit/utils`: the list registers the plugins the two wrapped, `remarkContainerDirectives` and `remarkDispatchMarks`, and nothing reads either wrapper.
    `src/lib-remark-frontmatter-plugin.ts` keeps `libraryRemarkFrontmatterPlugin`, which nothing registers either, so that the file stays one of the 23 copies.

60. A load repairs no table.
    `src/lib.ts` puts `proofTableEditingPlugin` from `./table-editing`, legion's own, in `gfm`'s place of `tableEditingPlugin`, and its `setMarkdown` and `setDocumentJSON` set that module's `DOCUMENT_LOAD_META` on the transaction that loads their document, each with a comment saying why: prosemirror-tables' `fixTables` waits for a table's first edit.

61. `src/lib.ts` calls `configureListTab` from `./list-tab` beside `configureDispatchLinks` to remove only Tab and Shift-Tab from the commonmark preset's `listItemKeymap`, and installs `listTabPlugin` after the reference picker.

62. The collab-free display entry (`@legion/proof-editor/display`).
    `src/editor/schema/block-ids.ts` keeps the schema half and `withBlockIds`, and drops the ProseMirror plugin half and its `y-prosemirror` import, which move to `./block-ids-plugin.ts`; `src/tests/block-ids.test.ts` and `src/tests/typed-block-commands.test.ts` import `createBlockIdsPlugin` from `../editor/schema/block-ids-plugin.js`.
    `src/lib-headless.ts` builds its schema through `createProofSchema` (with `MarkdownParsedSpec`) from `./proof-schema.js` instead of calling `Editor.make()`, and imports and re-exports `SoftBreaks` and `RawHtml` from `./markdown-policies.js`.
    `src/lib.ts` imports `blockIdPlugins` from `./editor/schema/block-ids-plugin` and `brokenAskInputGuards` and `keepUnselectedAskBlocks` from `./ask-content-plugin`, with the two comments beside their installation naming `./ask-content-plugin.ts`.

63. What Dispatch's editor widget module and its node views take from the editing entry (`.`), so that the web app imports no editor library itself.
    `src/lib.ts` re-exports `DOMSerializer` and `ProseMirrorNode` from `./display`, `TextSelection` from `@milkdown/kit/prose/state`, `EditorView`, `NodeView`, `NodeViewConstructor` and `ViewMutationRecord` from `@milkdown/kit/prose/view`, and Yjs's `Doc` as `YDoc`.
    It re-exports legion's own `createProofDoc` from `./proof-doc`, `holdEditsToBlock` from `./block-edit-hold`, and `AnchoredBlockView`, `askBlockEditingPlugin`, `editingAskBlockPos`, `portalSlot`, `readingsInOpenAsks`, `readingsInOpenAsksPlugin`, `SlottedBlockView`, `AnchoredBlock`, `AnchoredBlockHost` and `AskStateOf` from `./typed-block-views`.

64. `src/directive-factories.ts`'s `valueUnquoted` stands between a `jscpd:ignore-start` mark, whose line says why, and a `jscpd:ignore-end` mark: micromark repeats `shortcut`'s code there, and the clone gate (`bun run check:clones` in `packages/dispatch`) reads a repeat of 50 tokens and 5 lines as a new copy unless it is marked.

65. The insert menu, the table menu, the table repair and the pending picture.
    `src/lib.ts` calls `relaxTableContentCheck(schema)` from `./table-repair` after `relaxAskContentCheck` and before binding the shared document, and installs `.use(tableRepairPlugin)`.
    It installs `.use(tableMenuPlugin)`, `.use(insertMenuPlugin)` and `.use(fileIntakePlugin)`.
    The direct `handleKeyDown` asks `menuKeyDown` before shared Undo and the ask guard.
    The handle adds `setInsertHost`, `resolvePendingPicture` (using the editor's `parserCtx`), `removePendingPicture` and `insertPendingPicture`.
    `src/lib.ts` re-exports `EditorInsertHost`, `FileInsertion`, `PendingPicture` and `RetryPlace`.
    `src/lib.css` positions and styles the editor menu and its gutter buttons.

66. Shared Undo in `src/lib.ts`, through `./shared-undo`.
    `CreateProofEditorOptions.undo` defaults to `'local'`; `'shared'` installs `sharedUndoBatchPlugin` and composes the direct `handleKeyDown` and `handleDOMEvents.beforeinput` props to give shared Undo priority over the ask guards.
    In `adopt`, the editor makes its `EditorUndoManager`, passes it to `yUndoOpts` immediately before connecting, and then moves the collab plugins to the front of the view and `prosePluginsCtx`.
    The handle's `destroy` releases the manager after disconnecting the collab service.

67. `src/lib.ts` installs `sublistOnMarkerLineSchema` from `./empty-list-paragraph` right after the block-id plugins, and `src/lib-headless.ts` gets it right after the block-id schemas through `createProofSchema` (`./proof-schema.ts`).
    `sublistOnMarkerLineSchema` keeps block ids and writes a list item that opens with an empty paragraph and holds a sublist next without that paragraph, so the sublist's first line goes on the item's marker line, as the Go renderer writes it.
    It does so only where that line can interrupt a paragraph: the sublist is a bullet list or an ordered list starting at 1, and the first line of its first item holds more than list markers.
    It writes a task whose first child is an empty paragraph and whose second child is a bullet list or an ordered list as a plain item, which that rule then takes as any other item: a task's box cannot stand before a line break, no Markdown reads an empty task back as a task, and the Go renderer writes an empty task as a plain empty item and refuses one that holds more.
    It writes every other task as the preset writes it.
    Both files also give their markdown writer that module's `nonInterruptingSublistJoin` as a `join` rule beside its `handlers`: `src/lib.ts` in `remarkStringifyOptionsCtx`, `src/lib-headless.ts` in `serializeProcessor`'s remark-stringify options.
    It writes one blank line after a list item's paragraph that holds text, when the block right after that paragraph is a list that cannot interrupt it: an ordered list starting at a number other than 1, or a list whose first item still opens with an empty paragraph followed by nothing or by a list (an item that `sublistOnMarkerLineSchema` writes on its marker's line reaches remark without that paragraph).
    The block before the list must be that paragraph itself, not a list or a quote that ends in one, which the Go renderer's `blockEndsInParagraph` also takes.
    The blank line makes the sublist read back as a list and not as more of the paragraph.

68. `src/lib.ts` installs `codeHighlightingPlugin` from `./code-highlighting-plugin`, passes the host's optional `highlightCode`, and re-exports only the `CodeHighlighter` and `CodeToken` types from `./code-highlighting`.
    It colours code with view decorations, without changing document nodes.
    `src/lib.css` replaces the unused Prism token rules with the foreground-only `.proof-code-token` rule.
    Dispatch owns the language table, Shiki worker, request queue and read-only styles.

69. `src/lib.ts` installs `caretThroughTheirChangesPlugin` from `./caret-through-their-changes`.

70. `src/lib.ts` installs `caretBeforeEnterPlugin` from `./caret-before-enter`.

71. `src/dispatch-action-bar.ts` offers Define beside Comment, Suggest and Ask where the host passes `onDefine`, on every access and only for a selection that holds text: it writes no mark, calls `onDefine` through `ActionBarController.act` and keeps the bar hidden over that selection until it changes; `positionBar` keeps the bar inside the editor's own column where it fits there; and its exported `defineSelection`, which `src/lib.ts` exposes on the handle beside its `onDefine` option, takes the same path, with `tests/define-selection.test.ts` holding both.

## The two micromark copies

`src/directive-factories.ts` and `src/html-flow.ts` have no counterpart in the fork.
Each function of `src/directive-factories.ts` differs from its source in micromark-extension-directive 4.0.0 (its snapshots under `copies/sources/micromark-extension-directive-4.0.0/`) by the join, the type annotations and casts, the order of its imports (33) and the marks around `valueUnquoted` (64) alone.
`src/html-flow.ts` differs from micromark-core-commonmark 2.0.3's `dev/lib/html-flow.js` (`copies/sources/micromark-core-commonmark-2.0.3/`) by the construct's name, the one line its notice quotes and the comment above that line, the import of `blankLine` from the package rather than a copy of it, the type annotations, and the order of its imports (33) alone.
Both sources are the files the packages published, before the repository's patches: `patches/micromark-core-commonmark@2.0.3.patch` changes neither.

## The copies check

`copies/` holds what the check reads, and no other tool reads it: Biome skips it (`biome.json`'s `files.includes`), as Knip does (`knip.jsonc`), and `.gitattributes` gives it the `vendored` class.
`copies/manifest.json` names each of the 23 copies, its source package and the revision of that source, the snapshot of each of its source files with that snapshot's sha256, and its record.
`copies/sources/` holds each source file byte for byte at its revision, beside its package's license: the fork's 21 files and `LICENSE` at commit 24a5fc94 (`copies/sources/proof-sdk-24a5fc94/`), and the micromark files as each package published them (`copies/sources/micromark-core-commonmark-2.0.3/`, `copies/sources/micromark-extension-directive-4.0.0/`).
Each snapshot is named as its source file with `.txt` after it, and the manifest's `snapshotPath` names it so, while its `upstreamPath` is the file's path in its package: `bun test src/tests tests`, the package's `test` script, reads each argument as a part of a path, so it ran each `*.test.ts` snapshot under `copies/sources/proof-sdk-24a5fc94/src/tests/` as a suite of its own while the snapshots kept their own names.
`copies/diffs/` holds each copy's record, at the copy's path with `.patch` after it: three header lines, `# copy:`, `# source:` and `# revision:`, then the unified diff from the formatted source to the formatted copy, with three lines of context and path lines that name the copy.
The source of `src/directive-factories.ts` is its three files joined in the manifest's order, each after the manifest's `joinHeader`, a comment naming that file.

`bun run check:copies`, in `packages/proof-editor`, prints a line for each copy that names its source package, revision, source files and record, then how many copies it checked.
It fails, naming the copy, where the copy or one of its snapshots is missing, a snapshot is not the bytes whose sha256 the manifest pins, the record's header names another copy, source or revision than the manifest, or the diff of the copy is not the one its record holds, and then it says where the two part.
It fails too where the manifest names no copy (`UNKNOWN: checked 0 copies`), or one copy twice.
It formats both sides with the repository's own Biome (`node_modules/.bin/biome`) and the root `biome.json`, each as the copy's path, and diffs them with `git diff --no-index`: it fetches nothing and reads no installed package's source, so a patch of a dependency changes no source.
CI's `dispatch-ui` job runs it on each change to `packages/proof-editor` or `biome.json`, in its step `Check proof editor copies`.

After an edit of a copy, of a kind above, run `bun run check:copies --update` in `packages/proof-editor`: it rewrites the diff of each record whose copy changed, keeps the record's header lines, and refuses a record whose header does not match the manifest.
The rewritten hunks are part of the change, for its review to read against the kinds above; a hunk of no kind above is a new kind, added to this page in the same change.

To hold a copy to a new revision of its source, put that revision's bytes in the copy's snapshots, and write the revision into its manifest entry and into the `# revision:` line of its record; then run `bun run check:copies --init`, which writes each snapshot's sha256 into the manifest, and then `bun run check:copies --update`.
A new copy is an entry of the manifest and its snapshots, whose sha256 and record the same two commands write.
