//go:build !race

// The guard is static, as lock_level_test.go's is and for the reason given there: it reads the
// module's source, so the race detector adds nothing to it.

package api

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// The route census of the form gate (spec_form.go) holds only while every way to a person's
// approval passes one of its two call sites: an approval request opens or is handed back in
// requestApproval, the work both versions' route hands it (requestArtifactApproval at /api/v1,
// requestArtifactApprovalV2 at /api/v2), an approval in a person's name is judged in
// approvalDocuments, which gives the documents that approval covers, and a reopen or the repair
// pass opens a withdrawn request again in prepareRestoration, through docs.WriteRestoredAsks,
// which nothing else calls. Each writer of an approval in a person's name asks approvalDocuments:
// a person's review in queueApprovalReviews, and the carry of an approval in carryBreaksForm, the
// gate that writeCarriedReview asks. This test holds the code to that census.

// asksTable names asks as a statement may write it: bare, schema-qualified, quoted, or both, as
// reviewTable names artifact_reviews.
const asksTable = `(?:"?public"?\.)?(?:"asks"|asks\b)`

var (
	askInsertStatement = regexp.MustCompile(`\b(?:insert\s+into|merge\s+into|copy)\s+` + asksTable)
	askUpdateStatement = regexp.MustCompile(`\bupdate\s+(?:only\s+)?` + asksTable + `(?:\s+(?:as\s+)?[a-z_][a-z0-9_]*)?\s+set\s+`)
	// askOpenAssignment is an assignment of the set list that writes state open, or writes it from
	// a parameter, which can be open.
	askOpenAssignment = regexp.MustCompile(`(?:^|,)\s*(?:"?[a-z_][a-z0-9_]*"?\.)?"?state"?\s*=\s*(?:'open'|\$[0-9]+)`)
	// askSetListEnd is where an update's set list ends.
	askSetListEnd = regexp.MustCompile(`\s(?:where|returning|from)\s`)
)

// opensAsk reports whether one normalised statement opens an ask: an insert, a merge or a copy into
// asks, or an update of asks whose set list writes state open or writes it from a parameter.
func opensAsk(statement string) bool {
	if askInsertStatement.MatchString(statement) {
		return true
	}
	for _, match := range askUpdateStatement.FindAllStringIndex(statement, -1) {
		set := statement[match[1]:]
		if end := askSetListEnd.FindStringIndex(set); end != nil {
			set = set[:end[0]]
		}
		if askOpenAssignment.MatchString(set) {
			return true
		}
	}
	return false
}

// askOpeningWriters names every declaration of sources that writes a statement that opens an ask:
// the function that holds the statement's text, or the package-level constant or variable that
// holds it, mapped to its file. A pgx.Identifier literal naming asks, which a CopyFrom writes rows
// into, counts as a copy. The statements are read as the module scans read them
// (TestNoForUpdateOnOwnerTables), with constants in place.
func askOpeningWriters(sources []moduleSource, constants map[string]string) map[string]string {
	writers := map[string]string{}
	for _, source := range sources {
		pkg := source.file.Name.Name
		for _, declared := range source.file.Decls {
			switch declaration := declared.(type) {
			case *ast.FuncDecl:
				if declaration.Body != nil && opensAskIn(declaration.Body, pkg, constants) {
					writers[declaration.Name.Name] = source.path
				}
			case *ast.GenDecl:
				for _, spec := range declaration.Specs {
					value, ok := spec.(*ast.ValueSpec)
					if !ok {
						continue
					}
					for index, name := range value.Names {
						if index < len(value.Values) && opensAskIn(value.Values[index], pkg, constants) {
							writers[name.Name] = source.path
						}
					}
				}
			}
		}
	}
	return writers
}

// opensAskIn reports whether node holds the text of a statement that opens an ask, or a
// pgx.Identifier literal naming asks. Only a literal or a `+` chain is read as a statement: a bare
// name of a constant or a variable is the statement of that declaration, which names it, so the
// code that passes the name on is not named for it. A selector is walked into, since the receiver
// of a method chain (tx.QueryRow(ctx, `insert ...`).Scan) holds the call that carries the text.
func opensAskIn(node ast.Node, pkg string, constants map[string]string) bool {
	found := false
	ast.Inspect(node, func(visited ast.Node) bool {
		if found {
			return false
		}
		switch typed := visited.(type) {
		case *ast.Ident:
			return false
		case *ast.CompositeLit:
			if namesAsksIdentifier(typed) {
				found = true
				return false
			}
		case *ast.BinaryExpr:
			if typed.Op != token.ADD {
				return true
			}
			found = slices.ContainsFunc(sqlStatementsIn(typed, pkg, constants), opensAsk)
			return false
		case *ast.BasicLit:
			found = slices.ContainsFunc(sqlStatementsIn(typed, pkg, constants), opensAsk)
			return false
		}
		return true
	})
	return found
}

// namesAsksIdentifier reports whether literal is a pgx.Identifier naming asks.
func namesAsksIdentifier(literal *ast.CompositeLit) bool {
	selector, ok := literal.Type.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "Identifier" {
		return false
	}
	return slices.ContainsFunc(literal.Elts, func(element ast.Expr) bool {
		value, ok := element.(*ast.BasicLit)
		if !ok || value.Kind != token.STRING {
			return false
		}
		name, err := strconv.Unquote(value.Value)
		return err == nil && name == "asks"
	})
}

// moduleRelative is a source path from moduleSources (moduleRoot), relative to the module.
func moduleRelative(source string) string {
	return strings.TrimPrefix(filepath.ToSlash(source), "../../../")
}

// askOpeningWriterCensus is every writer that opens an ask, as the census in spec_form.go names
// them, by module-relative file. Every change of an ask's answer state goes through one writer
// (asks.Settle), whose one statement writes the state from a parameter (asks.Settled.Queue, named
// Queue here), so the restore of a withdrawn ask and of a retracted one are writers through it;
// askOpeningChangeCensus names the functions that hand it a change that can leave an ask open.
var askOpeningWriterCensus = map[string]string{
	"openApprovalAsk": "internal/dispatch/api/reviews.go",
	"Queue":           "internal/dispatch/asks/settle.go",
	"openAsk":         "internal/dispatch/api/asks.go",
	"createAskBlock":  "internal/dispatch/docs/ask_blocks.go",
	"writeAsks":       "cmd/dispatch-seed/write_items.go",
}

// askOpeningChangeCensus is every function that builds a change of an ask's answer state that can
// leave the ask open, for the one writer (Queue in askOpeningWriterCensus) to write, by the
// change's constructor and the function, mapped to its module-relative file: an issue's reopen
// writes a withdrawn ask open again (asks.Reopened, in docs.WriteRestoredAsks, which only
// prepareRestoration calls), settlement restores a retracted ask to the state it held before
// (asks.Restored, in restoreRetractedAsk), and the decisions step's catch-up states on an ask's
// node the state that a process of the release before recorded in the ask's event
// (asks.Recorded, in applyCaughtUpEvent).
var askOpeningChangeCensus = map[string]string{
	"asks.Reopened: WriteRestoredAsks":   "internal/dispatch/docs/ask_row.go",
	"asks.Restored: restoreRetractedAsk": "internal/dispatch/docs/ask_blocks.go",
	"asks.Recorded: applyCaughtUpEvent":  "internal/dispatch/docs/decision_step_catch_up.go",
}

// askOpeningChanges names each function of sources outside the asks package that builds a change
// of an ask's answer state that can leave the ask open: a call of asks.Reopened, asks.Restored or
// asks.Recorded, or a literal asks.Change, which can name any state, by the change and the
// function, mapped to its module-relative file.
func askOpeningChanges(sources []moduleSource) map[string]string {
	changes := map[string]string{}
	for _, source := range sources {
		if source.file.Name.Name == "asks" {
			continue
		}
		for _, declared := range source.file.Decls {
			function, ok := declared.(*ast.FuncDecl)
			if !ok || function.Body == nil {
				continue
			}
			ast.Inspect(function.Body, func(node ast.Node) bool {
				var selector *ast.SelectorExpr
				switch typed := node.(type) {
				case *ast.CallExpr:
					if called, ok := typed.Fun.(*ast.SelectorExpr); ok && slices.Contains([]string{"Reopened", "Restored", "Recorded"}, called.Sel.Name) {
						selector = called
					}
				case *ast.CompositeLit:
					if named, ok := typed.Type.(*ast.SelectorExpr); ok && named.Sel.Name == "Change" {
						selector = named
					}
				}
				if selector == nil {
					return true
				}
				if qualifier, ok := selector.X.(*ast.Ident); ok && qualifier.Name == "asks" {
					changes["asks."+selector.Sel.Name+": "+function.Name.Name] = moduleRelative(source.path)
				}
				return true
			})
		}
	}
	return changes
}

// approvalCallers is each call the gate's census rests on, by the functions that make it, one
// entry for each call: the api package's calls, and the docs package's writer of a person's review,
// the carry of an approval, beside its call of the form gate. A person's review is written through
// docs.QueueReview or a ledger's QueueReview (docs.Ledger), which hands the review's warning to the
// logger of the ledger's service; both count as docs.QueueReview(person). approvalDocuments is the
// one function that gives the documents an approval in a person's name covers and judges each, so a
// person's review and the carry's gate each call it, and nothing else judges such an approval. The
// restore writes the asks it opens again twice, the asks that are no approval request and then the
// requests that its judgment passes (prepareRestoration).
var approvalCallers = map[string][]string{
	"openApprovalAsk":           {"requestApproval"},
	"renewApprovalAsk":          {"requestApproval"},
	"docs.QueueReview(person)":  {"queueApprovalReviews"},
	"docs.WriteRestoredAsks":    {"prepareRestoration", "prepareRestoration"},
	"approvalDocuments":         {"carryBreaksForm", "queueApprovalReviews"},
	"refuseSpecForm":            {"approvalDocuments", "requestApproval"},
	"specFormOf":                {"getArtifactSpecForm", "prepareRestoration", "refuseSpecForm"},
	"docs: QueueReview(person)": {"writeCarriedReview"},
	"docs: gate":                {"writeCarriedReview"},
}

// formGateSetter is each place that sets the form gate of a document service (docs.API.SetFormGate),
// as formGateSetters names it: NewSpecForm alone, which builds the form a process judges with and
// sets the gate of its document service. The server's boot builds it once, and each backfill
// command builds it for the service it writes through, so a carry of either is judged by the roots
// the setting names. A second setter could set a gate of other roots, or leave a service with none.
var formGateSetter = []string{"internal/dispatch/api/spec_form.go: NewSpecForm"}

// formGateSetters names each use of a method named SetFormGate in sources, a call or a method
// value, by its module-relative file and the function that holds it, sorted. A use outside every
// function is named by its file alone.
func formGateSetters(sources []moduleSource) []string {
	var setters []string
	for _, source := range sources {
		for _, declared := range source.file.Decls {
			holder := moduleRelative(source.path)
			if function, ok := declared.(*ast.FuncDecl); ok {
				holder += ": " + function.Name.Name
			}
			ast.Inspect(declared, func(node ast.Node) bool {
				if selector, ok := node.(*ast.SelectorExpr); ok && selector.Sel.Name == "SetFormGate" {
					setters = append(setters, holder)
				}
				return true
			})
		}
	}
	slices.Sort(setters)
	return setters
}

// approvalCallerProblems names each call of approvalCallers that the api and docs packages of
// sources make from another function, or do not make from a function the census names.
func approvalCallerProblems(sources []moduleSource) []string {
	callers := map[string][]string{}
	for _, source := range sources {
		var callee func(*ast.CallExpr) string
		dir := path.Dir(moduleRelative(source.path))
		switch dir {
		case "internal/dispatch/api":
			callee = approvalCallee
		case "internal/dispatch/docs":
			callee = docsApprovalCallee
		default:
			continue
		}
		for _, declared := range source.file.Decls {
			function, ok := declared.(*ast.FuncDecl)
			if !ok || function.Body == nil {
				continue
			}
			// docs.QueueReview and the ledger's QueueReview (Ledger.QueueReview) are the writer of a
			// review, each handing it to queueReview with the logger its warning goes to: the census
			// names who calls that writer, not the writer itself. A docs declaration named QueueReview
			// is skipped only when it is that writer, the package function or the method whose
			// receiver is *Ledger; a QueueReview on any other receiver is a caller like any other.
			if dir == "internal/dispatch/docs" && function.Name.Name == "QueueReview" && isQueueReviewWriter(function) {
				continue
			}
			ast.Inspect(function.Body, func(node ast.Node) bool {
				if call, ok := node.(*ast.CallExpr); ok {
					if name := callee(call); name != "" {
						callers[name] = append(callers[name], function.Name.Name)
					}
				}
				return true
			})
		}
	}
	var problems []string
	for _, callee := range slices.Sorted(maps.Keys(approvalCallers)) {
		got := slices.Sorted(slices.Values(callers[callee]))
		if want := approvalCallers[callee]; !slices.Equal(got, want) {
			problems = append(problems, callee+" is called from "+strings.Join(got, ", ")+"; the census says "+strings.Join(want, ", "))
		}
	}
	return problems
}

// isQueueReviewWriter reports whether function, a docs declaration named QueueReview, is the
// writer of a review: the package function (docs.QueueReview) or the method whose receiver is
// *Ledger.
func isQueueReviewWriter(function *ast.FuncDecl) bool {
	if function.Recv == nil {
		return true
	}
	star, ok := function.Recv.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	ledger, ok := star.X.(*ast.Ident)
	return ok && ledger.Name == "Ledger"
}

// docsApprovalCallee is the entry of approvalCallers that call, in the docs package, makes, or "":
// a write of a review whose kind can be a person's (personsReview), through QueueReview, a ledger's
// QueueReview (Ledger.QueueReview), or the queueReview both hand on to, which a carry calls with
// its service's logger, and a call of the form gate a carry holds (gate).
func docsApprovalCallee(call *ast.CallExpr) string {
	var name string
	switch function := call.Fun.(type) {
	case *ast.Ident:
		name = function.Name
	case *ast.SelectorExpr:
		// A ledger's QueueReview: the docs package holds no other method of the name, so the
		// receiver need not be read.
		if function.Sel.Name == "QueueReview" {
			name = function.Sel.Name
		}
	}
	switch name {
	case "gate":
		return "docs: gate"
	case "QueueReview", "queueReview":
		if personsReview(call) {
			return "docs: QueueReview(person)"
		}
	}
	return ""
}

// approvalCallee is the entry of approvalCallers call makes, or "".
func approvalCallee(call *ast.CallExpr) string {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	switch selector.Sel.Name {
	case "openApprovalAsk", "renewApprovalAsk", "refuseSpecForm", "specFormOf", "approvalDocuments":
		return selector.Sel.Name
	case "WriteRestoredAsks":
		if qualifier, ok := selector.X.(*ast.Ident); ok && qualifier.Name == "docs" {
			return "docs.WriteRestoredAsks"
		}
	case "QueueReview":
		// docs.QueueReview, or a ledger's QueueReview: the api package holds no other method of the
		// name, so the receiver need not be read.
		if personsReview(call) {
			return "docs.QueueReview(person)"
		}
	}
	return ""
}

// personsReview reports whether call, a write of a review (docs.QueueReview), can write a
// person's review: every write but one whose arguments name ReviewKindPlanReview, the plan
// review's own kind. A kind passed in a variable, as the carry passes the kind of the review it
// follows, can be a person's, so it counts.
func personsReview(call *ast.CallExpr) bool {
	planReview := false
	for _, argument := range call.Args {
		ast.Inspect(argument, func(node ast.Node) bool {
			switch named := node.(type) {
			case *ast.Ident:
				planReview = planReview || named.Name == "ReviewKindPlanReview"
			case *ast.SelectorExpr:
				planReview = planReview || named.Sel.Name == "ReviewKindPlanReview"
			}
			return !planReview
		})
	}
	return !planReview
}

// censusOf is the writers of sources, by module-relative file.
func censusOf(t *testing.T, sources []moduleSource) map[string]string {
	t.Helper()
	constants, err := stringConstants(sources)
	if err != nil {
		t.Fatal(err)
	}
	writers := map[string]string{}
	for name, file := range askOpeningWriters(sources, constants) {
		writers[name] = moduleRelative(file)
	}
	return writers
}

// plantedSource is code parsed as a file of the api package, which the census reads beside the
// module's own sources.
func plantedSource(t *testing.T, code string) moduleSource {
	t.Helper()
	positions := token.NewFileSet()
	const planted = "../../../internal/dispatch/api/planted.go"
	file, err := parser.ParseFile(positions, planted, "package api\n\n"+code, 0)
	if err != nil {
		t.Fatalf("parse the planted source: %v", err)
	}
	return moduleSource{path: planted, file: file, positions: positions}
}

// Every statement of the module that opens an ask is one of the five writers of the census, every
// change of an ask's answer state that can leave it open, which the one writer of that state
// writes, is built where the change census names, and only requestApproval, the work of both
// versions' route, opens or hands back an approval request, only prepareRestoration writes a
// withdrawn ask open again, and only queueApprovalReviews writes a person's review, each beside its
// call of the form gate; a person's review and the carry judge the documents of an approval by one
// function (approvalDocuments). A scan that read nothing names fewer than five and fails; each
// control plants one writer the census must name, or one the patterns must leave out, or a second
// builder of a reopen that the change census must name, or a second caller that the caller part
// must refuse, or a plan review's write that it must leave out. The gate a carry asks is set in one
// place too (formGateSetter); its control plants a second setter.
func TestOnlyTheFormGateOpensOrAnswersAPersonsApproval(t *testing.T) {
	t.Parallel()
	sources := moduleSources(t)
	if problems := approvalCallerProblems(sources); len(problems) > 0 {
		t.Fatalf("the calls the form gate's census rests on moved:\n\t%s", strings.Join(problems, "\n\t"))
	}
	if got := censusOf(t, sources); !reflect.DeepEqual(got, askOpeningWriterCensus) {
		t.Fatalf("the writers that open an ask are\n%v\nthe census names\n%v\nA new writer of an open ask must judge the form (spec_form.go) and join the census.", got, askOpeningWriterCensus)
	}
	if got := askOpeningChanges(sources); !reflect.DeepEqual(got, askOpeningChangeCensus) {
		t.Fatalf("the changes that can leave an ask open are built in\n%v\nthe census names\n%v\nA new change that opens an ask must judge the form (spec_form.go) and join the census.", got, askOpeningChangeCensus)
	}
	if got := formGateSetters(sources); !slices.Equal(got, formGateSetter) {
		t.Fatalf("the form gate of a document service is set by\n\t%s\nthe census names\n\t%s\nBuild the form with api.NewSpecForm, which sets its gate.",
			strings.Join(got, "\n\t"), strings.Join(formGateSetter, "\n\t"))
	}

	withPlanted := func(name string) map[string]string {
		census := maps.Clone(askOpeningWriterCensus)
		if name != "" {
			census[name] = "internal/dispatch/api/planted.go"
		}
		return census
	}
	for _, control := range []struct {
		name, code, names string
	}{
		{name: "an update that writes state open", names: "plantedReopen",
			code: "func plantedReopen(ctx context.Context, tx pgx.Tx, id string) error {\n" +
				"\t_, err := tx.Exec(ctx, `update asks set state = 'open' where id = $1`, id)\n\treturn err\n}\n"},
		{name: "an update over two lines that writes state from a parameter", names: "plantedRestore",
			code: "func plantedRestore(ctx context.Context, tx pgx.Tx, id, state string) error {\n" +
				"\t_, err := tx.Exec(ctx, `update public.asks\n\t\tset state = $2, answer = null where id = $1`, id, state)\n\treturn err\n}\n"},
		{name: "a constant that a function passes on", names: "plantedReopenSQL",
			code: "const plantedReopenSQL = \"update asks set state = 'open' where id = $1\"\n\n" +
				"func plantedUse(ctx context.Context, tx pgx.Tx, id string) error {\n" +
				"\t_, err := tx.Exec(ctx, plantedReopenSQL, id)\n\treturn err\n}\n"},
		{name: "an identifier a copy takes", names: "plantedCopy",
			code: "var plantedCopy = pgx.Identifier{\"asks\"}\n"},
		{name: "statements that open no ask",
			code: "func plantedNarrow(ctx context.Context, tx pgx.Tx, id string) error {\n" +
				"\tif _, err := tx.Exec(ctx, `update asks set state = 'answered' where id = $1`, id); err != nil {\n\t\treturn err\n\t}\n" +
				"\t_, err := tx.Exec(ctx, `insert into asks_archive (id) values ($1)`, id)\n\treturn err\n}\n"},
	} {
		t.Run("control: "+control.name, func(t *testing.T) {
			got := censusOf(t, append(slices.Clone(sources), plantedSource(t, control.code)))
			if want := withPlanted(control.names); !reflect.DeepEqual(got, want) {
				t.Fatalf("the census with %s planted =\n%v\nwant\n%v", control.name, got, want)
			}
		})
	}
	for _, control := range []struct {
		name, code, names string
	}{
		{name: "a second caller of a person's review", names: "plantedApprove",
			code: "func plantedApprove(b *store.WriteBatch, artifact model.Artifact, actor model.Actor) error {\n" +
				"\treturn docs.QueueReview(b, nil, artifact, 1, \"approved\", docs.ReviewKindPerson, actor, nil, nil, nil)\n}\n"},
		{name: "a second caller of a person's review through a ledger", names: "plantedLedgerApprove",
			code: "func plantedLedgerApprove(ledger *docs.Ledger, b *store.WriteBatch, artifact model.Artifact, actor model.Actor) error {\n" +
				"\treturn ledger.QueueReview(b, nil, artifact, 1, \"approved\", docs.ReviewKindPerson, actor, nil, nil, nil)\n}\n"},
		{name: "a second restore of withdrawn asks", names: "plantedRestoreAll",
			code: "func plantedRestoreAll(ctx context.Context, tx pgx.Tx, asks []model.Ask) error {\n" +
				"\treturn docs.WriteRestoredAsks(ctx, tx, asks)\n}\n"},
		{name: "a plan review's approval, which is no person's",
			code: "func plantedPlanReview(b *store.WriteBatch, artifact model.Artifact, actor model.Actor) error {\n" +
				"\treturn docs.QueueReview(b, nil, artifact, 1, \"approved\", docs.ReviewKindPlanReview, actor, nil, nil, nil)\n}\n"},
	} {
		t.Run("control: "+control.name, func(t *testing.T) {
			problems := approvalCallerProblems(append(slices.Clone(sources), plantedSource(t, control.code)))
			if control.names == "" && len(problems) > 0 {
				t.Fatalf("the caller part with %s planted = %q, want no problem", control.name, problems)
			}
			if control.names != "" && (len(problems) != 1 || !strings.Contains(problems[0], control.names)) {
				t.Fatalf("the caller part with %s planted = %q, want one problem naming %s", control.name, problems, control.names)
			}
		})
	}
	t.Run("control: a carry in the docs package that writes a person's approval with no gate", func(t *testing.T) {
		positions := token.NewFileSet()
		const planted = "../../../internal/dispatch/docs/planted.go"
		file, err := parser.ParseFile(positions, planted, "package docs\n\n"+
			"func plantedCarry(b *store.WriteBatch, artifact model.Artifact, review model.ArtifactReview) error {\n"+
			"\tkind := cmp.Or(review.Kind, ReviewKindPerson)\n"+
			"\treturn QueueReview(b, nil, artifact, 2, \"approved\", kind, review.Actor, nil, nil, nil)\n}\n", 0)
		if err != nil {
			t.Fatalf("parse the planted source: %v", err)
		}
		problems := approvalCallerProblems(append(slices.Clone(sources), moduleSource{path: planted, file: file, positions: positions}))
		if len(problems) != 1 || !strings.Contains(problems[0], "plantedCarry") {
			t.Fatalf("the caller part with an ungated carry planted = %q, want one problem naming plantedCarry", problems)
		}
	})
	t.Run("control: a second builder of a reopen of an ask", func(t *testing.T) {
		got := askOpeningChanges(append(slices.Clone(sources), plantedSource(t,
			"func plantedReopenChange(ctx context.Context, tx pgx.Tx, id string) error {\n"+
				"\t_, err := asks.Settle(ctx, tx, id, asks.Reopened())\n\treturn err\n}\n")))
		want := maps.Clone(askOpeningChangeCensus)
		want["asks.Reopened: plantedReopenChange"] = "internal/dispatch/api/planted.go"
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("the change census with a second reopen planted =\n%v\nwant\n%v", got, want)
		}
	})
	// A docs function that holds a ledger writes a person's review through it (Ledger.QueueReview)
	// as well as through QueueReview, so a carry written that way is a second writer the caller part
	// must refuse too.
	t.Run("control: a carry in the docs package that writes a person's approval through a ledger with no gate", func(t *testing.T) {
		positions := token.NewFileSet()
		const planted = "../../../internal/dispatch/docs/planted.go"
		file, err := parser.ParseFile(positions, planted, "package docs\n\n"+
			"func plantedLedgerCarry(ledger *Ledger, b *store.WriteBatch, artifact model.Artifact, review model.ArtifactReview) error {\n"+
			"\tkind := cmp.Or(review.Kind, ReviewKindPerson)\n"+
			"\treturn ledger.QueueReview(b, nil, artifact, 2, \"approved\", kind, review.Actor, nil, nil, nil)\n}\n", 0)
		if err != nil {
			t.Fatalf("parse the planted source: %v", err)
		}
		problems := approvalCallerProblems(append(slices.Clone(sources), moduleSource{path: planted, file: file, positions: positions}))
		if len(problems) != 1 || !strings.Contains(problems[0], "plantedLedgerCarry") {
			t.Fatalf("the caller part with an ungated carry through a ledger planted = %q, want one problem naming plantedLedgerCarry", problems)
		}
	})
	// A docs method named QueueReview on a receiver other than the ledger is no writer of a review
	// but a caller of one, so the caller part must name it as it names any other.
	t.Run("control: a docs method named QueueReview on another receiver that writes a person's review", func(t *testing.T) {
		positions := token.NewFileSet()
		const planted = "../../../internal/dispatch/docs/planted.go"
		file, err := parser.ParseFile(positions, planted, "package docs\n\n"+
			"func (s *Service) QueueReview(b *store.WriteBatch, artifact model.Artifact, actor model.Actor) error {\n"+
			"\treturn queueReview(s.logger, b, nil, artifact, 2, \"approved\", ReviewKindPerson, actor, nil, nil, nil, nil)\n}\n", 0)
		if err != nil {
			t.Fatalf("parse the planted source: %v", err)
		}
		problems := approvalCallerProblems(append(slices.Clone(sources), moduleSource{path: planted, file: file, positions: positions}))
		if len(problems) != 1 || !strings.Contains(problems[0], "is called from QueueReview, writeCarriedReview") {
			t.Fatalf("the caller part with a QueueReview of another receiver planted = %q, want one problem naming QueueReview beside writeCarriedReview", problems)
		}
	})
	t.Run("control: a second setter of the form gate", func(t *testing.T) {
		positions := token.NewFileSet()
		const planted = "../../../cmd/dispatch/planted.go"
		file, err := parser.ParseFile(positions, planted, "package main\n\n"+
			"func plantedGate(documents *docs.Service, gate docs.FormGate) {\n\tdocuments.SetFormGate(gate)\n}\n", 0)
		if err != nil {
			t.Fatalf("parse the planted source: %v", err)
		}
		got := formGateSetters(append(slices.Clone(sources), moduleSource{path: planted, file: file, positions: positions}))
		want := slices.Sorted(slices.Values(append(slices.Clone(formGateSetter), "cmd/dispatch/planted.go: plantedGate")))
		if !slices.Equal(got, want) {
			t.Fatalf("the setters with a second one planted = %q, want %q", got, want)
		}
	})
}
