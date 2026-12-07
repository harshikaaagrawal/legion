package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// A Keep of a heading of an issue's decisions document takes the
// issue's owner lock before it writes, as the decisions step takes it for the whole of its
// conversion and retirement of the document, and reads under it whether the document still
// stands. A Keep that starts while the step holds the lock - the person read the heading while the
// document stood - waits for the step, and once the step has retired the document it answers
// 404 TARGET_NOT_FOUND and writes no decision_keeps row: a row on a retired document is one the
// step carried onto no node, and a 200 for it would tell the person a Keep stands that nothing
// holds.
//
// The test's own transaction retires the document, as the step does. The retirement takes the
// issue's owner lock (RetireDocument), and the transaction holds it until it commits. The Keep,
// posted with the sum the heading's section reads at, queues behind that lock, and the
// transaction then commits.
//
// The Keep runs on its own backend (oneConnectionHandler), and storetest.WaitForQueuedBehind
// follows that backend's lock wait from the transaction. A settlement also takes the issue's
// owner lock, but it runs on another backend, so a settlement queued on that lock cannot stand in
// for the Keep's wait, and a Keep that answers before queuing fails even if it answers 404.
func TestAHeadingKeepThatWaitsBehindTheStepsRetirementIsNotFound(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	handler, database, deps := newTestServer(t, testServerOptions{settle: 20 * time.Millisecond})
	service := deps.Docs.(*docs.Service)
	createReferenceAPIProject(t, handler, "KEEP")
	issue := createSpecIssue(t, handler, "KEEP", "# Spec\n\n:::requirement{#r1}\nThe store holds the corpus.\n:::\n")
	const heading = "## The census runs first"
	decisions := seedDecisionsDocument(t, database, service, issue.Key, "# Decisions\n\n"+heading+"\n\nThe census reads the corpus before any view of it.\n")
	headingID := blockIDsByText(t, handler, decisions)[heading]
	if headingID == "" {
		t.Fatalf("the decisions document's heading %q has no block id", heading)
	}
	section, found, err := service.DecisionHeading(ctx, database.Pool, decisions, headingID)
	if err != nil || !found {
		t.Fatalf("the heading %s reads no section (%t, %v), want the section it opens", headingID, found, err)
	}
	keepHandler, keepPID := oneConnectionHandler(t, deps)
	holder, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the step's transaction: %v", err)
	}
	t.Cleanup(func() { _ = holder.Rollback(context.Background()) })
	if _, err := docs.RetireDocument(ctx, holder, decisions, docs.DecisionStepActor,
		"The decisions step converted every section of the issue's decisions document."); err != nil {
		t.Fatalf("retire the decisions document: %v", err)
	}
	kept := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		kept <- dispatchRequest(t, keepHandler, http.MethodPost, "/api/v1/artifacts/"+decisions+"/blocks/"+headingID+"/keep",
			map[string]any{"text_sha256": section.TextSHA256}, "alice")
	}()
	if answer, early := storetest.WaitForQueuedBehind(t, holder, keepPID, kept); early {
		t.Fatalf("the Keep answered %d before it queued behind the retirement: %s", answer.Code, answer.Body.String())
	}
	if err := holder.Commit(ctx); err != nil {
		t.Fatalf("commit the retirement: %v", err)
	}
	var response *httptest.ResponseRecorder
	select {
	case response = <-kept:
	case <-time.After(30 * time.Second):
		t.Fatal("the Keep answered nothing 30s after the retirement committed")
	}
	if response.Code != http.StatusNotFound || !strings.Contains(response.Body.String(), "TARGET_NOT_FOUND") {
		t.Fatalf("the Keep that waited behind the retirement answers status=%d body=%s, want 404 TARGET_NOT_FOUND", response.Code, response.Body.String())
	}
	var rows int
	if err := database.Pool.QueryRow(ctx, `select count(*) from decision_keeps where artifact_id = $1::uuid`, decisions).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("the retired document holds %d decision_keeps rows (%v), want none", rows, err)
	}
	var keptEvents int
	if err := database.Pool.QueryRow(ctx, `select count(*) from events where issue_key = $1 and type = 'decision.kept'`, issue.Key).Scan(&keptEvents); err != nil || keptEvents != 0 {
		t.Fatalf("the issue holds %d decision.kept events (%v), want none", keptEvents, err)
	}
}

// The conversion owes a retired decisions document edited during a rollback, but a Keep
// on one of its headings must still be refused without a row or event.
func TestAHeadingKeepOfARetiredDecisionsDocumentOwedAgainIsNotFound(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	handler, database, service := settlingCarryDocuments(t, 20*time.Millisecond)
	createReferenceAPIProject(t, handler, "KEEP")
	issue := createSpecIssue(t, handler, "KEEP", "# Spec\n\nThe store holds the corpus.\n")
	const heading = "## The census runs first"
	decisions := seedDecisionsDocument(t, database, service, issue.Key, "# Decisions\n\n"+heading+"\n\nThe corpus is read first.\n")
	headingID := blockIDsByText(t, handler, decisions)[heading]
	section, found, err := service.DecisionHeading(ctx, database.Pool, decisions, headingID)
	if headingID == "" || err != nil || !found {
		t.Fatalf("the standing heading %q (%s) reads no section (%t, %v)", heading, headingID, found, err)
	}
	retireTestDocument(t, database, decisions)
	// As a version written during rollback, this is newer than the retirement but the
	// earlier release leaves its retirement row alone.
	if _, err := database.Pool.Exec(ctx, `
		insert into artifact_versions (artifact_id, number, markdown, authors, doc_update_version, created_at)
		select v.artifact_id, v.number + 1, v.markdown, v.authors, v.doc_update_version, r.last_retired_at + interval '1 microsecond'
		from artifact_versions v join artifact_retirements r on r.artifact_id = v.artifact_id
		where v.artifact_id = $1 order by v.number desc limit 1
	`, decisions); err != nil {
		t.Fatalf("write the rollback version: %v", err)
	}
	var owed bool
	if err := database.Pool.QueryRow(ctx, `select exists (select 1 from decisions_documents() where id = $1)`, decisions).
		Scan(&owed); err != nil || !owed {
		t.Fatalf("the decisions step owes the retired document %t (%v), want true", owed, err)
	}

	response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+decisions+"/blocks/"+headingID+"/keep",
		map[string]any{"text_sha256": section.TextSHA256}, "alice")
	if response.Code != http.StatusNotFound || !strings.Contains(response.Body.String(), "TARGET_NOT_FOUND") {
		t.Errorf("the Keep answers status=%d body=%s, want 404 TARGET_NOT_FOUND", response.Code, response.Body.String())
	}
	var rows, events int
	if err := database.Pool.QueryRow(ctx, `
		select (select count(*) from decision_keeps where artifact_id = $1),
		       (select count(*) from events where issue_key = $2 and type = 'decision.kept')
	`, decisions, issue.Key).Scan(&rows, &events); err != nil || rows != 0 || events != 0 {
		t.Errorf("the Keep left %d rows and %d events (%v), want none", rows, events, err)
	}
}

// holdVersionEvents makes every artifact.version event the decisions step appends wait on the
// advisory key 1150005, which the test's own transaction takes: the step's write of an issue
// holds the issue's owner lock from its start to its commit, so it stops there holding the lock,
// and no other writer's version waits.
const holdVersionEvents = `
	create function hold_version_event() returns trigger language plpgsql as $$
	begin
		perform pg_advisory_xact_lock(tg_argv[0]::bigint);
		return new;
	end $$;
	create trigger hold_version_event before insert on events for each row
		when (new.type = 'artifact.version' and new.actor->>'id' = 'dispatch-decisions-step')
		execute function hold_version_event('1150005');`

// A Keep of a heading whose section the decisions step converts while the Keep waits for the
// issue's owner lock answers 404 TARGET_NOT_FOUND and writes nothing: a row on it would sit on a
// heading the step carried onto no decision node. The document's other section holds an ask block
// no row names, which the step moves into the spec by R9's first further kind, so its section
// converts too and the step retires the document: under the lock the Keep finds the document
// retired.
//
// The step's pass of the issue stops at the first version it writes, holding the issue's owner
// lock, behind a transaction of the test's own (holdVersionEvents). The Keep, posted with the sum
// the heading's section read at before the pass, queues behind the pass, and the test's
// transaction then lets the pass go on and commit.
//
// Only the step's version waits on the holder's key itself (holdVersionEvents); the Keep waits
// behind the step, so it queues behind the holder indirectly. The Keep runs on its own backend
// (oneConnectionHandler), and storetest.WaitForQueuedBehind follows that backend's lock wait from
// the holder, through the step. A settlement also takes the issue's owner lock, but it runs on
// another backend, so a settlement queued on that lock cannot stand in for the Keep's wait, and a
// Keep that answers before queuing fails even if it answers 404.
func TestAHeadingKeepThatWaitsBehindTheStepsConversionOfItsSectionIsNotFound(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	handler, database, deps := newTestServer(t, testServerOptions{settle: 20 * time.Millisecond})
	service := deps.Docs.(*docs.Service)
	createReferenceAPIProject(t, handler, "KEPT")
	issue := createSpecIssue(t, handler, "KEPT", "# Spec\n\n:::requirement{#r1}\nThe store holds the corpus.\n:::\n")
	const heading = "## The census runs first"
	decisions := seedDecisionsDocument(t, database, service, issue.Key, "# Decisions\n\n"+heading+"\n\nThe census reads the corpus before any view of it.\n\n"+
		"## Which region goes first\n\n:::ask{#q-open urgency=\"low\" multiple=\"false\"}\nWhich region goes first?\n:::\n")
	headingID := blockIDsByText(t, handler, decisions)[heading]
	if headingID == "" {
		t.Fatalf("the decisions document's heading %q has no block id", heading)
	}
	section, found, err := service.DecisionHeading(ctx, database.Pool, decisions, headingID)
	if err != nil || !found {
		t.Fatalf("the heading %s reads no section (%t, %v), want the section it opens", headingID, found, err)
	}
	if _, err := database.Pool.Exec(ctx, holdVersionEvents); err != nil {
		t.Fatalf("install the trigger that holds the step's first version: %v", err)
	}
	keepHandler, keepPID := oneConnectionHandler(t, deps)
	holder, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the transaction that holds the step: %v", err)
	}
	t.Cleanup(func() { _ = holder.Rollback(context.Background()) })
	if _, err := holder.Exec(ctx, `select pg_advisory_xact_lock(1150005)`); err != nil {
		t.Fatalf("take the key the step's version waits on: %v", err)
	}
	step := docs.NewDecisionStep(database, "", nil)
	step.UseDocuments(service)
	type pass struct {
		done   []docs.DecisionIssue
		failed []docs.DecisionIssueFailure
		err    error
	}
	passed := make(chan pass, 1)
	go func() {
		answered, err := step.RestoreAndConvert(ctx, "KEPT", true, false)
		passed <- pass{answered.Done, answered.Failed, err}
	}()
	waitForDatabaseLocks(t, holder, 1)
	kept := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		kept <- dispatchRequest(t, keepHandler, http.MethodPost, "/api/v1/artifacts/"+decisions+"/blocks/"+headingID+"/keep",
			map[string]any{"text_sha256": section.TextSHA256}, "alice")
	}()
	if answer, early := storetest.WaitForQueuedBehind(t, holder, keepPID, kept); early {
		t.Fatalf("the Keep answered %d before it queued behind the step's conversion: %s", answer.Code, answer.Body.String())
	}
	if err := holder.Commit(ctx); err != nil {
		t.Fatalf("let the step's pass go on: %v", err)
	}
	var result pass
	select {
	case result = <-passed:
	case <-time.After(60 * time.Second):
		t.Fatal("the step's pass answered nothing 60s after it was let go")
	}
	if result.err != nil || len(result.failed) > 0 || len(result.done) != 1 || result.done[0].Decisions != 1 || result.done[0].Left != 0 || !result.done[0].Retired {
		t.Fatalf("the pass did %+v, %+v, %v, want the heading's section a decision, the ask's section converted and the document retired", result.done, result.failed, result.err)
	}
	var response *httptest.ResponseRecorder
	select {
	case response = <-kept:
	case <-time.After(30 * time.Second):
		t.Fatal("the Keep answered nothing 30s after the pass committed")
	}
	if response.Code != http.StatusNotFound || !strings.Contains(response.Body.String(), "TARGET_NOT_FOUND") {
		t.Fatalf("the Keep that waited behind the conversion of its section answers status=%d body=%s, want 404 TARGET_NOT_FOUND", response.Code, response.Body.String())
	}
	var rows int
	if err := database.Pool.QueryRow(ctx, `select count(*) from decision_keeps where artifact_id = $1::uuid`, decisions).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("the decisions document holds %d decision_keeps rows (%v), want none", rows, err)
	}
}
