// The merger's return while the implementer is in a turn of the retro beside the merge stops that
// retro, refuses its late report with RETRO_NOT_OPEN naming the stop, keeps what the retro posted
// before the return, delivers the implementation task only once the retro turn ends, stops the
// claim from serving the retro, and starts the merger alone on the next pass.
package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

// TestAReturnWhileTheRetroRunsStopsItAndRefusesItsLateReport exercises the merger's return while
// the implementer is mid-turn in the retro beside the merge, through the whole daemon over the
// real Dispatch and fake runtime.
func TestAReturnWhileTheRetroRunsStopsItAndRefusesItsLateReport(t *testing.T) {
	t.Parallel()
	r := newOwnerStepsRig(t, newLiveProofOn(t, workflowNATS(t)), startScratchDispatchOn(t, scratchDispatchOptions{}), 1, config.Project{})
	plan := r.document("plan.md", textPlan("a", "implementer acceptance:owner", "Implement the change."))
	if status, body := r.registerPlan(plan, 1); status != http.StatusOK {
		t.Fatalf("register_plan of %s's version 1 = %d %s, want 200", r.key, status, body)
	}
	r.openGate(phase.Implementing)
	implementer := r.worker(claim.RoleImplementer)
	takeText(implementer)
	if !r.github.opened(r.number) {
		r.github.open("legion/"+r.key, r.number)
	}
	r.finish(implementer, "implement", api.HandoffCompleteRequest{Summary: "implemented", Commit: stepRecordsHead}, phase.Accepting)

	// Keep the retro unsent until the merger takes its phase task. Otherwise the retro can
	// reach the live implementer first and hold the merger's working-copy adoption.
	// The resumed implementer has sent no report for its new launch, so the merger's adoption
	// waits for its last turn's report until that turn's grace ends. Only a timer ends that
	// hold, so the daemon booted by the release runs on the real clock.
	r.clock = supervise.RealClock{}
	r.releaseIdlePod(implementer)

	if into := r.signOff(r.key); into != phase.Merging {
		t.Fatalf("the owner's sign-off of %s moved it into %s, want merging", r.key, into)
	}

	// The merger takes its phase task while the implementer waits for ready after release.
	// Reattach the implementer only then, so the retro runs beside the merger's turn.
	merger := r.worker(claim.RoleMerger)
	takeText(merger)
	r.awaitLaunch(implementer.token)
	if held := r.heldRetroTask(implementer); held.Phase != "" || held.DeliveredAt != nil || held.ConfirmedAt != nil {
		t.Fatalf("the retro before the implementer is ready = %+v, want an unsent task of no phase", held)
	}
	r.reattach(implementer)
	retroTask := takeText(implementer)
	retroTaskOfTheMerge(t, "retro", retroTask)
	implementer.waitState(supervise.StateWorking)

	const learningsComment = "Retro learnings: add a regression test for the edge case."
	const retroMessage = "Retro summary: learnings recorded on the issue."
	r.person(http.MethodPost, "/api/v1/issues/"+r.key+"/comments", map[string]any{"body": learningsComment}, http.StatusCreated, nil)
	var postedMessage struct {
		ID string `json:"id"`
	}
	r.person(http.MethodPost, "/api/v1/issues/"+r.key+"/messages", map[string]any{"body": retroMessage}, http.StatusCreated, &postedMessage)
	if postedMessage.ID == "" {
		t.Fatalf("POST /api/v1/issues/%s/messages returned no message id", r.key)
	}

	// While the implementer is still in its retro turn, the merger sends the work back to
	// implementing.
	if status, body := r.d.request(http.MethodPost, "/legion/v1/phase/backward", api.PhaseBackwardRequest{
		GrantID: merger.grant(),
		To:      phase.Implementing,
		Reason:  "the head needs one more change before it merges",
	}, false); status != http.StatusOK {
		t.Fatalf("the merger's backward move of %s to implementing = %d %s, want 200", r.key, status, body)
	}
	merger.endTurn()
	r.waitPhase(phase.Implementing)

	// The retro ended stopped with cause return and no rating, and its step record ended stopped.
	readRunRetro := func() (endedAt *time.Time, outcome, endedBy string) {
		t.Helper()
		if err := r.st.Pool().QueryRow(context.Background(),
			`select ended_at, outcome, ended_by from run_retros where issue = $1 and generation = 1`,
			r.key).Scan(&endedAt, &outcome, &endedBy); err != nil {
			t.Fatalf("read run_retros of %s run 1: %v", r.key, err)
		}
		return endedAt, outcome, endedBy
	}
	endedAt, outcome, endedBy := readRunRetro()
	if endedAt == nil || outcome != string(record.RetroOutcomeStopped) || endedBy != string(record.RetroEndReturn) {
		t.Fatalf("run_retros of %s run 1 at return = ended %v outcome %q ended_by %q, want ended stopped by %q",
			r.key, endedAt, outcome, endedBy, record.RetroEndReturn)
	}
	r.waitSteps("the retro step record ended stopped with no rating", func(got stepRecordsRead) error {
		retro := got.find("retro", 0, 1)
		if retro.EndedAt == nil || retro.Result != "stopped" || retro.Rating != nil || retro.RatingReason != nil {
			return fmt.Errorf("retro step record = %+v, want ended stopped with no rating", retro)
		}
		return nil
	})

	// Wait for the outbox to queue the implementing task behind the implementer's running retro
	// turn, and verify the implementing task has NOT been sent while that turn still runs.
	testwait.WithinPolling(t, stepRecordsWait, 50*time.Millisecond, "the implementing task queued behind the running retro turn", func() bool {
		p := r.d.claim(implementer.token).Pending
		return p != nil && p.Phase == phase.Implementing && p.DeliveredAt == nil
	})
	select {
	case unexpected := <-implementer.prompts:
		t.Fatalf("the implementer received prompt %q while its retro turn was still running, want it held until that turn ends", unexpected.Message)
	default:
	}

	// Still inside the retro turn, the implementer posts its late retro report: it must be refused
	// 409 RETRO_NOT_OPEN naming the stop, and must change nothing.
	rating, reason := 4, "The plan matched the implementation."
	status, body := r.complete(implementer, api.HandoffCompleteRequest{
		Summary:    "Late retro report after return.",
		PlanRating: &rating,
		PlanReason: &reason,
	})
	var refusal struct {
		Code  string `json:"code"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal([]byte(body), &refusal); err != nil {
		t.Fatalf("decode late retro report response %d %q: %v", status, body, err)
	}
	if status != http.StatusConflict || refusal.Code != "RETRO_NOT_OPEN" || !strings.Contains(refusal.Error, "stopped when the merger sent the work back") {
		t.Fatalf("the late retro report answered %d %+v (%s), want 409 RETRO_NOT_OPEN naming the stop", status, refusal, body)
	}
	// Nothing changed after the refused report: run_retros row, step record, and phase stand as
	// they were, and what the retro posted before the return stays on Dispatch.
	afterEnd, afterOutcome, afterEndedBy := readRunRetro()
	if afterEnd == nil || !afterEnd.Equal(*endedAt) || afterOutcome != string(record.RetroOutcomeStopped) || afterEndedBy != string(record.RetroEndReturn) {
		t.Fatalf("run_retros after refused report = ended %v outcome %q ended_by %q, want unchanged", afterEnd, afterOutcome, afterEndedBy)
	}
	if got := r.d.state().Issues[r.key].Phase; got != phase.Implementing {
		t.Fatalf("%s stands in %s after refused report, want implementing", r.key, got)
	}
	readSteps, err := r.readSteps()
	if err != nil {
		t.Fatalf("read steps after refused report: %v", err)
	}
	if retro := readSteps.find("retro", 0, 1); retro.Result != "stopped" || retro.Rating != nil || retro.RatingReason != nil {
		t.Fatalf("retro step record after refused report = %+v, want stopped with no rating", retro)
	}
	var comments []struct {
		Body string `json:"body"`
	}
	r.person(http.MethodGet, "/api/v1/issues/"+r.key+"/comments", nil, http.StatusOK, &comments)
	foundComment := false
	for _, c := range comments {
		if strings.Contains(c.Body, learningsComment) {
			foundComment = true
		}
	}
	if !foundComment {
		t.Fatalf("issue comments %+v do not hold the retro's learnings comment %q", comments, learningsComment)
	}
	var readMessage struct {
		Message struct {
			ID   string `json:"id"`
			Body string `json:"body"`
		} `json:"message"`
	}
	r.person(http.MethodGet, "/api/v1/issues/"+r.key+"/messages/"+postedMessage.ID, nil, http.StatusOK, &readMessage)
	if readMessage.Message.ID != postedMessage.ID || !strings.Contains(readMessage.Message.Body, retroMessage) {
		t.Fatalf("issue message %s = %+v, want it to hold %q", postedMessage.ID, readMessage.Message, retroMessage)
	}

	// Once the retro turn ends, the implementation task reaches the implementer and its claim
	// stops serving the retro.
	implementer.endTurn()
	implTask := takeText(implementer)
	if !strings.Contains(implTask, "Phase: implementing.") {
		t.Fatalf("the implementer's task after the retro turn ended = %q, want Phase: implementing.", implTask)
	}
	if p := r.d.claim(implementer.token).Pending; p == nil || p.Phase != phase.Implementing || p.ConfirmedAt == nil {
		t.Fatalf("the implementer's pending task during implementation = %+v, want confirmed implementing task", p)
	}

	// Completing implementing succeeds as a phase completion (rather than being routed as a retro
	// report) and leaves serving_retro_run 0 in the store.
	r.finish(implementer, "implement", api.HandoffCompleteRequest{Summary: "implemented again", Commit: stepRecordsHead}, phase.Accepting)
	var storedServing uint64
	if err := r.st.Pool().QueryRow(context.Background(),
		`select serving_retro_run from claims where token = $1`, string(implementer.token)).Scan(&storedServing); err != nil {
		t.Fatalf("read claims.serving_retro_run for %s: %v", implementer.token, err)
	}
	if storedServing != 0 {
		t.Fatalf("stored claims.serving_retro_run = %d after implementation turn, want 0", storedServing)
	}

	// The next sign-off starts the merger alone and opens no second retro.
	if into := r.signOff(r.key); into != phase.Merging {
		t.Fatalf("the owner's second sign-off of %s moved it into %s, want merging", r.key, into)
	}
	mergeTask := takeText(merger)
	if !strings.Contains(mergeTask, "Phase: merging.") {
		t.Fatalf("the merger's second task = %q, want Phase: merging.", mergeTask)
	}
	merger.endTurn()
	var retroRows int
	if err := r.st.Pool().QueryRow(context.Background(),
		`select count(*) from run_retros where issue = $1`, r.key).Scan(&retroRows); err != nil {
		t.Fatalf("count run_retros rows of %s: %v", r.key, err)
	}
	if retroRows != 1 {
		t.Fatalf("run_retros rows of %s after second sign-off = %d, want 1", r.key, retroRows)
	}
	select {
	case unexpected := <-implementer.prompts:
		t.Fatalf("the implementer received prompt %q after the second sign-off, want no second retro", unexpected.Message)
	default:
	}
}
