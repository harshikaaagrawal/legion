package delivery_test

// This file is an external test package because it reads delivery/measures, which imports
// delivery: an internal test would be an import cycle.

import (
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/delivery/measures"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/model"
)

// TestTheIntakeTheMeasuresAndTheResultsReadUseOneClassForEachConclusion holds each conclusion GitHub
// documents, and no conclusion, to one class in every reader: what the intake stores for a run and
// a job, what the measures count, and what the results read takes a concluded check run to prove.
func TestTheIntakeTheMeasuresAndTheResultsReadUseOneClassForEachConclusion(t *testing.T) {
	classes := map[string]githubapp.ConclusionClass{
		"success":         githubapp.ClassPass,
		"failure":         githubapp.ClassFail,
		"timed_out":       githubapp.ClassFail,
		"startup_failure": githubapp.ClassFail,
		"action_required": githubapp.ClassFail,
		"stale":           githubapp.ClassFail,
		"neutral":         githubapp.ClassNoResult,
		"skipped":         githubapp.ClassNoResult,
		"cancelled":       githubapp.ClassCancelled,
		"pending":         githubapp.ClassNotCompleted,
		"waiting":         githubapp.ClassNotCompleted,
		"":                githubapp.ClassNotCompleted,
	}
	// What each stored column's check constraint accepts.
	runStores := map[string]bool{"success": true, "failure": true, "cancelled": true}
	jobStores := map[string]bool{"success": true, "failure": true, "cancelled": true, "skipped": true, "timed_out": true}
	counted := map[githubapp.ConclusionClass]measures.Outcome{
		githubapp.ClassPass:      measures.OutcomeSuccess,
		githubapp.ClassFail:      measures.OutcomeFailure,
		githubapp.ClassCancelled: measures.OutcomeCancelled,
	}
	proves := map[githubapp.ConclusionClass]string{
		githubapp.ClassPass: model.CIStatePass,
		githubapp.ClassFail: model.CIStateFail,
	}

	for raw, class := range classes {
		run := delivery.MapRunConclusion(raw)
		switch {
		case runStores[raw] && (run == nil || string(*run) != raw || githubapp.Conclusion(string(*run)).Class() != class):
			t.Errorf("the intake stores the run conclusion %q as %v, want %q of class %s", raw, run, raw, class)
		case !runStores[raw] && run != nil:
			t.Errorf("the intake stores the run conclusion %q as %q, which delivery_runs does not accept", raw, *run)
		}
		if fromReconcile := delivery.MapRunConclusionPtr(&raw); (fromReconcile == nil) != (run == nil) || (run != nil && *fromReconcile != *run) {
			t.Errorf("the reconcile stores the run conclusion %q as %v, and the intake as %v", raw, fromReconcile, run)
		}
		job := delivery.MapJobConclusion(&raw)
		switch {
		case jobStores[raw] && (job == nil || string(*job) != raw || githubapp.Conclusion(string(*job)).Class() != class):
			t.Errorf("the intake stores the job conclusion %q as %v, want %q of class %s", raw, job, raw, class)
		case !jobStores[raw] && job != nil:
			t.Errorf("the intake stores the job conclusion %q as %q, which delivery_run_jobs does not accept", raw, *job)
		}

		outcome, isCounted := measures.OutcomeOf(&raw)
		if want, wantCounted := counted[class]; outcome != want || isCounted != wantCounted {
			t.Errorf("the measures count %q as (%q, %v), want (%q, %v) for its class %s", raw, outcome, isCounted, want, wantCounted, class)
		}

		proof := delivery.ProofOfCheckRun(raw)
		wantCase := ""
		switch class {
		case githubapp.ClassNoResult, githubapp.ClassCancelled:
			wantCase = raw
		case githubapp.ClassNotCompleted:
			wantCase = delivery.CICaseNotCompleted
		}
		if proof.Verdict != proves[class] || proof.Case != wantCase {
			t.Errorf("the results read takes a check run that concluded %q to prove %+v, want {Verdict:%q Case:%q} for its class %s",
				raw, proof, proves[class], wantCase, class)
		}
	}
	if _, counted := measures.OutcomeOf[string](nil); counted {
		t.Errorf("the measures count a run with no conclusion")
	}
}
