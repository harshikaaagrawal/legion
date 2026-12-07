package githubapp

// Conclusion is a conclusion GitHub gives a check run, a check suite, a job or a workflow run: the
// union of the `conclusion` enums of GitHub's OpenAPI description. The empty Conclusion is a check
// that has none yet.
type Conclusion string

const (
	ConclusionSuccess        Conclusion = "success"
	ConclusionFailure        Conclusion = "failure"
	ConclusionTimedOut       Conclusion = "timed_out"
	ConclusionStartupFailure Conclusion = "startup_failure"
	ConclusionActionRequired Conclusion = "action_required"
	ConclusionStale          Conclusion = "stale"
	ConclusionNeutral        Conclusion = "neutral"
	ConclusionSkipped        Conclusion = "skipped"
	ConclusionCancelled      Conclusion = "cancelled"
	ConclusionPending        Conclusion = "pending"
	ConclusionWaiting        Conclusion = "waiting"
)

// ConclusionClass is what a conclusion proves. The measures (measures.OutcomeOf) and the results
// read (delivery.ProofOfCheckRun) class a conclusion by it (Conclusion.Class), so no two of them can
// read one conclusion two ways. The delivery intake and reconcile class none: they store only the
// conclusions delivery_runs and delivery_run_jobs take, and any other as none.
type ConclusionClass int

const (
	ClassNotCompleted ConclusionClass = iota
	ClassPass
	ClassFail
	ClassNoResult
	ClassCancelled
)

func (c ConclusionClass) String() string {
	switch c {
	case ClassPass:
		return "pass"
	case ClassFail:
		return "fail"
	case ClassNoResult:
		return "no result"
	case ClassCancelled:
		return "cancelled"
	default:
		return "not completed"
	}
}

// conclusionClasses is the one table of classes. A fail is any conclusion that says the work did
// not do what it should: action_required is a run that waits for a person, and startup_failure
// and stale never ran their work.
var conclusionClasses = map[Conclusion]ConclusionClass{
	ConclusionSuccess:        ClassPass,
	ConclusionFailure:        ClassFail,
	ConclusionTimedOut:       ClassFail,
	ConclusionStartupFailure: ClassFail,
	ConclusionActionRequired: ClassFail,
	ConclusionStale:          ClassFail,
	ConclusionNeutral:        ClassNoResult,
	ConclusionSkipped:        ClassNoResult,
	ConclusionCancelled:      ClassCancelled,
	ConclusionPending:        ClassNotCompleted,
	ConclusionWaiting:        ClassNotCompleted,
	"":                       ClassNotCompleted,
}

// Class is c's class. A conclusion GitHub does not document is a fail, so a new kind of failure
// is never read as a pass.
func (c Conclusion) Class() ConclusionClass {
	if class, known := conclusionClasses[c]; known {
		return class
	}
	return ClassFail
}
