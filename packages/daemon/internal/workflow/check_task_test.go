package workflow

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// checkTaskLookID is the look id the tests give checkTask: 26 base32 characters, the form
// crypto/rand's Text makes in startLook.
const checkTaskLookID = "Q3VZ7KXNM2HD5WRTB4PLJ6CYAF"

// checkTaskNamesNoCheck is the line a look's task gives over a decoded read of its checks that
// names no check a look runs. It is written out here rather than taken from checkTask, so a change
// of its words fails a test.
const checkTaskNamesNoCheck = "\nThe newest read of the Verification document names no check for this look to run."

// The task gives the check's identity and the look's id in the form the report sends each back:
// check_opened_at as RFC 3339 with its microseconds, and then, on a line of its own after the line
// that gives check_opened_at, the look id, with the rule that the report gives check_opened_at and
// look_id from this task. The sentence that asks for the report names both fields. The id is on
// that line alone, the last look's task included.
func TestTheCheckTaskNamesItsCheckInTheFormAReportSendsBack(t *testing.T) {
	t.Parallel()
	opened := time.Date(2026, 10, 19, 6, 0, 0, 123456000, time.UTC)
	issue := record.Issue{Key: "LEGION-208", Title: "a production check"}
	for _, last := range []bool{false, true} {
		task := checkTask(issue, record.ProductionCheck{Issue: issue.Key, OpenedAt: opened, Looks: 2}, checkTaskLookID, "merge", "merge-43", last, nil, "")
		_, value, ok := strings.Cut(task, "check_opened_at `")
		if !ok {
			t.Fatal("the task gives no check identity to report")
		}
		value, _, ok = strings.Cut(value, "`")
		if !ok {
			t.Fatal("the task gives no closing delimiter for the check identity")
		}
		got, err := time.Parse(time.RFC3339Nano, value)
		if err != nil || !got.Equal(opened) {
			t.Fatalf("reported check identity %q = %s (%v), want %s", value, got, err, opened)
		}
		if value != "2026-10-19T06:00:00.123456Z" {
			t.Fatalf("wire identity = %q, want RFC3339 with its microseconds", value)
		}
		_, id, _ := strings.Cut(task, "look id `")
		id, _, ok = strings.Cut(id, "`")
		if !ok || id != checkTaskLookID {
			t.Fatalf("the task (last %t) gives the look id %q (%t), want %q", last, id, ok, checkTaskLookID)
		}
		lines := strings.Split(task, "\n")
		idLine := intake.LookIDLine(checkTaskLookID)
		at := slices.Index(lines, idLine)
		if at < 1 || !strings.Contains(lines[at-1], "check_opened_at `"+value+"`") {
			t.Fatalf("the task (last %t) = %q, want the line %q right after the line that gives check_opened_at", last, task, idLine)
		}
		if strings.Count(task, checkTaskLookID) != 1 {
			t.Fatalf("the task (last %t) gives the look id %d times, want once, on its own line", last, strings.Count(task, checkTaskLookID))
		}
		if asks := "Then report with the legion tool's handoff_complete, check_opened_at and look_id from this task and a verdict"; !strings.Contains(task, asks) {
			t.Fatalf("the task (last %t) = %q, want it to ask %q", last, task, asks)
		}
	}
}

// A look's bound reaches its agent as a sentence says it: production_check_hours takes a decimal
// number of hours, so one hour and 90 minutes reach the task as well as whole days.
func TestBoundTextSaysTheBoundAsASentenceDoes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		bound time.Duration
		want  string
	}{
		{14 * 24 * time.Hour, "14 days"},
		{24 * time.Hour, "1 day"},
		{36 * time.Hour, "36 hours"},
		{time.Hour, "60 minutes"},
		{90 * time.Minute, "90 minutes"},
	} {
		if got := boundText(tc.bound); got != tc.want {
			t.Errorf("boundText(%s) = %q, want %q", tc.bound, got, tc.want)
		}
	}
}

// checkTaskWakes are the four wakes a look can have, each written as its own caller writes it:
// the merge that opened the check (openCheck, the merge commit as the detail), the wake the
// checking agent named on a pending report (checkReported, the report's summary), the retry of a
// look nobody reported (endLook, its sentence and the cause it was given), and the check's bound
// (checkBound). The last three are the ones a reader of the task must tell apart, so each case
// names the words the task has to carry.
var checkTaskWakes = []struct {
	name   string
	cause  string
	detail string
	woke   string
}{
	{"the merge", wakeMerge, "merge-43", "woken by the merge."},
	{"the agent's own wake", wakeNamed, "production runs yesterday's build; the release train runs at 09:00",
		"woken by the wake named at the last look — production runs yesterday's build; the release train runs at 09:00."},
	{"the retry of a look nobody reported", wakeNamed, "the retry of a look nobody reported: look bound",
		"woken by the wake named at the last look — the retry of a look nobody reported: look bound."},
	{"the bound", wakeBound, boundText(14*24*time.Hour) + " since the check opened",
		"woken by the bound: 14 days since the check opened."},
}

// checkTaskFor is the task of a look woken by cause with detail, last marking the bound's look.
// One issue and one check for every case, so two tasks differ only in their wake.
func checkTaskFor(cause, detail string, last bool) string {
	issue := record.Issue{Key: "LEGION-208", Title: "A production check"}
	check := record.ProductionCheck{Issue: issue.Key, Repo: "sjawhar/legion", Number: 43, MergeSHA: "merge-43",
		OpenedAt: checkOpened, Looks: 2}
	return checkTask(issue, check, checkTaskLookID, cause, detail, last, nil, "")
}

// The task tells the checking agent what woke this look, and nothing else does: the session may be
// a fresh one on a woken pod, with no memory of the report it sent. A look the agent's own wake
// started names the summary that report gave, and one the retry started names the retry, so a
// reader can tell the look it asked for from the look it was given after saying nothing.
func TestTheCheckTaskNamesWhatWokeItsOwnLook(t *testing.T) {
	t.Parallel()
	for _, tc := range checkTaskWakes {
		t.Run(tc.name, func(t *testing.T) {
			task := checkTaskFor(tc.cause, tc.detail, false)
			if !strings.Contains(task, tc.woke) {
				t.Errorf("the task of a look woken by %s = %q, want it to say %q", tc.name, task, tc.woke)
			}
			// The first line is the one a resumed session tells the check from its last phase task
			// by, and the skills and the legion tool's description quote it.
			if want := "Production check of LEGION-208: A production check.\n"; !strings.HasPrefix(task, want) {
				t.Errorf("the task of a look woken by %s opens %q, want it to open %q", tc.name, task, want)
			}
		})
	}
}

// Nothing the daemon reads from a deployment wakes a check any more: no Dispatch `issue.deployed`,
// no Dispatch build, no boot of the daemon's own build and no deploy workflow run. So no look's
// task may name one of them or tell its reader to wait in the session for a deploy, which would
// hold the pod for a wake that never comes. The look ends with the report, and the agent's own
// `wake_at` starts the next one.
func TestNoCheckTaskNamesADeployWakeOrTellsItsReaderToWait(t *testing.T) {
	t.Parallel()
	retired := []string{"issue.deployed", "deploy workflow", "daemon's boot", "Dispatch serving build",
		"Dispatch's build", "the deploy's event", "wakes the check on", "Wait for no deploy",
		"await no reply", "deploy role"}
	for _, tc := range checkTaskWakes {
		for _, last := range []bool{false, true} {
			task := checkTaskFor(tc.cause, tc.detail, last)
			for _, phrase := range retired {
				if strings.Contains(task, phrase) {
					t.Errorf("the task of a look woken by %s (last %t) still says %q", tc.name, last, phrase)
				}
			}
			if want := "Wait for nothing in this session: end the turn with the report."; !strings.Contains(task, want) {
				t.Errorf("the task of a look woken by %s (last %t) = %q, want it to say %q", tc.name, last, task, want)
			}
		}
	}
}

// A pending on a look that is not the check's last names when the next look is due, and the route
// refuses a pending without it (CHECK_WAKE_REQUIRED). Besides that wake, only the bound's look and
// the retry of a look nobody reported start one (checkBound, endLook), and the task says so. On the
// bound's look no look follows, the pending closes the check as not run, and a time there is
// refused (CHECK_WAKE_UNEXPECTED), so that task asks for none and says what to write before
// reporting it.
func TestTheCheckTaskAsksForAWakeOnEveryPendingButTheLastLooks(t *testing.T) {
	t.Parallel()
	const asks = "A pending report also carries wake_at, an RFC 3339 time: when you want your next look."
	task := checkTaskFor(wakeMerge, "merge-43", false)
	if !strings.Contains(task, asks) {
		t.Errorf("the task of a look that is not the last = %q, want it to ask %q", task, asks)
	}
	for _, want := range []string{
		"Besides it, only the look at the check's bound and the retry of a look nobody reported start one.",
		"the daemon stops this process and keeps this session",
		"a task naming the summary you gave as what woke it",
	} {
		if !strings.Contains(task, want) {
			t.Errorf("the task of a look that is not the last = %q, want it to say %q", task, want)
		}
	}
	if retired := "Nothing else starts one."; strings.Contains(task, retired) {
		t.Errorf("the task of a look that is not the last still says %q, though the bound and a retry start a look too", retired)
	}
	last := checkTaskFor(wakeBound, boundText(14*24*time.Hour)+" since the check opened", true)
	if strings.Contains(last, asks) {
		t.Errorf("the last look's task asks for a wake: %q", last)
	}
	for _, want := range []string{
		"This is the last look: no look follows.",
		"This last look's pending carries no wake_at and closes the check as not run",
	} {
		if !strings.Contains(last, want) {
			t.Errorf("the last look's task = %q, want it to say %q", last, want)
		}
	}
}

// A defect a look finds is routed as the tester's prompt routes it (prompts/go/tester.md) and as
// skill://legion-worker/references/findings.md says. A fail of the issue's own requirement starts
// the issue's next change and goes to no controller; a defect outside the issue goes as that
// reference says, and the task names the reference rather than a route of its own. The task is the
// text in front of the tester at every look, so a task that sent every such defect to the tester's
// own controller, or that kept the ask for a decision alone, would overrule the prompt it comes
// with.
func TestTheCheckTaskRoutesADefectAsTheTesterPromptDoes(t *testing.T) {
	t.Parallel()
	for _, last := range []bool{false, true} {
		task := checkTaskFor(wakeMerge, "merge-43", last)
		for _, want := range []string{
			"A fail starts the next change of this issue, so send it to no controller.",
			"A defect outside this issue still goes as skill://legion-worker/references/findings.md says.",
			"An upgrade of Legion or another tool needs no window from a person, also when it restarts or replaces a daemon, running sessions or pods. It takes no ask.",
		} {
			if !strings.Contains(task, want) {
				t.Errorf("the check task (last %t) = %q, want it to say %q", last, task, want)
			}
		}
		for _, retired := range []string{"the controller topic your Legion addressing line names",
			"the controller's role token from your Legion addressing line", "only a defect that needs a decision"} {
			if strings.Contains(task, retired) {
				t.Errorf("the check task (last %t) still says %q", last, retired)
			}
		}
	}
}

// A look's checks come from the issue's newest read of its Verification document (lookChecksOf),
// and a read that holds no answer to read is told apart from an answer that names no check a look
// runs. No read stored, a read that failed and an answer that does not decode each name why, as
// the close's wait does (unreadCause, which adds " since the merge" to no read), and an empty
// answer, which the store refuses to hold (record.Postgres.PutCheckRead), reads as one that does
// not decode. A decoded answer names no cause, whether it lists a check a look runs (an
// after_merge or default_branch check that names no ci_check) or none.
func TestALookTellsAnUnusableReadOfItsChecksFromOneThatNamesNoCheck(t *testing.T) {
	t.Parallel()
	answer := func(checks ...dispatch.CheckBlock) json.RawMessage {
		encoded, err := json.Marshal(answerOf("LEGION-209", nil, checks...))
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	read := func(failure string, answer json.RawMessage) *record.CheckRead {
		return &record.CheckRead{Issue: "LEGION-209", Generation: 3, ReadAt: checkOpened, Failure: failure, Answer: answer, RecordedAt: checkOpened}
	}
	after := dispatch.CheckBlock{BlockID: "c-after", ArtifactID: "verification", When: dispatch.CheckAfterMerge}
	branch := dispatch.CheckBlock{BlockID: "c-branch", ArtifactID: "verification", When: dispatch.CheckDefaultBranch}
	before := dispatch.CheckBlock{BlockID: "c-before", ArtifactID: "verification", When: dispatch.CheckBeforeMerge}
	ci := dispatch.CheckBlock{BlockID: "c-after-ci", ArtifactID: "verification", When: dispatch.CheckAfterMerge, CICheck: "deploy"}
	for _, tc := range []struct {
		name   string
		read   *record.CheckRead
		checks []dispatch.CheckBlock
		unread string
	}{
		{name: "no read", unread: "no read of the checks"},
		{name: "a read that failed", read: read("502 BAD_GATEWAY", nil), unread: "the read failed: 502 BAD_GATEWAY"},
		{name: "an answer that does not decode", read: read("", json.RawMessage(`{"results": {"checks": 7}}`)), unread: "the read's answer does not decode"},
		{name: "an empty answer", read: read("", nil), unread: "the read's answer does not decode"},
		{name: "an answer whose checks are each before_merge or CI's", read: read("", answer(before, ci))},
		{name: "an answer with an after_merge and a default_branch check", read: read("", answer(before, after, ci, branch)),
			checks: []dispatch.CheckBlock{after, branch}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checks, unread := lookChecksOf(tc.read)
			if unread != tc.unread || !reflect.DeepEqual(checks, tc.checks) {
				t.Fatalf("the look's checks of %s = %+v, unread %q; want %+v, unread %q", tc.name, checks, unread, tc.checks, tc.unread)
			}
		})
	}
}

// A look whose newest read of the Verification document holds no answer to read is told so: its
// task says that read is not usable and why, that the daemon asked for a fresh read, how to read
// the checks with dispatch results, which of them to run and the commit each result is recorded
// at, and never that the document names no check. The task of a decoded read that names no check
// a look runs keeps the sentence saying so, and a task with checks lists each one, with the commit
// its result is recorded at, in place of that sentence. Neither the task of a read that is not
// usable nor that of a decoded read that names no check lists a check, so neither speaks of each
// check above, at a look and at the last look: the pass verdict asks for a passing result of each
// check the role runs.
func TestTheCheckTaskNamesAnUnusableReadAndHowToReadTheChecks(t *testing.T) {
	t.Parallel()
	issue := record.Issue{Key: "LEGION-208", Title: "A production check"}
	check := record.ProductionCheck{Issue: issue.Key, Repo: "sjawhar/legion", Number: 43, MergeSHA: "merge-43", OpenedAt: checkOpened, Looks: 2}
	after := dispatch.CheckBlock{BlockID: "c-after", ArtifactID: "verification", When: dispatch.CheckAfterMerge}
	for _, last := range []bool{false, true} {
		empty := checkTask(issue, check, checkTaskLookID, wakeMerge, "merge-43", last, nil, "")
		if !strings.Contains(empty, checkTaskNamesNoCheck) {
			t.Fatalf("the task (last %t) of a decoded read that names no check a look runs = %q, want it to say %q", last, empty, checkTaskNamesNoCheck)
		}
		if strings.Contains(empty, "each check above") {
			t.Errorf("the task (last %t) of a decoded read that names no check a look runs = %q, want no reference to checks above when none are listed", last, empty)
		}
		listed := checkTask(issue, check, checkTaskLookID, wakeMerge, "merge-43", last, []dispatch.CheckBlock{after}, "")
		if strings.Contains(listed, checkTaskNamesNoCheck) {
			t.Fatalf("the task (last %t) with a check = %q, want no word that the document names no check", last, listed)
		}
		for _, want := range []string{"\nRun each check below in production, and record each result with dispatch result.",
			"\nCheck c-after, when after_merge: record its result at a commit of the merge's branch that holds merge commit merge-43."} {
			if !strings.Contains(listed, want) {
				t.Fatalf("the task (last %t) with a check = %q, want it to say %q", last, listed, want)
			}
		}
		for _, unread := range []string{"no read of the checks", "the read failed: 502 BAD_GATEWAY", "the read's answer does not decode"} {
			task := checkTask(issue, check, checkTaskLookID, wakeMerge, "merge-43", last, nil, unread)
			if strings.Contains(task, "names no check for this look to run") {
				t.Fatalf("the task (last %t) of a read that is not usable (%s) = %q, want no word that the document names no check", last, unread, task)
			}
			if !strings.Contains(task, "Report pass once each check you run has a result that passes at its commit.") {
				t.Fatalf("the task (last %t) of a read that is not usable (%s) = %q, want the pass verdict to require a passing result for each check run", last, unread, task)
			}
			if strings.Contains(task, "each check above") {
				t.Fatalf("the task (last %t) of a read that is not usable (%s) = %q, want no reference to checks above when none are listed", last, unread, task)
			}
			lines := strings.Split(task, "\n")
			at := slices.IndexFunc(lines, func(line string) bool { return strings.Contains(line, "is not usable") })
			if at < 0 {
				t.Fatalf("the task (last %t) of a read that is not usable (%s) = %q, want a line saying so", last, unread, task)
			}
			line := lines[at]
			for _, want := range []string{"The newest read of the Verification document is not usable", unread, "The daemon asked for a fresh read of the checks.",
				"`dispatch results --issue LEGION-208`", "after_merge or default_branch check", "names no ci_check",
				"Record a production or graph check's result at the commit of the build the live system runs, which holds merge commit merge-43.",
				"Record any other check's result at a commit of the merge's branch that holds merge commit merge-43."} {
				if !strings.Contains(line, want) {
					t.Fatalf("the task's line of a read that is not usable (last %t) = %q, want it to say %q", last, line, want)
				}
			}
		}
	}
}
