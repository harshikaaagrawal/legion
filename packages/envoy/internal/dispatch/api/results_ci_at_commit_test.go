// results_ci_at_commit_test.go holds GET /api/v1/issues/{key}/results?at=<commit> for a check CI
// proves: its `ci` answers about the commit the reader named and about no other commit. The issue
// holds two open pull requests whose heads differ, and the run the check names is on one of them.
package api

import (
	"fmt"
	"net/http"
	"reflect"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/model"
)

// ciAtCommitNoHead is a commit that heads no pull request of the issue.
const ciAtCommitNoHead = "d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4"

// TestAReadAtACommitAnswersACheckCIProvesAtThatCommitAlone: H1 heads #70 and carries a run of
// go-checks that passed, and H2 heads #71, the open pull request of the highest number, and
// carries none. A read that names no commit, and a read at H2, answer H2's read, as before. A read
// at H1 answers H1's read, which the derivation made at that head. A read at a commit that heads
// no pull request holds no result there, names that commit and each head the check is derived
// at, and asks GitHub nothing about that commit.
func TestAReadAtACommitAnswersACheckCIProvesAtThatCommitAlone(t *testing.T) {
	t.Parallel()
	github := newCIEachHeadGitHub()
	handler, database, _ := resultsGitHubServed(t, map[string]bool{"acme/widgets": true}, nil, "main",
		func(string, string) (int, string) { return http.StatusOK, "diverged" }, github.serve)
	issue := issueInRepository(t, handler, "RESCIAT", "acme/widgets", "A check CI proves read at a commit")
	uploadDocument(t, handler, "/api/v1/issues/"+issue.Key, "verification.md", ciEachHeadVerification)
	writeHead(t, database, "acme/widgets", 70, ciEachHeadH1, "open", issue.Key)
	writeHead(t, database, "acme/widgets", 71, ciEachHeadH2, "open", issue.Key)
	github.set("acme/widgets", ciEachHeadH1, completedRun(81, "go-checks", "success"))
	github.set("acme/widgets", ciEachHeadH2, completedRun(82, "lint", "success"))

	atNewest := checkOf(t, readResults(t, handler, issue.Key), "c1").CI
	want := &model.CheckCI{
		Run: "go-checks", State: model.CIStateNoResult, Case: ciCaseAbsent,
		Detail: fmt.Sprintf("No CI run named go-checks is on %s, the head of acme/widgets#71.", ciEachHeadH2),
		Line:   "- Check c1 (before_merge): CI run go-checks has no result (absent)",
		Commit: ciEachHeadH2, Repo: "acme/widgets",
	}
	if !reflect.DeepEqual(atNewest, want) {
		t.Fatalf("the read that names no commit answers ci %+v, want the read at H2 %+v", atNewest, want)
	}
	if atH2 := checkOf(t, readResultsAt(t, handler, issue.Key, ciEachHeadH2), "c1").CI; !reflect.DeepEqual(atH2, want) {
		t.Fatalf("the read at H2 answers ci %+v, want the read at H2 %+v", atH2, want)
	}

	atH1 := checkOf(t, readResultsAt(t, handler, issue.Key, ciEachHeadH1), "c1")
	want = &model.CheckCI{
		Run: "go-checks", State: model.CIStatePass, Case: "success",
		Detail: fmt.Sprintf("CI run go-checks concluded success at %s, the head of acme/widgets#70.", ciEachHeadH1),
		Line:   fmt.Sprintf("- Check c1 (before_merge): pass at %s, from CI run go-checks. The server builds at the head.", ciEachHeadH1),
		Commit: ciEachHeadH1, Repo: "acme/widgets", Result: ciResultIDPrefix + "81",
	}
	if !reflect.DeepEqual(atH1.CI, want) {
		t.Errorf("the read at H1 answers ci %+v, want the read at H1 %+v", atH1.CI, want)
	}
	if atH1.PassStands.Answer != model.PassStandsYes {
		t.Fatalf("the read at H1 answers pass_stands %+v, want yes from the pass derived at H1", atH1.PassStands)
	}

	asked := github.requests("acme/widgets", ciAtCommitNoHead)
	atNoHead := checkOf(t, readResultsAt(t, handler, issue.Key, ciAtCommitNoHead), "c1")
	want = &model.CheckCI{
		Run: "go-checks", State: model.CIStateNoResult, Case: "not_derived_at",
		Detail: fmt.Sprintf("Dispatch holds no result of this check at %s, since it derives the check only at %s, the head of acme/widgets#71 and at %s, the head of acme/widgets#70.",
			ciAtCommitNoHead, ciEachHeadH2, ciEachHeadH1),
		Line:   "- Check c1 (before_merge): CI run go-checks has no result (not_derived_at)",
		Commit: ciAtCommitNoHead,
	}
	if !reflect.DeepEqual(atNoHead.CI, want) {
		t.Errorf("the read at a commit no pull request heads answers ci %+v, want %+v", atNoHead.CI, want)
	}
	if atNoHead.PassStands.Answer == model.PassStandsYes {
		t.Fatalf("the read at a commit no pull request heads answers pass_stands %+v, want no pass standing", atNoHead.PassStands)
	}
	if again := github.requests("acme/widgets", ciAtCommitNoHead); again != asked {
		t.Fatalf("the read at %s asked GitHub for its check runs %d times, want none", ciAtCommitNoHead, again-asked)
	}
}
