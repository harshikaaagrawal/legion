package docs

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/docs/docstest"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testcleanup"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The check blocks of checksDocument: firstCheck and secondCheck are the attributes c-first and
// c-second open with in the approved version, firstWords the words of c-first, and gainedMarks the
// two marks a version adds to one of them, what the check reads and the program it reads.
const (
	firstCheck  = `surface="cli" run="go test ./first" when="before_merge"`
	secondCheck = `surface="api" run="go test ./second" when="before_merge"`
	firstWords  = "The first check passes."
	gainedMarks = ` subject="production" program="dispatch"`
)

// checksDocument is a document of two check blocks, as a Verification document holds them: c-first
// opening with the attributes first and holding words, and c-second opening with second. Each
// opening line writes its attributes in the order the block schema declares them, as pmdoc.Render
// writes them, so a stored version of it reads back byte for byte.
func checksDocument(first, words, second string) string {
	return "Checks\n\n" +
		":::check{#c-first " + first + "}\n" + words + "\n:::\n\n" +
		":::check{#c-second " + second + "}\nThe second check passes.\n:::\n"
}

// checkMarksReason is the reason the marks' case records when it alone carried the approval of
// version from: the opening every carry case writes (carriedReasonPrefix), then that case's change
// and carriedReasonEnd, spelled out byte for byte.
func checkMarksReason(from int) string {
	return fmt.Sprintf("Carried forward from the approval of version %d: the marks its check blocks gained, subject or program, where the approved blocks held neither, were the whole change since it.", from)
}

// seededChecksDocument creates markdown as a document, whose version 1 it is, starts a service
// that settles only when the test asks (stagedAhead) and carries by the carry's rules alone
// (formKept), and seeds the document's live text with the same markdown. It runs no settlement,
// so an ask block the document holds has no row for the carry to read yet
// (seededCheckAndAskDocument settles one).
func seededChecksDocument(t *testing.T, markdown string) (*store.Store, *Service, string) {
	t.Helper()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, markdown)
	service := New(Deps{Store: database, Events: events.NewBroker(), Settle: stagedAhead})
	service.SetFormGate(formKept)
	testcleanup.Add(t, func() {
		if err := docstest.Shutdown(t, context.Background(), service); err != nil {
			t.Errorf("shutdown document service: %v", err)
		}
	})
	seedServiceText(t, service, artifactID, markdown)
	return database, service, artifactID
}

// An edit that only adds the marks does not reword a check (the spec's Decision of that name).
// Alice approves version 1 of a document of two check blocks; the live tree takes one edit, and
// the agent names version 2 from it, which runs the carry. Her approval carries to version 2 where
// a check block she approved with neither `subject` nor `program` gains one or both and nothing
// else changes, beside a check she approved with a mark that keeps it, and the carried review names
// the marks' case alone (checkMarksCase). It does not carry where the check's words or another of
// its attributes change beside the marks, where the block she approved already held a mark that the
// version changes, or where another block's words change beside a check that gains them. Each
// version is held to the row's text byte for byte, so each row decides on the edit it names.
func TestAnApprovalCarriesOverAnEditThatOnlyAddsTheMarks(t *testing.T) {
	t.Parallel()
	const reworded = "The first check passes twice."
	approved := checksDocument(firstCheck, firstWords, secondCheck)
	for _, row := range []struct {
		name     string
		approved string
		version  string
		carries  bool
	}{
		{"a check approved with neither mark gains both", approved, checksDocument(firstCheck+gainedMarks, firstWords, secondCheck), true},
		{"a check approved with neither mark gains subject alone", approved, checksDocument(firstCheck+` subject="production"`, firstWords, secondCheck), true},
		{"a check approved with neither mark gains program alone", approved, checksDocument(firstCheck+` program="dispatch"`, firstWords, secondCheck), true},
		{"the check gains both and its words change", approved, checksDocument(firstCheck+gainedMarks, reworded, secondCheck), false},
		{"the check gains both and its surface changes", approved, checksDocument(`surface="browser" run="go test ./first" when="before_merge"`+gainedMarks, firstWords, secondCheck), false},
		{"a check approved with subject code changes it", checksDocument(firstCheck+` subject="code"`, firstWords, secondCheck), checksDocument(firstCheck+gainedMarks, firstWords, secondCheck), false},
		{"a check approved with subject code keeps it while the other gains both", checksDocument(firstCheck+` subject="code"`, firstWords, secondCheck), checksDocument(firstCheck+` subject="code"`, firstWords, secondCheck+gainedMarks), true},
		{"the second check gains both while the first one's words change", approved, checksDocument(firstCheck, reworded, secondCheck+gainedMarks), false},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			database, service, artifactID := seededChecksDocument(t, row.approved)
			if stored := storedVersionMarkdown(t, database, artifactID, 1); stored != row.approved {
				t.Fatalf("version 1 = %q, want the approved text %q byte for byte", stored, row.approved)
			}
			approveStoredVersion(t, database, artifactID, 1, "alice")

			edited, err := pmdoc.Parse(row.version)
			if err != nil {
				t.Fatalf("parse the version's text: %v", err)
			}
			editLiveTree(t, service, artifactID, func(*pmdoc.Node) *pmdoc.Node { return edited })
			joined(t, service, func(ctx context.Context, tx pgx.Tx) error {
				_, err := service.NamedVersion(ctx, artifactID, "Named by the agent", model.Actor{Kind: "session", ID: "session-0123456789abcdef"})
				return err
			})
			if named := latestVersionNumber(t, service, artifactID); named != 2 {
				t.Fatalf("the latest version is %d after the named version, want 2", named)
			}
			if stored := storedVersionMarkdown(t, database, artifactID, 2); stored != row.version {
				t.Fatalf("version 2 = %q, want the row's text %q byte for byte", stored, row.version)
			}

			reviews, approvals := carriedReviews(t, database, artifactID)
			if !row.carries {
				if reviews != 1 || approvals != 0 {
					t.Fatalf("reviews = %d, artifact.approved events = %d; want alice's approval of version 1 alone and no event", reviews, approvals)
				}
				return
			}
			if reviews != 2 || approvals != 1 {
				t.Fatalf("reviews = %d, artifact.approved events = %d; want alice's approval carried to version 2", reviews, approvals)
			}
			if reason := approvedReasonAt(t, service, artifactID, 2); reason != checkMarksReason(1) {
				t.Fatalf("the review carried to version 2 reads %q, want %q", reason, checkMarksReason(1))
			}
		})
	}
}

// checkAndAskDocument is a document of one check block, c-first, which holds neither mark, and one
// ask block, region, as regionSpec holds it.
const checkAndAskDocument = "Checks\n\n" +
	":::check{#c-first " + firstCheck + "}\n" + firstWords + "\n:::\n\n" +
	":::ask{#region urgency=\"low\" multiple=\"false\"}\nWhich region goes first?\n\n- East: The quiet one.\n- West: The busy one.\n:::\n"

// seededCheckAndAskDocument is seededChecksDocument over checkAndAskDocument, returned once
// settlement has indexed the ask block as an ask of the document, the row the carry reads
// (asksAgreeWithTheirNodes). That settlement runs at once (SettleNow), and it is the last one
// before the test's cleanup, as seededRegionDocument's is: no settlement versions an answer on its
// own before the test names a version.
func seededCheckAndAskDocument(t *testing.T) (*store.Store, *Service, string) {
	t.Helper()
	database, service, artifactID := seededChecksDocument(t, checkAndAskDocument)
	service.SettleNow(artifactID)
	testwait.Until(t, "settlement to index the block", func() (int, bool) {
		var rows int
		if err := database.Pool.QueryRow(context.Background(), `select count(*) from asks where block_artifact_id = $1 and block_id = 'region'`, artifactID).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		return rows, rows == 1
	})
	return database, service, artifactID
}

// attributeRemovalChainReason is the reason R5's case records when it alone carried an approval
// that had been carried to version to from the approval of version from: the opening naming
// version from (carriedReasonPrefix), that case's change, and carriedChainReasonEnd naming version
// to, spelled out byte for byte.
func attributeRemovalChainReason(from, to int) string {
	return fmt.Sprintf("Carried forward from the approval of version %d: the server-owned attributes of its ask blocks, which hold no answer, were the whole change since version %d, which that approval was carried to.", from, to)
}

// checkMarksChainReason is attributeRemovalChainReason for the marks' case.
func checkMarksChainReason(from, to int) string {
	return fmt.Sprintf("Carried forward from the approval of version %d: the marks its check blocks gained, subject or program, where the approved blocks held neither, were the whole change since version %d, which that approval was carried to.", from, to)
}

// An approval carried by one case and then by the other names, in the second carry's reason, both
// the version the person approved and the version the second carry compared with, the one the
// first carried that approval to: its changes are those since that version alone. Alice approves
// a document of an unmarked check block and an ask block; the agent names a version after one
// change - the check gains both marks, or alice answers the ask, which a version keeps as the
// block's state, answerer and time (keptAskState) - and it carries her approval by that change's
// case alone, whose reason says the change is the whole change since her version. The agent then
// names a version after the other change, which carries the carried approval by the other case
// alone, and its reason says that change is the whole change since the version the first carry
// wrote, which it names beside hers (carriedChainReasonEnd): said to be the whole change since
// hers, as it was, the reason was false. The reason still opens on her version, and the carried
// review records that version (carries_version).
func TestACarriedApprovalCarriedAgainNamesTheVersionItWasCarriedTo(t *testing.T) {
	t.Parallel()
	gainMarks := func(t *testing.T, service *Service, artifactID string) {
		t.Helper()
		editLiveTree(t, service, artifactID, func(tree *pmdoc.Node) *pmdoc.Node {
			pmdoc.Walk(tree, func(node *pmdoc.Node) bool {
				if node.Type == "check" && node.ID() == "c-first" {
					node.Attrs.Block["subject"], node.Attrs.Block["program"] = "production", "dispatch"
				}
				return true
			})
			return tree
		})
	}
	answer := func(t *testing.T, service *Service, artifactID string) {
		t.Helper()
		answerBlockAs(t, service, artifactID, "region", "alice", []string{"East"})
	}
	for _, row := range []struct {
		name          string
		first, second func(t *testing.T, service *Service, artifactID string)
		firstReason   func(from int) string
		secondReason  func(from, to int) string
	}{
		{"the marks, then the ask block's server-owned attributes", gainMarks, answer, checkMarksReason, attributeRemovalChainReason},
		{"the ask block's server-owned attributes, then the marks", answer, gainMarks, attributeRemovalReason, checkMarksChainReason},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			database, service, artifactID := seededCheckAndAskDocument(t)
			approved := latestVersionNumber(t, service, artifactID)
			approveStoredVersion(t, database, artifactID, approved, "alice")
			named := func(summary string) int {
				t.Helper()
				joined(t, service, func(ctx context.Context, tx pgx.Tx) error {
					_, err := service.NamedVersion(ctx, artifactID, summary, model.Actor{Kind: "session", ID: "session-0123456789abcdef"})
					return err
				})
				return latestVersionNumber(t, service, artifactID)
			}

			row.first(t, service, artifactID)
			if first := named("The first change"); first != approved+1 {
				t.Fatalf("the latest version is %d after the first named version, want %d", first, approved+1)
			}
			if reason, want := approvedReasonAt(t, service, artifactID, approved+1), row.firstReason(approved); reason != want {
				t.Fatalf("the review carried to version %d reads %q, want %q", approved+1, reason, want)
			}

			row.second(t, service, artifactID)
			if second := named("The second change"); second != approved+2 {
				t.Fatalf("the latest version is %d after the second named version, want %d", second, approved+2)
			}
			markdown := storedVersionMarkdown(t, database, artifactID, approved+2)
			if !strings.Contains(markdown, ":::check{#c-first "+firstCheck+gainedMarks+"}\n") ||
				!strings.Contains(askOpeningLine(markdown, "region"), ` state="answered" answered_by="alice" answered_at="`) {
				t.Fatalf("version %d = %q, want the check holding both marks and the ask block holding alice's answer's kept state", approved+2, markdown)
			}
			if reviews, approvals := carriedReviews(t, database, artifactID); reviews != 3 || approvals != 2 {
				t.Fatalf("reviews = %d, artifact.approved events = %d; want alice's approval carried to version %d and then to version %d", reviews, approvals, approved+1, approved+2)
			}
			want := row.secondReason(approved, approved+1)
			reason := approvedReasonAt(t, service, artifactID, approved+2)
			if reason != want {
				t.Fatalf("the review carried to version %d reads %q, want %q", approved+2, reason, want)
			}
			var carries *int
			if err := database.Pool.QueryRow(context.Background(), `
				select carries_version from artifact_reviews where artifact_id = $1 and version = $2 and state = 'approved'
			`, artifactID, approved+2).Scan(&carries); err != nil {
				t.Fatalf("read the carry of version %d: %v", approved+2, err)
			}
			if carries == nil {
				t.Fatalf("the review carried to version %d records no carries_version, want version %d, the one alice approved", approved+2, approved)
			}
			if *carries != approved {
				t.Fatalf("the review carried to version %d records carries_version %d, want version %d, the one alice approved", approved+2, *carries, approved)
			}
		})
	}
}
