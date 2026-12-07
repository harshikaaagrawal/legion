package api

import (
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/cputest"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
)

// Saving a document takes time linear in a pathological run over the tested ladder sizes
// (LEGION-465). Before the fix Postgres's search indexing read a run of `a_` or `q_` in quadratic
// time, and pmdoc parsed `a_b*` in nearly quadratic time. On one loaded machine, before the fix
// and after it at the same moment, 64 KiB of `a_` saved in 46 s and 0.3 s, 128 KiB of `a_b*` in
// 33 s and 1.3-2.1 s, an issue titled with 32 KiB of `q_` in 12 s and 0.06-0.17 s, and the
// duplicate check against a 16 KiB title took 18-21 s and 0.12-0.31 s. Times after the fix follow
// the runner's load, so no wall-clock bound holds on every runner; each save is timed at growing
// sizes instead, and its growth is bounded (growsLinearly).
//
// A ladder's first size is small enough that the request's own cost is most of its time, about
// the same before the fix and after (1 KiB of `a_`: 39-48 ms before, 51-61 ms after); its second
// is where the code before the fix is many times slower, so that code fails the first step by
// several times the bound. Written as paragraph text, the larger runs make more elements than one
// write may (TestUploadRefusesADocumentTooLargeToStore), so each run is a code block's text: the
// document stores it whole and search indexes it whole, which is where the time went, and pmdoc's
// linear-time test holds the parser on the same runs. The `)_` ladder stops at 256 KiB, as before
// the element limit. `)_` saved in linear time before the fix too and is held to the same growth.
//
// A comment, a comment edit, a message and a broadcast hold up to contracts.DispatchBlockUnits
// characters in one block - 32,000 since INFRA-45, sixteen times the 2,000 that was too short
// for a ladder to tell the code before the fix from the code after it, whose removed timings
// measured a 2,000-character `a_` comment at 51 ms before the fix and 56 ms after. That bound is
// laddered here ("comment a_"), a one-block `a_` comment at it being the longest pathological
// text a caller can write outside a document; growsLinearly is what holds it, so a write that
// stops being bounded at the block bound fails this test rather than waiting for a reader to
// notice. An issue title is capped at 1,000 (contracts.IssueTitleMax), too short to ladder; the
// title's ladders, and the duplicate check's against a stored title, went with the title cap
// (TestIssueTitlesAreCappedOnCreateAndRetitle). Every one of these texts
// is indexed through the search_text the document ladders time.
//
// Settlement is held off. A document's settlement holds its issue's row while it renders, so a
// save timed while one ran would count the wait for it; and the test server's shutdown, which
// would otherwise spend its drain budget settling 1 MiB documents, finds no document loaded and
// leaves each to resume.
func TestSavingAPathologicalBodyIsBounded(t *testing.T) {
	// Not parallel: it holds wall-clock save times to a growth ratio (growsLinearly over time.Since),
	// which the package's parallel tests would share the machine with.
	handler, _, _ := newTestServer(t, testServerOptions{settle: time.Hour})
	issue := createArtifactIssue(t, handler)
	documents := 0
	for _, test := range []struct {
		shape string
		sizes []int
	}{
		{"a_", []int{1 << 10, 64 << 10, 1 << 20}},
		{"a_b*", []int{2 << 10, 128 << 10, 1 << 20}},
		{")_", []int{256, 16 << 10, 256 << 10}},
	} {
		t.Run("document "+test.shape, func(t *testing.T) {
			growsLinearly(t, "saving a document of `"+test.shape+"`", test.sizes, func(size int) time.Duration {
				documents++
				const fence = "```\n"
				body := fence + strings.Repeat(test.shape, (size-2*len(fence)-1)/len(test.shape)) + "\n" + fence
				started := time.Now()
				response := multipartRequest(t, handler, "/api/v1/issues/"+issue.Key+"/artifacts", map[string]string{
					"name": fmt.Sprintf("pathological-%d.md", documents),
				}, "body.md", "text/markdown", []byte(body), "alice")
				elapsed := time.Since(started)
				if response.Code != http.StatusCreated {
					t.Fatalf("upload %s of %q: status=%d body=%.200s", sizeText(size), test.shape, response.Code, response.Body.String())
				}
				return elapsed
			})
		})
	}
	// A comment's whole body is one search_text run, as a document's is, so the same pathological
	// shape is timed at the longest block a caller may send, in three rungs derived from it: the
	// block bound is a thirty-second of the largest document rung, enough of a span for a ladder
	// since INFRA-45.
	t.Run("comment a_", func(t *testing.T) {
		const shape = "a_"
		sizes := []int{contracts.DispatchBlockUnits / 32, contracts.DispatchBlockUnits / 4, contracts.DispatchBlockUnits}
		growsLinearly(t, "writing a comment of `"+shape+"`", sizes, func(size int) time.Duration {
			body := strings.Repeat(shape, size/len(shape))
			started := time.Now()
			response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{
				"body": body,
			}, "alice")
			elapsed := time.Since(started)
			if response.Code != http.StatusCreated {
				t.Fatalf("comment of %s of %q: status=%d body=%.200s", sizeText(size), shape, response.Code, response.Body.String())
			}
			return elapsed
		})
	})
	// Replacing a document of many short blocks with as many others, every block changing type,
	// takes time linear in its blocks (LEGION-465): pmdoc wrote each new block at its own index,
	// walking the document to it, so the replacement grew with the square of its blocks. A quote of
	// n headings replaced with a quote of n rules took 34 ms of server CPU at 682 blocks and 10.5 s
	// at 21,844, the most one write's element limit allows of it, before the fix, and 27 ms and
	// 1.5 s after it, on one machine at a load of 309 to 343. Replaced blocks that stand apart, kept
	// blocks between them, still cost a walk each in ygo (pmdoc's TestUpdateIsLinearInTheBlockCount).
	// Each rung is timed in CPU, since a rung's wall time at these sizes is mostly the request's own
	// cost and the runner's load, over as many replacements, each of a document of its own, as the
	// clock needs to resolve their time (cputest.MeasureThread); each replacement's base is read
	// before the window opens.
	//
	// Every rung holds more blocks than a write indexes in its own request (docs'
	// deferBlockIndexBlocks, 2,000; the quote is a block of its own), so each rung's replacement
	// leaves its blocks to the block-index reconciliation and every window does the same kinds of
	// work. A first rung of 682 blocks indexed its blocks in the request where the larger rungs did
	// not, so it timed work they left out, and the bound on them, a multiple of its time, was
	// looser by that work. The first rung is a tenth of the largest, so the ladder grows 5 and 10
	// times: a save linear in its blocks grows at most that much, inside bounds of 20 and 40, and a
	// quadratic one 25 and 100 times.
	//
	// The clock is the request's own thread's (cputest.OnThread), not the process's: the handler
	// serves each request on this test's goroutine and the save does its work there, so the thread
	// clock counts the save and leaves out the garbage collector's mark workers. Those mark the
	// whole process's heap, which in a package run holds whatever earlier tests left live, and a
	// collection lands in a window when it falls due, not because of what the window's save does.
	// The thread clock needs no collector settings, and it also leaves out every other goroutine,
	// which the process clock counts.
	// On the process clock the ladder's earlier rungs, 682 to 21,844 blocks, read 26 ms at 3 KiB
	// against 6.33 s at 127 KiB at a load of about 1,060, where the same test alone at that load
	// read 21 ms against 968 ms. With 6 GiB kept live beside it and GOGC=5, so that a collection
	// of that heap fell due in nearly every large window, the process clock failed those rungs 10
	// runs of 10, reading up to 19.6 s at 127 KiB, and the thread clock passed 10 of 10, reading
	// 0.49-1.19 s there against 12-23 ms at 3 KiB. A quadratic step planted in pmdoc's Update or in
	// the docs service's replacement still fails the ladder. No test in this package calls
	// t.Parallel.
	t.Run("replacing many blocks", func(t *testing.T) {
		const from, to = "> #\n", "> ***\n"
		owner := "/api/v1/issues/" + issue.Key + "/artifacts"
		growsLinearly(t, "replacing a quote of headings with a quote of rules", []int{2_184 * len(to), 10_922 * len(to), 21_844 * len(to)}, func(size int) time.Duration {
			blocks := size / len(to)
			headings, rules := []byte(strings.Repeat(from, blocks)), []byte(strings.Repeat(to, blocks))
			upload := func(fields map[string]string, body []byte) {
				response := multipartRequest(t, handler, owner, fields, "body.md", "text/markdown", body, "alice")
				if response.Code != http.StatusCreated {
					t.Fatalf("upload %d blocks of %q: status=%d body=%.200s", blocks, body[:len(from)], response.Code, response.Body.String())
				}
			}
			return cputest.MeasureThread(func(runs int) func() {
				replacements := make([]map[string]string, runs)
				for i := range replacements {
					documents++
					name := fmt.Sprintf("many-blocks-%d.md", documents)
					upload(map[string]string{"name": name}, headings)
					replacements[i] = map[string]string{"name": name, "precondition": encodeUploadBase(t, uploadBaseNamed(t, handler, owner, name))}
				}
				return func() {
					for _, fields := range replacements {
						upload(fields, rules)
					}
				}
			})
		})
	})
}

// TestGrowsLinearlyRejectsQuadraticFinalRung proves the final-rung bound stays anchored to the
// first rung, even when a prior rung fills the permitted per-step growth. The helper must fail for
// both an ordinary first sample and one artificial slow first sample.
func TestGrowsLinearlyRejectsQuadraticFinalRung(t *testing.T) {
	t.Parallel()
	for _, slowFirstSample := range []bool{false, true} {
		t.Run(fmt.Sprintf("slow first sample %t", slowFirstSample), func(t *testing.T) {
			command := exec.Command(os.Args[0], "-test.run=^TestGrowsLinearlyRejectsQuadraticFinalRungHelper$")
			command.Env = append(os.Environ(), fmt.Sprintf("GROWS_LINEARLY_SLOW_FIRST=%t", slowFirstSample))
			output, err := command.CombinedOutput()
			if err == nil {
				t.Fatalf("quadratic final rung passed:\n%s", output)
			}
			if !strings.Contains(string(output), "at "+sizeText(quadraticFinalRung)) {
				t.Fatalf("quadratic final rung failed unexpectedly:\n%s", output)
			}
		})
	}
}

// quadraticFinalRung is the last size of the helper's ladder, the rung whose time grows
// quadratically and fails the bound.
const quadraticFinalRung = 64

func TestGrowsLinearlyRejectsQuadraticFinalRungHelper(t *testing.T) {
	t.Parallel()
	slowFirstValue, helper := os.LookupEnv("GROWS_LINEARLY_SLOW_FIRST")
	if !helper {
		t.Skip("subprocess helper")
	}
	slowFirstSample := slowFirstValue == "true"
	firstSamples := 0
	growsLinearly(t, "a quadratic final rung", []int{1, 8, quadraticFinalRung}, func(size int) time.Duration {
		switch size {
		case 1:
			firstSamples++
			if slowFirstSample && firstSamples == 1 {
				return 50 * time.Millisecond
			}
			return time.Millisecond
		case 8:
			return 32 * time.Millisecond
		case quadraticFinalRung:
			return time.Duration(size*size/4) * time.Millisecond
		default:
			t.Fatalf("unexpected size %d", size)
			return 0
		}
	})
}

// growthAllowance is the permitted variation in time per input byte from the first rung. A linear
// save takes no more time per input byte as it grows, so each later rung may take four times the
// first rung's time per byte. Quadratic growth exceeds that headroom across this ladder's input
// ratios.
const growthAllowance = 4

// growsLinearly times a three-rung ladder and compares each later rung with the first. The first
// size, where the request's own cost is most of the time, is timed three times before the second
// size and three times after it, and the fastest of the six kept: the first save's warm-up does
// not count as that cost, and a load spike inflates it only if it lasts all six first-rung saves.
// A rung over the bound is timed again and keeps the faster time, so a one-save load spike is not
// read as growth.
func growsLinearly(t *testing.T, what string, sizes []int, timed func(size int) time.Duration) {
	t.Helper()
	firstSize, secondSize, thirdSize := sizes[0], sizes[1], sizes[2]
	first := func() time.Duration { return min(timed(firstSize), timed(firstSize), timed(firstSize)) }
	firstTook := first()

	secondTook := timed(secondSize)
	firstTook = min(firstTook, first())
	checkLinearGrowth(t, what, firstSize, firstTook, secondSize, secondTook, timed)

	thirdTook := timed(thirdSize)
	checkLinearGrowth(t, what, firstSize, firstTook, thirdSize, thirdTook, timed)
}

func checkLinearGrowth(t *testing.T, what string, firstSize int, firstTook time.Duration, size int, took time.Duration, timed func(size int) time.Duration) {
	t.Helper()
	growth := size / firstSize
	bound := time.Duration(growthAllowance*growth) * firstTook
	if took > bound {
		t.Logf("%s: %s at %s against %s at %s is over the bound; timing it again", what, took.Round(time.Millisecond), sizeText(size), firstTook.Round(time.Millisecond), sizeText(firstSize))
		took = min(took, timed(size))
	}
	ratio := float64(took) / float64(firstTook)
	if took > bound {
		t.Fatalf("%s took %s at %s, %.0f times the %s it took at %s: the input grew %d times, and a save linear in it may grow %d times at most (growthAllowance)",
			what, took.Round(time.Millisecond), sizeText(size), ratio, firstTook.Round(time.Millisecond), sizeText(firstSize), growth, growthAllowance*growth)
	}
	t.Logf("%s: %s at %s, %s at %s, %.1f times for an input %d times larger (at most %d)", what, firstTook.Round(time.Millisecond), sizeText(firstSize), took.Round(time.Millisecond), sizeText(size), ratio, growth, growthAllowance*growth)
}

func sizeText(size int) string {
	switch {
	case size >= 1<<20 && size%(1<<20) == 0:
		return fmt.Sprintf("%d MiB", size>>20)
	case size >= 1<<10:
		return fmt.Sprintf("%d KiB", size>>10)
	}
	return fmt.Sprintf("%d B", size)
}

// Ordinary text searches as it did before search_text: a title, a document, a comment, an ask
// with its answer and a message are each found by a word they hold. A word joined to others by
// underscores is still found by itself, and the snippet marks the match.
func TestSearchFindsOrdinaryAndUnderscoredTextAfterSearchText(t *testing.T) {
	t.Parallel()
	handler, _, _ := newTestServer(t, testServerOptions{settle: pastTheRun})
	corpus := seedSearchCorpus(t, handler)
	// All writes finish before the independent searches run.
	message := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+corpus.issueKey+"/messages", map[string]any{
		"body": "set LEGION_E2E_MODEL_GATEWAY_URL and the pod_safety_overlay_name_for_each_role_in_the_bundle_of_prompts_the_daemon_snapshots_at_boot_time first",
	}, "alice")
	if message.Code != http.StatusCreated {
		t.Fatalf("create underscored message: status=%d body=%s", message.Code, message.Body.String())
	}
	messageID := decodeBody[model.Message](t, message).ID
	for _, test := range []struct {
		query, kind, id string
		marked          bool
	}{
		{"astrolabe", "document", corpus.primaryArtifactID, false},
		{"sextant", "comment", corpus.commentID, false},
		{"alidade", "ask", corpus.askID, false},
		{"compass calibration", "message", corpus.messageID, false},
		{"navigation instruments", "issue", corpus.issueKey, false},
		{"legion_e2e_model_gateway_url", "message", messageID, true},
		{"gateway", "message", messageID, true},
		{"snapshots", "message", messageID, true},
		{"boot", "message", messageID, true},
	} {
		t.Run(test.query, func(t *testing.T) {
			t.Parallel()
			results := searchResponse(t, handler, "q="+url.QueryEscape(test.query)).Results
			for _, result := range results {
				if result.Kind == test.kind && result.ID == test.id && (!test.marked || strings.Contains(result.Snippet, "<mark>")) {
					return
				}
			}
			t.Errorf("search %q: no %s %s (marked snippet required: %t) among %d results", test.query, test.kind, test.id, test.marked, len(results))
		})
	}
}

// Each pair of `)_` repetitions makes an emphasis node and two text nodes. Use just over
// the limit, with an extra pair so the input remains over it at either end of a line.
func markdownPastElementLimit() string {
	return strings.Repeat(")_", 2*(pmdoc.MaxDocumentElements/3+2))
}

// A document whose markdown makes more elements than one write may hold is refused as too large
// to store, naming the limit, on a new document (SeedText) and on a replacement (ReplaceText),
// never a 500.
func TestUploadRefusesADocumentTooLargeToStore(t *testing.T) {
	t.Parallel()
	handler, _, _ := newTestServer(t, testServerOptions{settle: pastTheRun})
	issue := createArtifactIssue(t, handler)
	body := []byte(markdownPastElementLimit())
	owner := "/api/v1/issues/" + issue.Key + "/artifacts"
	t.Run("new document", func(t *testing.T) {
		t.Parallel()
		response := multipartRequest(t, handler, owner, map[string]string{"name": "too-large.md"}, "body.md", "text/markdown", body, "alice")
		if !refusedTooLarge(t, response) || !strings.Contains(response.Body.String(), "more than 65536 elements") {
			t.Fatalf("seed of a document too large to store: status=%d body=%.400s, want 413 CAP_EXCEEDED naming the 65536-element limit, as the document service words it", response.Code, response.Body.String())
		}
		if listing := dispatchRequest(t, handler, http.MethodGet, owner, nil, "alice"); strings.Contains(listing.Body.String(), "too-large") {
			t.Fatalf("the refused seed left an artifact behind: %.300s", listing.Body.String())
		}
	})
	t.Run("replacement", func(t *testing.T) {
		t.Parallel()
		if first := multipartRequest(t, handler, owner, map[string]string{"name": "notes.md"}, "body.md", "text/markdown", []byte("# Notes\n"), "alice"); first.Code != http.StatusCreated {
			t.Fatalf("seed notes.md: status=%d body=%.300s", first.Code, first.Body.String())
		}
		response := multipartRequest(t, handler, owner, map[string]string{"name": "notes.md", "precondition": encodeUploadBase(t, uploadBaseNamed(t, handler, owner, "notes.md"))}, "body.md", "text/markdown", body, "alice")
		if !refusedTooLarge(t, response) || !strings.Contains(response.Body.String(), "more than 65536 elements") {
			t.Fatalf("replacement by a document too large to store: status=%d body=%.400s, want 413 CAP_EXCEEDED naming the 65536-element limit, as the document service words it", response.Code, response.Body.String())
		}
		text := dispatchRequest(t, handler, http.MethodGet, owner+"/notes-md/text", nil, "alice")
		if text.Code != http.StatusOK || !strings.Contains(text.Body.String(), `"markdown":"# Notes\n"`) {
			t.Fatalf("notes.md after the refused replacement: status=%d body=%.300s, want its first version", text.Code, text.Body.String())
		}
	})
}

// Every route that writes a caller's markdown refuses markdown past the element limit as 413
// CAP_EXCEEDED naming the limit, and writes nothing: a spec at issue creation, an issue's and a
// project's document upload as JSON, and an edit's insert and replace.
func TestEveryMarkdownWriteRefusesMarkdownPastTheElementLimit(t *testing.T) {
	t.Parallel()
	handler, _, _ := newTestServer(t, testServerOptions{settle: pastTheRun})
	issue := createInteractionIssue(t, handler, "TEST", "Element limit", "Before.\n")
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{"key": "DOCS", "name": "Docs"}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	heavy := markdownPastElementLimit()
	refuse := func(t *testing.T, path string, body any) {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodPost, path, body, "alice")
		if response.Code != http.StatusRequestEntityTooLarge || !strings.Contains(response.Body.String(), `"code":"CAP_EXCEEDED"`) || !strings.Contains(response.Body.String(), "more than 65536 elements") {
			t.Errorf("status=%d body=%.300s, want 413 CAP_EXCEEDED naming the element limit", response.Code, response.Body.String())
		}
	}
	t.Run("a spec at issue creation", func(t *testing.T) {
		t.Parallel()
		refuse(t, "/api/v1/issues", map[string]string{"project": "TEST", "title": "Too heavy", "spec": heavy})
		if listed := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=TEST", nil, "alice"); strings.Contains(listed.Body.String(), "Too heavy") {
			t.Errorf("the refused issue was created: %.300s", listed.Body.String())
		}
	})
	for _, upload := range []struct{ name, path string }{
		{"an issue's document upload", "/api/v1/issues/" + issue.Key + "/artifacts"},
		{"a project's document upload", "/api/v1/projects/DOCS/artifacts"},
	} {
		t.Run(upload.name, func(t *testing.T) {
			t.Parallel()
			refuse(t, upload.path, map[string]string{"name": "heavy.md", "content": heavy})
			if listed := dispatchRequest(t, handler, http.MethodGet, upload.path, nil, "alice"); strings.Contains(listed.Body.String(), "heavy") {
				t.Errorf("a refused upload left a document behind: %.300s", listed.Body.String())
			}
		})
	}
	// Edits share a document. Keep them sequential so each verdict reads its own result.
	for _, edit := range []struct {
		name string
		op   map[string]string
	}{
		{"an edit's insert", map[string]string{"op": "insert", "after": "end", "markdown": heavy}},
		{"an edit's replace", map[string]string{"op": "replace", "find": "Before.", "with": heavy}},
	} {
		t.Run(edit.name, func(t *testing.T) {
			refuse(t, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/edits", map[string]any{"ops": []map[string]string{edit.op}})
			if text := documentMarkdown(t, handler, issue.PrimaryArtifactID); text != "Before.\n" {
				t.Errorf("the spec after the refused edit = %.300q, want it unchanged", text)
			}
		})
	}
}
