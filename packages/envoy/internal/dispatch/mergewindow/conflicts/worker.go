// Package conflicts implements the merge window's versioned Git conflict method.
// It depends on the standard library alone and never checks out a branch's tree.
package conflicts

import (
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
)

// MethodVersion names the method's steps. Raise it on any change to them: every answer carries
// it, and the worker's cache is keyed by it.
const MethodVersion = 1

// maxQuestions is the most questions one Request, and the most pairs one ForwardMergeRequest,
// may carry.
const maxQuestions = 64

// cacheSize is how many answers the worker keeps. An answer is a fact about four immutable
// commits, so it never goes stale; a restart costs one cold evaluation.
const cacheSize = 200_000

// An answer names at most maxAnswerFiles files, of at most maxAnswerFileBytes together, and
// carries at most maxAnswerErrorBytes of error text, so one pull request's thousand conflicting
// files cannot make a response too large for its batch to be read.
const (
	maxAnswerFiles      = 100
	maxAnswerFileBytes  = 8 << 10
	maxAnswerErrorBytes = 4 << 10
)

// maxResponseBytes bounds a response's JSON: JSON escapes a byte into at most six, and 4 KiB per
// answer covers the keys, the commits and the punctuation between files.
const maxResponseBytes = maxQuestions*(6*(maxAnswerFileBytes+maxAnswerErrorBytes)+4<<10) + 1<<10

// Verdict is one question's answer.
type Verdict string

const (
	// VerdictClean: landing Head adds no conflict to Protected.
	VerdictClean Verdict = "clean"
	// VerdictConflict: landing Head adds a conflict to Protected, in Answer.Files.
	VerdictConflict Verdict = "conflict"
	// VerdictChangeConflictsBase: Head, or the layer below it, cannot land on Base cleanly.
	VerdictChangeConflictsBase Verdict = "change_conflicts_base"
	// VerdictError: the worker could not judge the question, for the reason in Answer.Error. Only
	// a stack that is not up to date is cached as an error; a failed read of git is not.
	VerdictError Verdict = "error"
)

// Question asks whether landing Head, on top of Below landed on the request's Base ("" means
// nothing below), adds a conflict to Protected. Below must be an ancestor of Head: a stack that is
// not up to date is not judged.
type Question struct {
	Below     string `json:"below"`
	Head      string `json:"head"`
	Protected string `json:"protected"`
}

type Request struct {
	Repo       string     `json:"repo"`
	FetchToken string     `json:"fetch_token"`
	Base       string     `json:"base"`
	Questions  []Question `json:"questions"`
}

// Answer is one question's verdict, with the files git names for a conflict and the reason for
// an error. Files holds the first of them, sorted, within the answer's bounds; FileCount counts
// them all.
type Answer struct {
	Question  Question `json:"question"`
	Verdict   Verdict  `json:"verdict"`
	Files     []string `json:"files"`
	FileCount int      `json:"file_count"`
	Error     string   `json:"error,omitempty"`
	Method    int      `json:"method"`
}

// Response holds one answer per question, in the request's order.
type Response struct {
	Answers []Answer `json:"answers"`
}

type ForwardMergePair struct {
	From string `json:"from"`
	To   string `json:"to"`
}

type ForwardMergeRequest struct {
	Repo       string             `json:"repo"`
	FetchToken string             `json:"fetch_token"`
	Base       string             `json:"base"`
	Pairs      []ForwardMergePair `json:"pairs"`
}

// ForwardMergeAnswer says whether To only merges Base into From: From is an ancestor of To, and
// every commit of From..To that Base does not hold is a merge whose other parents Base holds.
type ForwardMergeAnswer struct {
	Pair             ForwardMergePair `json:"pair"`
	ForwardMergeOnly bool             `json:"forward_merge_only"`
	Error            string           `json:"error,omitempty"`
}

type ForwardMergeResponse struct {
	Answers []ForwardMergeAnswer `json:"answers"`
}

type cacheKey struct {
	method                             int
	repo, base, below, head, protected string
}

type cacheEntry struct {
	key    cacheKey
	answer Answer
}

type handler struct {
	gitDir, origin string
	parallel       int
	unchanged      bool
	mux            *http.ServeMux
	slots          chan struct{}
	reposMu        sync.Mutex
	repos          map[string]*repository
	cacheMu        sync.Mutex
	cache          map[cacheKey]*list.Element
	lru            list.List
}

// NewHandler serves the worker's API: POST /v1/conflicts, POST /v1/forward-merges and GET
// /livez. It has no authentication of its own, so its deployment admits Dispatch's pods alone.
// gitDir holds a bare, blobless clone per repository; origin is the server the clones fetch
// from; at most parallel comparisons run at once (runtime.GOMAXPROCS(0), which follows the
// container's CPU limit, when parallel is 0 or less).
func NewHandler(gitDir, origin string, parallel int) http.Handler {
	return newHandler(gitDir, origin, parallel, false)
}

// NewUnchangedHandler serves the worker's API using the original per-question conflict method
// without kept landings, kept step-2 base merges, pooled comparison directories, or batched
// merge-tree checks.
func NewUnchangedHandler(gitDir, origin string, parallel int) http.Handler {
	return newHandler(gitDir, origin, parallel, true)
}

func newHandler(gitDir, origin string, parallel int, unchanged bool) *handler {
	if parallel <= 0 {
		parallel = runtime.GOMAXPROCS(0)
	}
	dir, err := filepath.Abs(gitDir)
	if err != nil {
		dir = gitDir
	}
	h := &handler{
		gitDir:    dir,
		origin:    strings.TrimRight(origin, "/"),
		parallel:  parallel,
		unchanged: unchanged,
		slots:     make(chan struct{}, parallel),
		repos:     make(map[string]*repository),
		cache:     make(map[cacheKey]*list.Element),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /v1/conflicts", h.conflicts)
	mux.HandleFunc("POST /v1/forward-merges", h.forwardMerges)
	h.mux = mux
	return h
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

// An owner starts with a letter or digit and can include an underscore for a managed user.
// Neither part starts with '.' or '-', so a clone cannot meet the worker's own directories
// and neither part reads as a Git option.
var repoRule = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,38}/[A-Za-z0-9_][A-Za-z0-9_.-]{0,99}$`)

// A commit is its full SHA-1 in lowercase hex: no ref name, no abbreviation, nothing an option.
var shaRule = regexp.MustCompile(`^[0-9a-f]{40}$`)

// CheckRepo checks GitHub's owner/name grammar and the conflict worker's clone path rules.
// The name must fit with any .git suffix it was supplied with, and callers keep that suffix as
// supplied.
func CheckRepo(repo string) error {
	_, err := parseRepo(repo)
	return err
}

// parseRepo answers repo when it is exactly <owner>/<name>, and an error naming what it is not.
// Every path and git argument the worker builds from a repository comes from its answer: the
// value repoRule matched whole, as parseCommit's is the value shaRule matched, so CodeQL's
// go/command-injection query reads it as checked where it reaches git's argv (the clone's
// remote.origin.url, execute). A match on a part of repo would check another value than the one
// that flows.
func parseRepo(repo string) (string, error) {
	if !repoRule.MatchString(repo) {
		return "", errors.New("must be a GitHub owner/name (owner up to 39 characters, name up to 100), with neither part starting with '.' or '-'")
	}
	return repo, nil
}

// parseCommit answers sha when it is a full commit SHA, and an error naming field when it is not.
// Every git argument the worker builds from a commit comes from its answer.
func parseCommit(field, sha string) (string, error) {
	if !shaRule.MatchString(sha) {
		return "", fmt.Errorf("%s is not a full commit SHA (40 lowercase hex digits)", field)
	}
	return sha, nil
}

// parseConflicts answers req with every field checked, or the first field's error.
func parseConflicts(req Request) (Request, error) {
	if len(req.Questions) > maxQuestions {
		return Request{}, fmt.Errorf("a request carries at most %d questions, and this one carries %d", maxQuestions, len(req.Questions))
	}
	repo, err := parseRepo(req.Repo)
	if err != nil {
		return Request{}, err
	}
	base, err := parseCommit("base", req.Base)
	if err != nil {
		return Request{}, err
	}
	checked := Request{Repo: repo, FetchToken: req.FetchToken, Base: base, Questions: make([]Question, len(req.Questions))}
	for i, q := range req.Questions {
		var c Question
		if c.Head, err = parseCommit(fmt.Sprintf("questions[%d].head", i), q.Head); err != nil {
			return Request{}, err
		}
		if c.Protected, err = parseCommit(fmt.Sprintf("questions[%d].protected", i), q.Protected); err != nil {
			return Request{}, err
		}
		if q.Below != "" {
			if c.Below, err = parseCommit(fmt.Sprintf("questions[%d].below", i), q.Below); err != nil {
				return Request{}, err
			}
		}
		checked.Questions[i] = c
	}
	return checked, nil
}

// parseForwardMerges answers req with every field checked, or the first field's error.
func parseForwardMerges(req ForwardMergeRequest) (ForwardMergeRequest, error) {
	if len(req.Pairs) > maxQuestions {
		return ForwardMergeRequest{}, fmt.Errorf("a request carries at most %d pairs, and this one carries %d", maxQuestions, len(req.Pairs))
	}
	repo, err := parseRepo(req.Repo)
	if err != nil {
		return ForwardMergeRequest{}, err
	}
	base, err := parseCommit("base", req.Base)
	if err != nil {
		return ForwardMergeRequest{}, err
	}
	checked := ForwardMergeRequest{Repo: repo, FetchToken: req.FetchToken, Base: base, Pairs: make([]ForwardMergePair, len(req.Pairs))}
	for i, p := range req.Pairs {
		var c ForwardMergePair
		if c.From, err = parseCommit(fmt.Sprintf("pairs[%d].from", i), p.From); err != nil {
			return ForwardMergeRequest{}, err
		}
		if c.To, err = parseCommit(fmt.Sprintf("pairs[%d].to", i), p.To); err != nil {
			return ForwardMergeRequest{}, err
		}
		checked.Pairs[i] = c
	}
	return checked, nil
}

func decode(w http.ResponseWriter, r *http.Request, value any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(value); err != nil {
		http.Error(w, "invalid request JSON", http.StatusBadRequest)
		return false
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		http.Error(w, "expected one JSON request", http.StatusBadRequest)
		return false
	}
	return true
}

func respond(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

// clip cuts s to at most n bytes, at a character boundary.
func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[:n], "")
}

// capFiles answers the first of files, sorted, within an answer's bounds, and how many there are.
func capFiles(files []string) ([]string, int) {
	kept := make([]string, 0, min(len(files), maxAnswerFiles))
	size := 0
	for _, file := range files {
		if len(kept) == maxAnswerFiles || size+len(file) > maxAnswerFileBytes {
			break
		}
		kept = append(kept, file)
		size += len(file)
	}
	return kept, len(files)
}

func errorAnswer(q Question, err error) Answer {
	return Answer{Question: q, Verdict: VerdictError, Files: []string{}, Error: clip(err.Error(), maxAnswerErrorBytes), Method: MethodVersion}
}

func forwardErrorAnswer(pair ForwardMergePair, err error) ForwardMergeAnswer {
	return ForwardMergeAnswer{Pair: pair, Error: clip(err.Error(), maxAnswerErrorBytes)}
}

func (h *handler) conflicts(w http.ResponseWriter, r *http.Request) {
	var raw Request
	if !decode(w, r, &raw) {
		return
	}
	req, err := parseConflicts(raw)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	started := time.Now()
	response := Response{Answers: make([]Answer, len(req.Questions))}
	h.answerAll(r.Context(), req, response.Answers)
	failed := 0
	for _, a := range response.Answers {
		if a.Verdict == VerdictError {
			failed++
			slog.Warn("merge window: a conflict question has no answer", "repo", req.Repo, "base", req.Base, "below", a.Question.Below, "head", a.Question.Head, "protected", a.Question.Protected, "error", a.Error)
		}
	}
	slog.Info("merge window: answered conflict questions", "repo", req.Repo, "questions", len(req.Questions), "errors", failed, "duration", time.Since(started))
	respond(w, response)
}

func cacheKeyOf(req Request, q Question) cacheKey {
	return cacheKey{MethodVersion, req.Repo, req.Base, q.Below, q.Head, q.Protected}
}

// answerAll fills cached answers before asking Git for the remaining questions. Once the clone
// holds the request's commits, it readies the repository's base for the request (enterBase). It
// then lands each distinct (below, head) of the prepared questions (landAll), each in a slot of
// its own and as many at once as there are slots, because a sub-batch lands its questions' heads
// one after another: left to the sub-batches, a request's heads would land serially, and a
// sub-batch whose head another sub-batch is landing would hold its slot while it waits for that
// landing. It then splits the questions into parallel sub-batches, each of which takes a slot as
// one frees: with as many sub-batches as slots, every request in flight has sub-batches waiting,
// so a slot whose sub-batch ends takes the next waiting one instead of idling while the request it
// served waits on its slowest sub-batch.
func (h *handler) answerAll(ctx context.Context, req Request, answers []Answer) {
	pending := make([]int, 0, len(req.Questions))
	groups := make([][]string, 0, len(req.Questions))
	for i, q := range req.Questions {
		if a, ok := h.cached(cacheKeyOf(req, q)); ok {
			answers[i] = a
			continue
		}
		pending = append(pending, i)
		groups = append(groups, []string{req.Base, q.Below, q.Head, q.Protected})
	}
	if h.unchanged {
		h.eachPrepared(ctx, req.Repo, req.FetchToken, req.Base, groups, func(k int, err error) {
			answers[pending[k]] = errorAnswer(req.Questions[pending[k]], err)
		}, func(k int, repo *repository) {
			answers[pending[k]] = h.answer(ctx, repo, req, req.Questions[pending[k]])
		})
		return
	}
	if len(pending) == 0 {
		return
	}
	repo, err := h.repository(req.Repo)
	if err != nil {
		for _, idx := range pending {
			answers[idx] = errorAnswer(req.Questions[idx], err)
		}
		return
	}
	prepared := make([]int, 0, len(pending))
	for k, err := range repo.prepareAll(ctx, req.FetchToken, groups) {
		if err != nil {
			answers[pending[k]] = errorAnswer(req.Questions[pending[k]], err)
			continue
		}
		prepared = append(prepared, pending[k])
	}
	if len(prepared) == 0 {
		return
	}
	repo.enterBase(ctx, req.Base)
	h.landAll(ctx, repo, req, prepared)
	subBatches := min(len(prepared), h.parallel)
	baseSize := len(prepared) / subBatches
	extra := len(prepared) % subBatches
	var wg sync.WaitGroup
	start := 0
	for b := range subBatches {
		size := baseSize
		if b < extra {
			size++
		}
		batch := prepared[start : start+size]
		start += size
		wg.Go(func() {
			if err := h.acquire(ctx); err != nil {
				for _, idx := range batch {
					answers[idx] = errorAnswer(req.Questions[idx], err)
				}
				return
			}
			defer h.release()
			h.answerBatch(ctx, repo, req, batch, answers)
		})
	}
	wg.Wait()
}

// landAll keeps, in repo's kept landings, the landing of each prepared question that repo does
// not keep yet, each landing within a comparison slot of its own. A landing that fails is not
// kept, so the sub-batch that judges its question lands it again and answers its error.
func (h *handler) landAll(ctx context.Context, repo *repository, req Request, prepared []int) {
	keys := make([]landingKey, len(prepared))
	for k, idx := range prepared {
		q := req.Questions[idx]
		keys[k] = landingKey{base: req.Base, below: q.Below, head: q.Head}
	}
	_, missing := repo.landings.lookupBatch(keys)
	var wg sync.WaitGroup
	for _, key := range missing {
		wg.Go(func() {
			if h.acquire(ctx) != nil {
				return
			}
			defer h.release()
			repo.landOne(ctx, req.FetchToken, key)
		})
	}
	wg.Wait()
}

// answerBatch judges one sub-batch of prepared questions within a held comparison slot, re-checking
// the answer cache first in case another request populated it while waiting for the slot.
func (h *handler) answerBatch(ctx context.Context, repo *repository, req Request, batch []int, answers []Answer) {
	toRunIdx := make([]int, 0, len(batch))
	toRunQ := make([]Question, 0, len(batch))
	for _, idx := range batch {
		q := req.Questions[idx]
		if a, ok := h.cached(cacheKeyOf(req, q)); ok {
			answers[idx] = a
			continue
		}
		toRunIdx = append(toRunIdx, idx)
		toRunQ = append(toRunQ, q)
	}
	if len(toRunQ) == 0 {
		return
	}
	results := repo.judgeBatch(ctx, req.FetchToken, req.Base, toRunQ)
	for j, res := range results {
		q := toRunQ[j]
		answers[toRunIdx[j]] = h.finalizeAnswer(cacheKeyOf(req, q), q, res)
	}
}

// finalizeAnswer converts a judge result into an Answer and caches definitive outcomes
// (including errStackNotUpToDate, which is a fact about the commits; transient errors are not cached).
func (h *handler) finalizeAnswer(key cacheKey, q Question, res judgeResult) Answer {
	if errors.Is(res.err, errStackNotUpToDate) {
		a := errorAnswer(q, res.err)
		h.remember(key, a)
		return a
	}
	if res.err != nil {
		return errorAnswer(q, res.err)
	}
	a := Answer{Question: q, Verdict: res.verdict, Method: MethodVersion}
	a.Files, a.FileCount = capFiles(res.files)
	h.remember(key, a)
	return a
}

// eachPrepared fetches, together, the commits of groups that the clone of name lacks, each group
// naming base. Where the clone then holds some group's commits, base's among them, it readies the
// repository's base for a request at base (enterBase), then calls answer with each group whose
// commits the clone holds, all at once, each within a comparison slot. It calls fail with the
// error of each group it could not prepare or that found no slot. With no groups it makes no
// clone.
func (h *handler) eachPrepared(ctx context.Context, name, token, base string, groups [][]string, fail func(k int, err error), answer func(k int, repo *repository)) {
	if len(groups) == 0 {
		return
	}
	repo, err := h.repository(name)
	if err != nil {
		for k := range groups {
			fail(k, err)
		}
		return
	}
	errs := repo.prepareAll(ctx, token, groups)
	if slices.Contains(errs, nil) {
		repo.enterBase(ctx, base)
	}
	var wg sync.WaitGroup
	for k, err := range errs {
		if err != nil {
			fail(k, err)
			continue
		}
		wg.Go(func() {
			if err := h.acquire(ctx); err != nil {
				fail(k, err)
				return
			}
			defer h.release()
			answer(k, repo)
		})
	}
	wg.Wait()
}

// answer judges q within the comparison slot eachPrepared holds, unless another request cached
// its answer while this one waited for the slot, and caches the answer. A stack that is not up to
// date is a fact about its commits, so its error is cached too; any other error is not, and the
// next request asks git again.
func (h *handler) answer(ctx context.Context, repo *repository, req Request, q Question) Answer {
	key := cacheKeyOf(req, q)
	if a, ok := h.cached(key); ok {
		return a
	}
	verdict, files, err := repo.judgeUnchanged(ctx, req.FetchToken, req.Base, q)
	return h.finalizeAnswer(key, q, judgeResult{verdict: verdict, files: files, err: err})
}

func (h *handler) acquire(ctx context.Context) error {
	select {
	case h.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *handler) release() { <-h.slots }

func (h *handler) cached(key cacheKey) (Answer, bool) {
	h.cacheMu.Lock()
	defer h.cacheMu.Unlock()
	e := h.cache[key]
	if e == nil {
		return Answer{}, false
	}
	h.lru.MoveToFront(e)
	return e.Value.(cacheEntry).answer, true
}

func (h *handler) remember(key cacheKey, answer Answer) {
	h.cacheMu.Lock()
	defer h.cacheMu.Unlock()
	if e := h.cache[key]; e != nil {
		h.lru.MoveToFront(e)
		return
	}
	h.cache[key] = h.lru.PushFront(cacheEntry{key, answer})
	if len(h.cache) > cacheSize {
		old := h.lru.Back()
		delete(h.cache, old.Value.(cacheEntry).key)
		h.lru.Remove(old)
	}
}

func (h *handler) forwardMerges(w http.ResponseWriter, r *http.Request) {
	var raw ForwardMergeRequest
	if !decode(w, r, &raw) {
		return
	}
	req, err := parseForwardMerges(raw)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	started := time.Now()
	response := ForwardMergeResponse{Answers: make([]ForwardMergeAnswer, len(req.Pairs))}
	h.forwardAll(r.Context(), req, response.Answers)
	failed := 0
	for _, a := range response.Answers {
		if a.Error != "" {
			failed++
			slog.Warn("merge window: a forward-merge question has no answer", "repo", req.Repo, "base", req.Base, "from", a.Pair.From, "to", a.Pair.To, "error", a.Error)
		}
	}
	slog.Info("merge window: answered forward-merge questions", "repo", req.Repo, "pairs", len(req.Pairs), "errors", failed, "duration", time.Since(started))
	respond(w, response)
}

func (h *handler) forwardAll(ctx context.Context, req ForwardMergeRequest, answers []ForwardMergeAnswer) {
	groups := make([][]string, len(req.Pairs))
	for k, pair := range req.Pairs {
		groups[k] = []string{req.Base, pair.From, pair.To}
	}
	h.eachPrepared(ctx, req.Repo, req.FetchToken, req.Base, groups, func(k int, err error) {
		answers[k] = forwardErrorAnswer(req.Pairs[k], err)
	}, func(k int, repo *repository) {
		answers[k] = h.forward(ctx, repo, req, req.Pairs[k])
	})
}

func (h *handler) forward(ctx context.Context, repo *repository, req ForwardMergeRequest, pair ForwardMergePair) ForwardMergeAnswer {
	only, err := repo.forwardMergeOnly(ctx, req.FetchToken, req.Base, pair)
	if err != nil {
		return forwardErrorAnswer(pair, err)
	}
	return ForwardMergeAnswer{Pair: pair, ForwardMergeOnly: only}
}
