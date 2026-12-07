package conflicts

import (
	"bytes"
	"container/list"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// maintainEvery is how many fetches, comparisons and forward-merge answers a repository runs
// between two maintenance passes. Each fetch, and each blob a merge lacks, arrives from the
// promisor remote as a pack of its own, so without a pass the volume and the pack count grow with
// the worker's uptime. A pass rolls the small packs, those that came in since the packs above them
// were written, into one while fetches and comparisons go on, and holds questions off only for its
// third stage, when it moves the rolled packs aside, renames alone (maintain): the passes bound pack
// growth. A pass keeps every kept result and deletes no loose object in the object store. The loose
// objects that comparisons write into the shared object store live until the repository's base
// moves (enterBase), which moves them aside, and the next pass deletes those. A pass falls wherever
// a base falls; 32768 bounds pack growth over uptime.
var maintainEvery int64 = 32768

// landingCacheSize bounds how many kept landings a repository retains in memory until its base
// moves (enterBase).
const landingCacheSize = 8192

// beforeCacheSize bounds how many kept step-2 base merges a repository retains in memory until its
// base moves (enterBase).
const beforeCacheSize = 8192

// renameCacheSize bounds how many kept (base, change) rename maps a repository retains in memory
// until its base moves (enterBase).
const renameCacheSize = 8192

// blobHashCacheSize bounds how many unlabelled blob hashes a repository retains in memory.
// Blob OIDs are immutable content hashes, so entries never go stale, and a base move keeps them.
const blobHashCacheSize = 65536

// maxHaveCommits bounds how many known-present commit SHAs a repository caches in memory.
const maxHaveCommits = 100_000

// maintainTimeout bounds one maintenance pass, which no request's deadline governs. A pass holds
// the questions off only during its third stage, while it moves the rolled packs aside, so a long
// roll-up costs them nothing, while a pass the bound stops removes no pack and leaves the clone to
// grow. A pass rolls what came in since the last pass and, where that holds more than half the
// object count of a larger pack, that pack too (rollCount): most passes rewrite only the small
// packs, a pass that takes in the largest pack rewrites the whole clone, and an object is
// rewritten about log2 of the clone's growth times.
const maintainTimeout = 30 * time.Minute

// maintenanceTrash is the directory in a clone that holds the trash of each maintenance pass and
// of each base move: on the clone's volume, so moving a pack file or a loose-object directory there
// is a rename. git ignores a directory it does not know in a bare repository, and create's
// RemoveAll of the clone takes it too.
const maintenanceTrash = "maintenance-trash"

// repackPause is nil in production. A test sets it (export_test.go's PauseRepack) to stop each
// maintenance pass just before its roll-up (writeRollUp), where the pass holds no lock.
var repackPause func()

// baseMovePause is nil in production. A test sets it (export_test.go's PauseBaseMove) to stop
// each enterBase just before it moves the base to base (moveBase), where it holds no lock.
var baseMovePause func(base string)

// fetchedRefs holds a ref for each commit the clone fetched, refs/fetched/<stamp>/<sha>, where
// <stamp> is the fetch's time in nanoseconds since 1970, in 20 digits. git's fetch offers the
// server the commits its refs reach, so with them a fetch transfers only what the clone lacks;
// with none, every fetch would bring the whole history of what it asks for again.
const fetchedRefs = "refs/fetched/"

// keepFetchedRefs is how many fetched refs a maintenance pass keeps: those of the latest fetches,
// by their stamps. A commit's own dates are its author's to choose, so they order nothing here.
var keepFetchedRefs = 1024

// A repository is one owner/name's bare, blobless clone. fetch serializes fetches, a maintenance
// pass's trash collection, ref pruning and pack listing, and a base move's renames, and is taken
// before objects for the pass's third stage and for a base move, so no fetch runs while they move
// files aside. objects lets comparisons read and write the shared object store together, and
// gives a maintenance pass the store alone while it moves the rolled packs aside, and a base move
// while it clears the kept results and moves the loose objects aside. base is the base whose
// results the kept landings, step-2 merges, renames, change diffs and protected-head summaries
// hold, nil before the first (enterBase). Comparisons borrow bare repositories from compPool under
// scratch, so simultaneous questions cannot move each other's change, priority and landed names,
// which also label conflict markers. maintaining is set while a pass runs, and maintenance counts
// the running passes; maintainAt is the work count MaintainAfter placed the next pass at, 0 for
// none. statsMu guards gitStats, passes and baseMoves, what the repository did for Stats.
type repository struct {
	fetch            sync.Mutex
	objects          sync.RWMutex
	work             atomic.Int64
	maintainAt       atomic.Int64
	maintaining      atomic.Bool
	maintenance      sync.WaitGroup
	dir              string
	scratch          string
	home             string
	url              string
	fileOrigin       bool
	haveCommits      map[string]bool
	compMu           sync.Mutex
	compPool         []string
	landings         *memoCache[landingKey, landing]
	befores          *memoCache[beforeKey, beforeEntry]
	renames          *memoCache[renameKey, map[string]string]
	unlabelledHashes *memoCache[string, [32]byte]
	changeDiffs      *memoCache[changeDiffKey, *diffSummary]
	protMeta         *memoCache[beforeKey, *protSummary]
	shortCircuits    atomic.Int64
	base             atomic.Pointer[string]
	statsMu          sync.Mutex
	gitStats         map[string]GitCommandStats
	passes           []MaintenancePass
	baseMoves        []BaseMove
}

// A gitRunner runs git in dir. A shared runner's dir is a comparison repository, whose objects
// are the clone's.
type gitRunner struct {
	repo       *repository
	dir, token string
	shared     bool
	unchanged  bool
}

type memoEntry[K comparable, V any] struct {
	key K
	val V
}

type memoFlight[V any] struct {
	done chan struct{}
	val  V
	err  error
}

// memoCache is a bounded LRU cache with per-key singleflight deduplication. Successful values are
// kept; transient errors remove the in-flight entry so later callers retry.
type memoCache[K comparable, V any] struct {
	mu       sync.Mutex
	maxSize  int
	items    map[K]*list.Element
	lru      list.List
	inflight map[K]*memoFlight[V]
	misses   atomic.Int64
}

func newMemoCache[K comparable, V any](maxSize int) *memoCache[K, V] {
	return &memoCache[K, V]{
		maxSize:  maxSize,
		items:    make(map[K]*list.Element),
		inflight: make(map[K]*memoFlight[V]),
	}
}

func (c *memoCache[K, V]) get(ctx context.Context, key K, compute func() (V, error)) (V, error) {
	var call *memoFlight[V]
	for {
		c.mu.Lock()
		if e := c.items[key]; e != nil {
			c.lru.MoveToFront(e)
			val := e.Value.(memoEntry[K, V]).val
			c.mu.Unlock()
			return val, nil
		}
		existing := c.inflight[key]
		if existing == nil {
			call = &memoFlight[V]{done: make(chan struct{})}
			c.inflight[key] = call
			c.mu.Unlock()
			break
		}
		c.mu.Unlock()
		val, err, retry := waitFlight(ctx, existing)
		if !retry {
			return val, err
		}
	}

	c.misses.Add(1)
	completed := false
	defer func() {
		if !completed {
			c.mu.Lock()
			delete(c.inflight, key)
			call.err = errors.New("cached computation panicked")
			close(call.done)
			c.mu.Unlock()
		}
	}()
	val, err := compute()
	completed = true

	c.mu.Lock()
	delete(c.inflight, key)
	if err == nil {
		c.putLocked(key, val)
	}
	call.val = val
	call.err = err
	close(call.done)
	c.mu.Unlock()
	return val, err
}

func waitFlight[V any](ctx context.Context, call *memoFlight[V]) (val V, err error, retry bool) {
	select {
	case <-call.done:
		if call.err == nil {
			return call.val, nil, false
		}
		if ctx.Err() != nil {
			return val, ctx.Err(), false
		}
		if errors.Is(call.err, context.Canceled) || errors.Is(call.err, context.DeadlineExceeded) {
			return val, nil, true
		}
		return val, call.err, false
	case <-ctx.Done():
		return val, ctx.Err(), false
	}
}

func (c *memoCache[K, V]) putLocked(key K, val V) {
	if e := c.items[key]; e != nil {
		e.Value = memoEntry[K, V]{key: key, val: val}
		c.lru.MoveToFront(e)
		return
	}
	c.items[key] = c.lru.PushFront(memoEntry[K, V]{key: key, val: val})
	if len(c.items) > c.maxSize {
		old := c.lru.Back()
		delete(c.items, old.Value.(memoEntry[K, V]).key)
		c.lru.Remove(old)
	}
}

// lookupBatch returns cached values for keys already present in c (updating LRU order) and
// the deduplicated list of keys not found in c.
func (c *memoCache[K, V]) lookupBatch(keys []K) (map[K]V, []K) {
	c.mu.Lock()
	defer c.mu.Unlock()
	found := make(map[K]V, len(keys))
	var missing []K
	var seenMissing map[K]bool
	for _, key := range keys {
		if _, ok := found[key]; ok {
			continue
		}
		if e := c.items[key]; e != nil {
			c.lru.MoveToFront(e)
			found[key] = e.Value.(memoEntry[K, V]).val
			continue
		}
		if seenMissing == nil {
			seenMissing = make(map[K]bool)
		}
		if !seenMissing[key] {
			seenMissing[key] = true
			missing = append(missing, key)
		}
	}
	return found, missing
}

// putBatch stores all entries in c under one lock acquisition.
func (c *memoCache[K, V]) putBatch(entries map[K]V) {
	if len(entries) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, val := range entries {
		c.putLocked(key, val)
	}
}

func (c *memoCache[K, V]) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.items)
	c.lru.Init()
}

// repository answers the clone of repo, refusing a repo that is not exactly <owner>/<name>
// (parseRepo) or whose directory would leave the git root. An owner never starts with a dot, so
// the clones cannot meet the worker's own .home and .comparisons directories.
func (h *handler) repository(repo string) (*repository, error) {
	repo, err := parseRepo(repo)
	if err != nil {
		return nil, err
	}
	h.reposMu.Lock()
	defer h.reposMu.Unlock()
	if r := h.repos[repo]; r != nil {
		return r, nil
	}
	owner, name, _ := strings.Cut(repo, "/")
	rel, err := filepath.Rel(h.gitDir, filepath.Join(h.gitDir, owner, name))
	if err != nil || !filepath.IsLocal(rel) || rel != filepath.Join(owner, name) {
		return nil, errors.New("repo's clone directory would leave the worker's git directory")
	}
	// dir is built from rel, which the check above holds equal to owner/name, so it is the same
	// path. CodeQL's go/path-injection query takes rel as sanitized once filepath.IsLocal(rel)
	// holds (its IsLocalCheck), and every path of the clone, the maintenance pass's trash and
	// loose-object directories among them, is built from dir.
	dir := filepath.Join(h.gitDir, rel)
	r := &repository{
		dir:              dir,
		scratch:          filepath.Join(h.gitDir, ".comparisons"),
		home:             filepath.Join(h.gitDir, ".home"),
		url:              h.origin + "/" + repo + ".git",
		fileOrigin:       strings.HasPrefix(h.origin, "file://"),
		haveCommits:      make(map[string]bool),
		landings:         newMemoCache[landingKey, landing](landingCacheSize),
		befores:          newMemoCache[beforeKey, beforeEntry](beforeCacheSize),
		renames:          newMemoCache[renameKey, map[string]string](renameCacheSize),
		unlabelledHashes: newMemoCache[string, [32]byte](blobHashCacheSize),
		changeDiffs:      newMemoCache[changeDiffKey, *diffSummary](landingCacheSize),
		protMeta:         newMemoCache[beforeKey, *protSummary](beforeCacheSize),
		gitStats:         make(map[string]GitCommandStats),
	}
	h.repos[repo] = r
	return r, nil
}

// prepareAll makes the clone on first use and fetches, in one fetch, each commit of groups that
// the clone lacks, with its history and no file contents. Where that fetch fails, it fetches each
// group's commits on their own, so a commit the origin no longer serves fails only the groups that
// name it. It answers one error per group, nil where the clone holds the group's commits.
func (r *repository) prepareAll(ctx context.Context, token string, groups [][]string) []error {
	errs := make([]error, len(groups))
	err := r.prepare(ctx, token, slices.Concat(groups...))
	if err == nil {
		return errs
	}
	if len(groups) == 1 {
		errs[0] = err
		return errs
	}
	for i, group := range groups {
		errs[i] = r.prepare(ctx, token, group)
	}
	return errs
}

// prepare makes the clone on first use and fetches, in one fetch, each of shas the clone lacks.
func (r *repository) prepare(ctx context.Context, token string, shas []string) error {
	fetched, err := r.fetchMissing(ctx, token, shas)
	if fetched {
		r.worked(ctx)
	}
	return err
}

// recordHaveCommit remembers that sha exists in the clone. Callers must hold r.fetch.
func (r *repository) recordHaveCommit(sha string) {
	if r.haveCommits[sha] {
		return
	}
	if len(r.haveCommits) >= maxHaveCommits {
		clear(r.haveCommits)
	}
	r.haveCommits[sha] = true
}

func (r *repository) fetchMissing(ctx context.Context, token string, shas []string) (bool, error) {
	r.fetch.Lock()
	defer r.fetch.Unlock()
	if err := r.create(ctx); err != nil {
		return false, err
	}
	var unknown []string
	var seen map[string]bool
	for _, sha := range shas {
		if sha == "" || r.haveCommits[sha] || seen[sha] {
			continue
		}
		if seen == nil {
			seen = make(map[string]bool, len(shas))
		}
		seen[sha] = true
		unknown = append(unknown, sha)
	}
	if len(unknown) == 0 {
		return false, nil
	}

	g := gitRunner{repo: r, dir: r.dir, token: token}
	stamp := fmt.Sprintf("%s%020d/", fetchedRefs, time.Now().UnixNano())
	var stdin bytes.Buffer
	stdin.Grow(len(unknown) * 50)
	for _, sha := range unknown {
		stdin.WriteString(sha)
		stdin.WriteString("^{commit}\n")
	}

	var refspecs []string
	var toFetch []string
	out, err := g.execute(ctx, stdin.Bytes(), false, "cat-file", "--batch-check=%(objecttype)")
	if err == nil {
		trimmed := strings.TrimSuffix(string(out), "\n")
		var lines []string
		if trimmed != "" {
			lines = strings.Split(trimmed, "\n")
		}
		if len(lines) == len(unknown) {
			for i, sha := range unknown {
				if strings.TrimSpace(lines[i]) == "commit" {
					r.recordHaveCommit(sha)
				} else {
					refspecs = append(refspecs, sha+":"+stamp+sha)
					toFetch = append(toFetch, sha)
				}
			}
		} else {
			err = fmt.Errorf("unexpected cat-file --batch-check line count: got %d, want %d", len(lines), len(unknown))
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		for _, sha := range unknown {
			if _, checkErr := g.local(ctx, "cat-file", "-e", "--", sha+"^{commit}"); checkErr != nil {
				if ctx.Err() != nil {
					return false, ctx.Err()
				}
				refspecs = append(refspecs, sha+":"+stamp+sha)
				toFetch = append(toFetch, sha)
			} else {
				r.recordHaveCommit(sha)
			}
		}
	}
	if len(refspecs) == 0 {
		return false, nil
	}
	_, err = g.run(ctx, nil, append([]string{"fetch", "--no-tags", "--no-write-fetch-head", "--filter=blob:none", "--", "origin"}, refspecs...)...)
	if err == nil {
		for _, sha := range toFetch {
			r.recordHaveCommit(sha)
		}
	}
	return true, err
}

// create makes the clone when it has none. It initialises a repository beside the clone and
// renames it into place, so a setup that stops part of the way leaves no clone; a directory with
// no HEAD is no clone and is replaced, and what the repository kept of it, its known commits, its
// kept results and its base, goes with it. The clone's remote lives in no file: every git call
// names it (execute).
func (r *repository) create(ctx context.Context) error {
	for _, dir := range []string{r.home, r.scratch, filepath.Dir(r.dir)} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("prepare the worker's git directories: %w", err)
		}
	}
	if _, err := os.Stat(filepath.Join(r.dir, "HEAD")); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	clear(r.haveCommits)
	r.landings.clear()
	r.befores.clear()
	r.renames.clear()
	r.unlabelledHashes.clear()
	r.changeDiffs.clear()
	r.protMeta.clear()
	r.base.Store(nil)
	if err := os.RemoveAll(r.dir); err != nil {
		return err
	}
	made, err := os.MkdirTemp(r.scratch, "clone-")
	if err != nil {
		return err
	}
	g := gitRunner{repo: r, dir: made}
	if err := g.initBare(ctx); err != nil {
		_ = os.RemoveAll(made)
		return err
	}
	if err := os.Rename(made, r.dir); err != nil {
		_ = os.RemoveAll(made)
		return err
	}
	return nil
}

// worked counts one fetch, comparison or forward-merge answer, and starts a maintenance pass after
// every maintainEvery of them.
func (r *repository) worked(ctx context.Context) {
	r.workedN(ctx, 1)
}

// workedN counts n worked operations and starts a maintenance pass when the counter reaches the
// count MaintainAfter placed or, with none placed, crosses a multiple of maintainEvery.
func (r *repository) workedN(ctx context.Context, n int64) {
	if n <= 0 {
		return
	}
	after := r.work.Add(n)
	if at := r.maintainAt.Load(); at > 0 {
		if after < at || !r.maintainAt.CompareAndSwap(at, 0) {
			return
		}
	} else if every := maintainEvery; every <= 0 || (after-n)/every == after/every {
		return
	}
	r.startMaintenance(ctx)
}

// startMaintenance starts a maintenance pass in a goroutine of its own, which r.maintenance
// counts, so the work that made the pass due waits for none of it. It starts none while a pass of
// r runs. The pass keeps ctx's values but not its cancellation: maintainTimeout bounds it. The
// pass's Started is the moment this call starts it, inside the work that made it due, and not the
// later moment its goroutine first runs, so a replay that times that work counts the pass in it.
func (r *repository) startMaintenance(ctx context.Context) {
	if !r.maintaining.CompareAndSwap(false, true) {
		slog.Info("merge window: a maintenance pass is due while another runs, so none starts", "repository", r.dir)
		return
	}
	started := time.Now()
	r.maintenance.Go(func() {
		defer r.maintaining.Store(false)
		maintainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), maintainTimeout)
		defer cancel()
		held, err := r.maintain(maintainCtx)
		pass := MaintenancePass{Started: started, HeldSeconds: held.Seconds(), TotalSeconds: time.Since(started).Seconds()}
		if err != nil {
			pass.Error = err.Error()
			slog.Warn("merge window: a maintenance pass failed", "repository", r.dir, "error", err, "held_seconds", pass.HeldSeconds, "total_seconds", pass.TotalSeconds)
		} else {
			slog.Info("merge window: maintenance pass", "repository", r.dir, "held_seconds", pass.HeldSeconds, "total_seconds", pass.TotalSeconds)
		}
		r.recordPass(pass)
	})
}

// enterBase readies r's kept results for a request at base, once prepareAll has fetched the
// request's commits and before anything lands or is judged. The kept landings, step-2 merges,
// renames, change diffs and protected-head summaries hold the results of r.base, and name loose
// objects the comparisons wrote. A request at that base keeps them, and so does a request at an
// older base, one the recorded base descends from: its heads land again beside the newer base's
// results, which the requests after it still use. Any other base, a newer one, the first r sees,
// or one with no tie to the recorded base, as after a force-push, moves the base: no question
// asks the old base's results again, since their keys carry the base, so the move clears them,
// records base, and moves the loose objects aside for the next maintenance pass to delete
// (moveBase). Stats lists each move.
//
// It moves nothing where precedes answers an error, as when ctx has ended or git fails, or where
// ctx has ended before the move: a move then could take the base back from a newer one and clear
// the results the requests after it still use. Where another request moves the base between its
// read and its move (moveBase answers moved false), it reads the base that request recorded and
// decides again, so a request at a base newer than both still records its own, and its heads land
// once.
func (r *repository) enterBase(ctx context.Context, base string) {
	for {
		recorded := r.recordedBase()
		if base == recorded {
			return
		}
		if recorded != "" {
			older, err := r.precedes(ctx, base, recorded)
			if err != nil && ctx.Err() == nil {
				slog.Warn("merge window: kept the base, since git could not tell whether the request's base precedes it", "repository", r.dir, "error", err)
			}
			if err != nil || older {
				return
			}
		}
		if ctx.Err() != nil {
			return
		}
		if pause := baseMovePause; pause != nil {
			pause(base)
		}
		started := time.Now()
		held, moved, err := r.moveBase(recorded, base)
		if !moved {
			continue
		}
		move := BaseMove{Started: started, HeldSeconds: held.Seconds()}
		if err != nil {
			move.Error = err.Error()
			slog.Warn("merge window: a base move failed", "repository", r.dir, "error", err, "held_seconds", move.HeldSeconds)
		} else {
			slog.Info("merge window: base move", "repository", r.dir, "held_seconds", move.HeldSeconds)
		}
		r.recordBaseMove(move)
		return
	}
}

// recordedBase answers the base whose results r keeps, "" before the first.
func (r *repository) recordedBase() string {
	if base := r.base.Load(); base != nil {
		return *base
	}
	return ""
}

// precedes answers whether base is an ancestor of recorded, which differs from it: true where
// git's merge-base --is-ancestor exits 0, false where it exits with status 1, and the error of any
// other end, a ctx that has ended among them, on which enterBase keeps the recorded base. git
// reads it with no remote, so it fetches nothing, under the store's read lock, as a forward-merge
// answer's reads run, so no pass's third stage moves a pack under it.
func (r *repository) precedes(ctx context.Context, base, recorded string) (bool, error) {
	r.objects.RLock()
	defer r.objects.RUnlock()
	g := gitRunner{repo: r, dir: r.dir}
	_, err := g.local(ctx, "merge-base", "--is-ancestor", "--", base, recorded)
	if err == nil {
		return true, nil
	}
	if exitOne(err) {
		return false, nil
	}
	return false, err
}

// moveBase moves r's base from recorded to base. It acquires r.fetch first and then r.objects's
// write lock, as a maintenance pass's third stage does, so no git process runs in the repository
// meanwhile. Where another request moved the base while it waited for them, it does nothing and
// answers moved false, and enterBase decides again from the base that request recorded. Else it
// clears the kept landings, step-2 merges, renames, change diffs and protected-head summaries,
// records base, and moves each loose-object directory of the clone into a new base- directory of
// maintenanceTrash, or deletes it under the lock where it cannot move it or make that directory,
// so no kept result names a moved loose object after. Kept blob hashes and known commits name
// packed or immutable objects, so they stay. It deletes nothing else, and the next pass collects
// its trash (collectTrash). It answers how long it held r.objects, from asking for its lock to
// releasing it.
func (r *repository) moveBase(recorded, base string) (held time.Duration, moved bool, err error) {
	r.fetch.Lock()
	defer r.fetch.Unlock()
	asked := time.Now()
	r.objects.Lock()
	defer func() {
		r.objects.Unlock()
		held = time.Since(asked)
	}()
	if r.recordedBase() != recorded {
		return 0, false, nil
	}
	r.landings.clear()
	r.befores.clear()
	r.renames.clear()
	r.changeDiffs.clear()
	r.protMeta.clear()
	r.base.Store(&base)
	loose, err := filepath.Glob(filepath.Join(r.dir, "objects", "[0-9a-f][0-9a-f]"))
	if err != nil || len(loose) == 0 {
		return 0, true, err
	}
	trash := ""
	trashes := filepath.Join(r.dir, maintenanceTrash)
	if os.MkdirAll(trashes, 0o700) == nil {
		if made, mkErr := os.MkdirTemp(trashes, "base-"); mkErr == nil {
			trash = made
		}
	}
	for _, dir := range loose {
		if trash != "" && os.Rename(dir, filepath.Join(trash, filepath.Base(dir))) == nil {
			continue
		}
		if err := os.RemoveAll(dir); err != nil {
			return 0, true, err
		}
	}
	return 0, true, nil
}

func (r *repository) borrowComparison(ctx context.Context) (string, error) {
	r.compMu.Lock()
	if n := len(r.compPool); n > 0 {
		dir := r.compPool[n-1]
		r.compPool = r.compPool[:n-1]
		r.compMu.Unlock()
		return dir, nil
	}
	r.compMu.Unlock()

	if err := os.MkdirAll(r.scratch, 0o700); err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp(r.scratch, "comparison-")
	if err != nil {
		return "", err
	}
	g := gitRunner{repo: r, dir: dir}
	if err := g.initBare(ctx); err != nil {
		_ = os.RemoveAll(dir)
		return "", err
	}
	if err := os.MkdirAll(filepath.Join(dir, "refs", "heads"), 0o700); err != nil {
		_ = os.RemoveAll(dir)
		return "", err
	}
	return dir, nil
}

func (r *repository) returnComparison(dir string) {
	r.compMu.Lock()
	r.compPool = append(r.compPool, dir)
	r.compMu.Unlock()
}

// landOne keeps the landing of key in r's kept landings, landing it as judgeBatch does: under the
// store's read lock, in a pooled comparison repository. It answers nothing, since a landing that
// fails is not kept and the judgeBatch that asks for it lands it again and answers its error, and
// counts no work for maintenance, which that judgeBatch counts per question.
func (r *repository) landOne(ctx context.Context, token string, key landingKey) {
	r.objects.RLock()
	defer r.objects.RUnlock()
	dir, err := r.borrowComparison(ctx)
	if err != nil {
		return
	}
	defer r.returnComparison(dir)
	g := &gitRunner{repo: r, dir: dir, token: token, shared: true}
	_, _ = r.land(ctx, g, key.base, key.below, key.head)
}

// judgeBatch answers a sub-batch of questions using a pooled comparison repository, kept landings
// per (base, below, head), exact disjoint-path short-circuiting, batched full Step-1 and Step-3
// merge-tree --stdin calls, and kept step-2 base merges per (parent, protected).
func (r *repository) judgeBatch(ctx context.Context, token, base string, questions []Question) []judgeResult {
	results := make([]judgeResult, len(questions))
	defer r.workedN(ctx, int64(len(questions)))
	r.objects.RLock()
	defer r.objects.RUnlock()
	dir, err := r.borrowComparison(ctx)
	if err != nil {
		for i := range results {
			results[i].err = err
		}
		return results
	}
	defer r.returnComparison(dir)
	g := &gitRunner{repo: r, dir: dir, token: token, shared: true}

	toCheck := make([]pendingStep, 0, len(questions))
	for i, q := range questions {
		if err := ctx.Err(); err != nil {
			results[i].err = err
			continue
		}
		l, err := r.land(ctx, g, base, q.Below, q.Head)
		if err != nil {
			results[i].err = err
			continue
		}
		if l.stale {
			results[i].err = errStackNotUpToDate
			continue
		}
		if l.conflicted {
			results[i] = judgeResult{verdict: VerdictChangeConflictsBase, files: l.conflicts}
			continue
		}
		toCheck = append(toCheck, pendingStep{index: i, parent: l.parent, change: l.change})
	}
	if len(toCheck) == 0 {
		return results
	}

	// Step A: Disjoint-path short-circuit (canShortCircuitClean). It skips the change's own Step-1
	// merge and Step 3, from raw-diff summaries kept per (parent, change) and per
	// (parent, protected); the kept Step-2 merge of (parent, protected) still runs once per pair.
	needMerge := make([]pendingStep, 0, len(toCheck))
	for _, item := range toCheck {
		if err := ctx.Err(); err != nil {
			results[item.index].err = err
			continue
		}
		if cd, err := r.changeDiff(ctx, g, item.parent, item.change); err == nil && cd.eligible {
			if ps, err := r.protSummary(ctx, g, item.parent, questions[item.index].Protected); err == nil && canShortCircuitClean(cd, ps) {
				r.shortCircuits.Add(1)
				results[item.index] = judgeResult{verdict: VerdictClean, files: []string{}}
				continue
			}
		}
		if err := ctx.Err(); err != nil {
			results[item.index].err = err
			continue
		}
		needMerge = append(needMerge, item)
	}
	if len(needMerge) == 0 {
		return results
	}
	if err := ctx.Err(); err != nil {
		for _, item := range needMerge {
			results[item.index].err = err
		}
		return results
	}

	// Step B: Full Step-1 batch via merge-tree --write-tree -z --stdin. A failed batch sends every
	// question to Step D.
	var step1Stdin bytes.Buffer
	step1Stdin.Grow(len(needMerge) * 82)
	for _, item := range needMerge {
		step1Stdin.WriteString(item.change)
		step1Stdin.WriteByte(' ')
		step1Stdin.WriteString(questions[item.index].Protected)
		step1Stdin.WriteByte('\n')
	}
	oursList, ok := g.mergeTreeFullBatch(ctx, step1Stdin.Bytes())
	var fallbacks []pendingStep
	if !ok {
		fallbacks = needMerge
	}

	type pendingStep3 struct {
		item   pendingStep
		ours   mergeResult
		before beforeEntry
	}
	var step3Items []pendingStep3
	for i, ours := range oursList {
		item := needMerge[i]
		prot := questions[item.index].Protected
		if !ours.conflicted {
			results[item.index] = judgeResult{verdict: VerdictClean, files: []string{}}
			continue
		}
		if hasMovedAsideSuffix(ours, item.change, prot) {
			fallbacks = append(fallbacks, item)
			continue
		}
		if err := ctx.Err(); err != nil {
			results[item.index].err = err
			continue
		}
		b, err := r.beforeStep(ctx, g, item.parent, prot)
		if err != nil {
			results[item.index] = judgeResult{err: err}
			continue
		}
		if !b.before.conflicted {
			results[item.index] = judgeResult{verdict: VerdictConflict, files: normalNames(ours.paths)}
			continue
		}
		step3Items = append(step3Items, pendingStep3{item: item, ours: ours, before: b})
	}

	// Step C: Batched Step-3 attempt 0 via merge-tree --write-tree -z --stdin. A step-3 conflict,
	// a non-empty or failed step-3 comparison or a batch error falls back to Step D, as does a
	// moved-aside path in Step B.
	if len(step3Items) > 0 {
		var step3Stdin bytes.Buffer
		step3Stdin.Grow(len(step3Items) * 126)
		for _, s := range step3Items {
			step3Stdin.WriteString(s.item.parent)
			step3Stdin.WriteString(" -- ")
			step3Stdin.WriteString(s.item.change)
			step3Stdin.WriteByte(' ')
			step3Stdin.WriteString(s.before.landed)
			step3Stdin.WriteByte('\n')
		}
		appliedList, step3OK := g.mergeTreeFullBatch(ctx, step3Stdin.Bytes())
		for i, s := range step3Items {
			if !step3OK || appliedList[i].conflicted {
				fallbacks = append(fallbacks, s.item)
				continue
			}
			caused, err := (&comparison{g: g}).compare(ctx, s.item.parent, s.item.change, s.ours, s.before.before, appliedList[i])
			if err == nil && len(caused) == 0 {
				results[s.item.index] = judgeResult{verdict: VerdictClean, files: []string{}}
				continue
			}
			// Any non-empty caused set (or compare error) falls back to exact named-ref g.steps()
			// (covering attempt 1 find-renames=1%, custom conflict-marker-size, etc.).
			fallbacks = append(fallbacks, s.item)
		}
	}

	// Step D: Exact named-ref fallback for any remaining items.
	for _, item := range fallbacks {
		if err := ctx.Err(); err != nil {
			results[item.index].err = err
			continue
		}
		v, files, err := g.steps(ctx, item.parent, item.change, questions[item.index].Protected)
		results[item.index] = judgeResult{verdict: v, files: files, err: err}
	}
	return results
}

// judgeUnchanged answers q in a fresh comparison repository of its own using the original
// uncached, unbatched method.
func (r *repository) judgeUnchanged(ctx context.Context, token, base string, q Question) (Verdict, []string, error) {
	defer r.worked(ctx)
	r.objects.RLock()
	defer r.objects.RUnlock()
	dir, err := os.MkdirTemp(r.scratch, "comparison-")
	if err != nil {
		return "", nil, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	g := &gitRunner{repo: r, dir: dir, token: token, shared: true, unchanged: true}
	if err := g.initBare(ctx); err != nil {
		return "", nil, err
	}
	return g.judge(ctx, base, q)
}

// forwardMergeOnly answers whether pair.To only merges base into pair.From: From is an ancestor
// of To, and every commit of From..To that base does not hold is a merge whose parents other than
// its first base holds.
func (r *repository) forwardMergeOnly(ctx context.Context, token, base string, pair ForwardMergePair) (bool, error) {
	defer r.worked(ctx)
	r.objects.RLock()
	defer r.objects.RUnlock()
	g := gitRunner{repo: r, dir: r.dir, token: token}
	if ancestor, err := g.isAncestor(ctx, pair.From, pair.To); err != nil || !ancestor {
		return false, err
	}
	out, err := g.run(ctx, nil, "rev-list", "--parents", "--end-of-options", pair.From+".."+pair.To, "^"+base, "--")
	if err != nil {
		return false, fmt.Errorf("read the commits that %s adds: %w", pair.To, err)
	}
	var others []string
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		commit := strings.Fields(line)
		if len(commit) == 0 {
			continue
		}
		if len(commit) < 3 {
			return false, nil
		}
		others = append(others, commit[2:]...)
	}
	if len(others) == 0 {
		return true, nil
	}
	outside, err := g.run(ctx, nil, append(append([]string{"rev-list", "--max-count=1", "--end-of-options"}, others...), "^"+base, "--")...)
	if err != nil {
		return false, fmt.Errorf("read whether the base holds what %s merges: %w", pair.To, err)
	}
	return len(bytes.TrimSpace(outside)) == 0, nil
}

// maintain rolls the clone's small promisor packs into one, keeps keepFetchedRefs fetched refs,
// those of the latest fetches, and deletes what the repository's base moves and earlier passes
// left in maintenanceTrash. The roll-up keeps every object of the packs it rolls, whether a ref
// reaches it or not. A pass deletes no loose object in the object store, and keeps every kept
// result, which names loose objects: only comparisons write loose objects, since a fetch from a
// promisor remote always keeps its pack, and they live until the repository's base moves
// (enterBase), which moves them into maintenanceTrash, where the next pass deletes them. It makes
// its own trash directory in maintenanceTrash, then runs in four stages, and holds comparisons off
// in only the third:
//   - under the fetch lock alone, which a base move holds while it renames into maintenanceTrash,
//     it moves into its trash directory, or deletes where it has none, every other entry of
//     maintenanceTrash (collectTrash), prunes the fetched refs, packs the refs (since fetches
//     write refs), and lists the clone's finished, non-.keep packs with their object counts
//     (pruneFetchedRefs);
//   - with no lock, while comparisons and fetches go on, it picks the packs to roll up as git's
//     geometric repack does (rollUp), writes their objects into one new promisor pack with
//     `git pack-objects --stdin-packs` and installs it, deleting nothing (writeRollUp);
//   - under the fetch lock (taken first, so waiting for a fetch blocks no question) and then the
//     store's write lock, with no git process running in the repository, it moves into its trash
//     directory the rolled packs' files, the files of any pack with no .idx and no .keep, and
//     git's temporary pack files (dropRolled);
//   - with no lock, it deletes its trash directory, which it also does when a stage fails.
//
// The order of its renames leaves a clone git reads wherever a pass stops: the new pack's .idx is
// installed last, so until it is there git sees no new pack, and a rolled pack is moved aside only
// in the third stage, its .idx first, after the new pack holding its objects is installed. git
// does not read the files of a pack with no .idx, which a stopped pass leaves, or git's temporary
// pack files (tmp_pack_, tmp_idx_, tmp_rev_), which a stopped pass or fetch leaves, and the next
// pass's third stage moves both aside (packRemnants). A pass renames no loose-object directory.
//
// A pass rolls the packs that came in since the last pass and, where those hold more than half
// the objects of the next larger pack, that pack too, and so on up (rollCount), leaving the packs
// above as they are: a pass costs what came in since the last pass and the larger packs it takes
// in with it, and an object is rewritten about log2 of the clone's growth times. git's own ways to
// do this do not serve a promisor clone: `git repack --geometric=2` and `git multi-pack-index
// repack` (git maintenance's incremental-repack) both write the rolled promisor packs' objects
// into a pack with no .promisor, so once the rolled packs are gone `git fsck --connectivity-only`
// finds trees that link to blobs the clone lacks and may not fetch; `git repack -a` writes every
// promisor object again whatever --keep-pack keeps; and `git repack -d` also runs prune-packed,
// whose rmdir of an empty objects/<xx> races a comparison creating a loose object in it.
//
// It answers how long the third stage held the store, from asking for its lock to releasing it:
// how long the pass held the questions off.
func (r *repository) maintain(ctx context.Context) (held time.Duration, err error) {
	// Without a trash directory, dropRolled deletes the rolled packs under the lock instead, and
	// collectTrash deletes the entries of maintenanceTrash in place.
	trashes := filepath.Join(r.dir, maintenanceTrash)
	trash := ""
	if os.MkdirAll(trashes, 0o700) == nil {
		if made, mkErr := os.MkdirTemp(trashes, "pass-"); mkErr == nil {
			trash = made
		}
	}
	if trash != "" {
		defer func() { err = errors.Join(err, os.RemoveAll(trash)) }()
	}
	g := gitRunner{repo: r, dir: r.dir}
	packs, err := r.pruneFetchedRefs(ctx, g, trash)
	if err != nil {
		return 0, err
	}
	if pause := repackPause; pause != nil {
		pause()
	}
	rolled, err := r.writeRollUp(ctx, g, trashes, packs)
	if err != nil {
		return 0, err
	}
	return r.dropRolled(trash, rolled)
}

// writeRollUp is a maintenance pass's second stage, which holds no lock. It writes the objects of
// the packs rollUp picks from packs into one new pack with `git pack-objects --stdin-packs`, which
// reads the picked packs' names and, each after a ^, those of the other listed packs, whose
// objects it leaves out. git runs with no remote, so it fetches nothing. It writes the pack into a
// directory of trashes, on the clone's volume, beside an empty .promisor, since each of its
// objects came from the promisor remote, and renames the files into objects/pack: the .pack, its
// .rev where git wrote one, the .promisor, and the .idx last, since git finds a pack by its .idx
// and reads its .promisor then. It deletes nothing, so a comparison or lazy fetch reading a rolled
// pack meanwhile still reads it, and runs no prune-packed. Where objects/pack already holds an
// .idx of the new pack's name, that pack holds the same objects: it installs nothing, marks that
// pack .promisor where no .promisor marks it, since its objects came from the promisor remote, and
// leaves it out of its answer. Where a rename fails, it removes what it renamed and answers the
// error, so the pass removes no rolled pack. It answers the rolled packs, none where rollUp picks
// none.
func (r *repository) writeRollUp(ctx context.Context, g gitRunner, trashes string, packs []listedPack) (rolled []listedPack, err error) {
	rolled = rollUp(packs)
	if len(rolled) == 0 {
		return nil, nil
	}
	picked := make(map[string]bool, len(rolled))
	for _, p := range rolled {
		picked[p.base] = true
	}
	var stdin bytes.Buffer
	for _, p := range packs {
		if !picked[p.base] {
			stdin.WriteByte('^')
		}
		stdin.WriteString(filepath.Base(p.base))
		stdin.WriteString(".pack\n")
	}
	tmp, err := os.MkdirTemp(trashes, "roll-up-")
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(tmp)) }()
	out, err := g.execute(ctx, stdin.Bytes(), false, "pack-objects", "--stdin-packs", "--delta-base-offset", "-q", "--", filepath.Join(tmp, "pack"))
	if err != nil {
		return nil, err
	}
	hash := strings.TrimSpace(string(out))
	if !shaRule.MatchString(hash) {
		return nil, fmt.Errorf("git pack-objects named no pack it wrote: %q", hash)
	}
	name := "pack-" + hash
	installed := filepath.Join(r.dir, "objects", "pack", name)
	if _, err := os.Stat(installed + ".idx"); err == nil {
		if f, mkErr := os.OpenFile(installed+".promisor", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600); mkErr == nil {
			if closeErr := f.Close(); closeErr != nil {
				return nil, closeErr
			}
		} else if !errors.Is(mkErr, os.ErrExist) {
			return nil, mkErr
		}
		return slices.DeleteFunc(rolled, func(p listedPack) bool { return p.base == installed }), nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	written := filepath.Join(tmp, name)
	if err := os.WriteFile(written+".promisor", nil, 0o600); err != nil {
		return nil, err
	}
	var renamed []string
	for _, ext := range []string{".pack", ".rev", ".promisor", ".idx"} {
		if ext == ".rev" {
			if _, statErr := os.Stat(written + ext); errors.Is(statErr, os.ErrNotExist) {
				continue
			}
		}
		if renameErr := os.Rename(written+ext, installed+ext); renameErr != nil {
			for _, path := range renamed {
				renameErr = errors.Join(renameErr, os.Remove(path))
			}
			return nil, renameErr
		}
		renamed = append(renamed, installed+ext)
	}
	return rolled, nil
}

// pruneFetchedRefs is a maintenance pass's first stage, under the fetch lock alone. It moves into
// trash, or deletes where trash is "", every other entry of maintenanceTrash (collectTrash), keeps
// keepFetchedRefs fetched refs, those of the latest fetches, and packs the refs (fetches write
// refs), then lists the clone's finished, non-.keep packs (listPacks), of which writeRollUp rolls
// up the small ones.
func (r *repository) pruneFetchedRefs(ctx context.Context, g gitRunner, trash string) ([]listedPack, error) {
	r.fetch.Lock()
	defer r.fetch.Unlock()
	if err := r.collectTrash(trash); err != nil {
		return nil, err
	}
	out, err := g.run(ctx, nil, "for-each-ref", "--sort=-refname", "--format=%(refname)", "--", fetchedRefs)
	if err != nil {
		return nil, err
	}
	if refs := strings.Fields(string(out)); len(refs) > keepFetchedRefs {
		var deletes bytes.Buffer
		for _, ref := range refs[keepFetchedRefs:] {
			fmt.Fprintf(&deletes, "delete %s\n", ref)
		}
		if _, err := g.run(ctx, deletes.Bytes(), "update-ref", "--stdin"); err != nil {
			return nil, err
		}
	}
	if _, err := g.run(ctx, nil, "pack-refs", "--all", "--prune"); err != nil {
		return nil, err
	}
	return r.listPacks()
}

// collectTrash moves into trash, a maintenance pass's own trash directory in maintenanceTrash,
// every other entry there: the base- directories of the base moves since the last pass, which
// hold the loose objects they moved aside (moveBase), and what a pass that stopped before deleting
// its trash left. With trash "", as where the pass could make no trash directory (a full volume),
// it deletes each entry in place, as dropRolled deletes the rolled packs, so the space they hold
// frees and a later pass can make its trash directory again. Its caller holds r.fetch, which a
// base move holds while it renames into maintenanceTrash, and one pass runs at a time
// (startMaintenance), so nothing renames into or reads an entry it moves or deletes.
func (r *repository) collectTrash(trash string) error {
	trashes := filepath.Join(r.dir, maintenanceTrash)
	entries, err := os.ReadDir(trashes)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if trash == "" {
			if err := os.RemoveAll(filepath.Join(trashes, name)); err != nil {
				return err
			}
		} else if name != filepath.Base(trash) {
			if err := os.Rename(filepath.Join(trashes, name), filepath.Join(trash, name)); err != nil {
				return err
			}
		}
	}
	return nil
}

// dropRolled is a maintenance pass's third stage. It moves the files of each pack of rolled whose
// .pack is still the file the pass listed into trash, its .idx first so no git that reads
// objects/pack again meets an .idx whose .pack is gone, then the files of each pack with no .idx
// and no .keep, which a stopped pass left, and git's temporary pack files (tmp_pack_, tmp_idx_,
// tmp_rev_), which a stopped pass or fetch left (packRemnants). Moving a file is a rename, which
// takes no time that grows with the file, so the pass deletes the files in its fourth stage, with
// no lock. It acquires r.fetch first (waiting for any running fetch blocks no question) and then
// r.objects's write lock, so no git process runs in the repository meanwhile: neither a fetch nor
// a comparison or lazy promisor fetch reads what it moves or writes a pack that has no .idx yet.
// Packs the pass did not roll, those added during its second stage among them, stay. Where it
// cannot move a pack's file, or trash is "", it deletes it under the lock. It moves no loose
// object and clears no kept result: each object of a pack it moves is in the pack the pass
// installed, and the loose objects stay until the base moves (enterBase). It answers how long it
// held r.objects, from asking for its lock to releasing it.
func (r *repository) dropRolled(trash string, rolled []listedPack) (time.Duration, error) {
	r.fetch.Lock()
	defer r.fetch.Unlock()
	asked := time.Now()
	r.objects.Lock()
	var err error
	for _, pack := range rolled {
		cur, statErr := os.Stat(pack.base + ".pack")
		if errors.Is(statErr, os.ErrNotExist) {
			continue
		}
		if statErr != nil {
			err = errors.Join(err, statErr)
			continue
		}
		if !os.SameFile(pack.info, cur) {
			continue
		}
		for _, ext := range packExtensions {
			err = errors.Join(err, discardPackFile(pack.base+ext, trash))
		}
	}
	remnants, listErr := r.packRemnants()
	err = errors.Join(err, listErr)
	for _, path := range remnants {
		err = errors.Join(err, discardPackFile(path, trash))
	}
	r.objects.Unlock()
	return time.Since(asked), err
}

// discardPackFile moves the pack file at path into trash, or deletes it where it cannot or trash
// is "". A file that is not there is no error.
func discardPackFile(path, trash string) error {
	if trash != "" && os.Rename(path, filepath.Join(trash, filepath.Base(path))) == nil {
		return nil
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// execute is the only entry to git. No token is in argv, persisted config, or
// error output. Lazy promisor blob reads inherit the same per-request header.
// git's environment is this function's alone, none of the worker's own: no variable of the process
// (a GIT_DIR, a HOME, a locale, a proxy) changes what git reads, runs or prints, and Dispatch reads
// its environment only through cmd/dispatch's settings table (internal/textcheck). git finds its
// own helpers through its exec path. Remote calls name their origin without storing it.
func (g *gitRunner) execute(ctx context.Context, stdin []byte, withRemote bool, args ...string) ([]byte, error) {
	config := []string{"-c", "core.hooksPath=/dev/null", "-c", "merge.renormalize=false", "-c", "core.fsmonitor=false", "-c", "protocol.allow=never", "-c", "credential.helper=", "-c", "core.attributesFile=/dev/null", "-c", "gc.auto=0", "-c", "maintenance.auto=false"}
	if withRemote {
		config = append(config, "-c", "protocol.https.allow=always", "-c", "remote.origin.url="+g.repo.url, "-c", "remote.origin.promisor=true", "-c", "remote.origin.partialclonefilter=blob:none")
		if g.repo.fileOrigin {
			config = append(config, "-c", "protocol.file.allow=always")
		}
	}
	cmd := exec.CommandContext(ctx, "git", append(config, args...)...)
	cmd.Dir = g.dir
	env := []string{"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "HOME=" + g.repo.home, "XDG_CONFIG_HOME=" + g.repo.home, "GIT_TERMINAL_PROMPT=0", "GIT_ATTR_NOSYSTEM=1", "LC_ALL=C", "GIT_AUTHOR_NAME=CI test", "GIT_AUTHOR_EMAIL=ci-test@example.com", "GIT_COMMITTER_NAME=CI test", "GIT_COMMITTER_EMAIL=ci-test@example.com", "GIT_AUTHOR_DATE=2000-01-01T00:00:00Z", "GIT_COMMITTER_DATE=2000-01-01T00:00:00Z"}
	if g.shared {
		env = append(env, "GIT_OBJECT_DIRECTORY="+filepath.Join(g.repo.dir, "objects"))
	}
	var auth string
	if withRemote && g.token != "" {
		auth = base64.StdEncoding.EncodeToString([]byte("x-access-token:" + g.token))
		env = append(env, "GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=http.extraHeader", "GIT_CONFIG_VALUE_0=Authorization: Basic "+auth)
	}
	cmd.Env = env
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	started := time.Now()
	err := cmd.Run()
	g.repo.recordGit(gitSubcommand(args), time.Since(started))
	if err != nil {
		if ctx.Err() != nil {
			return stdout.Bytes(), ctx.Err()
		}
		message := strings.TrimSpace(stderr.String())
		if auth != "" {
			message = strings.ReplaceAll(message, g.token, "[redacted]")
			message = strings.ReplaceAll(message, auth, "[redacted]")
		}
		if len(message) > 2048 {
			message = message[:2048]
		}
		return stdout.Bytes(), &gitError{cause: err, message: message}
	}
	return stdout.Bytes(), nil
}

func (g *gitRunner) run(ctx context.Context, stdin []byte, args ...string) ([]byte, error) {
	return g.execute(ctx, stdin, true, args...)
}

// local runs git with no remote, so the call can fetch nothing: a commit the clone lacks fails it,
// where under the promisor remote git would fetch the commit lazily, with its whole history and no
// fetched ref (fetchMissing's probe reads absence this way).
func (g *gitRunner) local(ctx context.Context, args ...string) ([]byte, error) {
	return g.execute(ctx, nil, false, args...)
}

// isAncestor answers whether ancestor is an ancestor of commit, or the error of a git that could
// not tell.
func (g *gitRunner) isAncestor(ctx context.Context, ancestor, commit string) (bool, error) {
	_, err := g.run(ctx, nil, "merge-base", "--is-ancestor", "--", ancestor, commit)
	if err == nil {
		return true, nil
	}
	if exitOne(err) {
		return false, nil
	}
	return false, err
}

// initBare makes the runner's directory an empty bare repository.
func (g *gitRunner) initBare(ctx context.Context) error {
	_, err := g.local(ctx, "init", "--bare", "--quiet", "--template=", "--", g.dir)
	return err
}

type gitError struct {
	cause   error
	message string
}

func (e *gitError) Error() string {
	if e.message == "" {
		return "git: " + e.cause.Error()
	}
	return "git: " + e.message
}

func (e *gitError) Unwrap() error { return e.cause }

func exitOne(err error) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.ExitCode() == 1
}
