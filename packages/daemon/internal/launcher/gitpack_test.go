//go:build linux

package launcher

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/execfile"
	"github.com/sjawhar/legion/daemon/internal/fixturegit"
	"github.com/sjawhar/legion/daemon/internal/procgroup"
	"github.com/sjawhar/legion/daemon/internal/runtime/shellprefix"
	"github.com/sjawhar/legion/daemon/internal/testwait"
	"github.com/sjawhar/legion/daemon/internal/workspace"
)

// The rows of this file are the sweep's pack of the loose refs under refs/jj of the clone
// (gitpack.go), all named TestRefPack… so that `go test -run 'TestRefPack'` runs every one. Each
// works the real clone newJJClone builds, with its refs written by `git update-ref --stdin`, a
// /proc root of its own (procRoot), and in the sweep's git field either the real git or a stand-in
// the row writes; the sweep starts the pack's init through procgroup.NoReaper, since no test of
// this package runs as PID 1 (lockClone.sweep).
//
// The pack runs git as the pod runs it, in namespaces of its own built over a cover of the row's
// own (packClone.sweep), under an init that is this test binary re-entered (packHelperLaunch), so
// the file is Linux's, as a role's namespaces are, and each row needs those namespaces
// (requireRoleNamespaces, in newPackClone). The namespace covers the machine's /tmp, so whatever
// the pack's git must reach as the row does — the clone, a stand-in and the files it writes or the
// row plants for it — lives under namespaceScratch, which is outside /tmp, where a runner's TMPDIR
// can be.
//
// A row that stops a pack at its bound ends that bound at a fact of the stand-in's run, the moment
// it has made its files, rather than at a time a loaded machine can reach first (standInBound).
// The rows that drive a real launcher are serial, and say why.

// packClone is the clone newJJClone builds with every ref packed, so the loose refs a row counts
// are the ones it wrote: jj's import and `jj workspace add` leave loose refs of their own, keep
// refs under refs/jj among them. commit is the commit every ref a row writes names, the remote's
// main, which the clone holds. cover is the cover the pack's namespace is built over, laid out for
// the row (coverUnder) beside the clone. objects is the clone's objects once a row has split them
// (splitObjects), which fill the names of the inventory's paths that depend on them.
type packClone struct {
	*jjClone
	commit  string
	cover   RoleCover
	objects fixturegit.Objects
}

func newPackClone(t *testing.T) *packClone {
	t.Helper()
	requireRoleNamespaces(t)
	root := namespaceScratch(t, "")
	c := newJJCloneUnder(t, root)
	c.run.Run(c.clone, "git", "pack-refs", "--all")
	p := &packClone{
		jjClone: c, commit: c.run.Run(c.clone, "git", "rev-parse", "refs/remotes/origin/main"),
		cover: coverUnder(t, filepath.Join(root, "cover")),
	}
	if loose := p.looseJJ(); len(loose) != 0 {
		t.Fatalf("the clone holds loose refs under refs/jj after `git pack-refs --all`: %v", loose)
	}
	return p
}

// sweep is the clone's sweep (lockClone.sweep) with the cover laid out for it, which the pack's
// namespace is built over, as the launcher's own is built over the cover of its roles.
func (c *packClone) sweep(log *lockedBuffer, proc string) *gitLockSweep {
	c.t.Helper()
	s := c.lockClone.sweep(log, proc)
	s.cover = c.cover
	return s
}

// writeRefs writes each of refs as a loose ref at the clone's commit, in one `git update-ref
// --stdin`, which is how a role's jj writes a keep ref: a file of its own under .git/refs.
func (c *packClone) writeRefs(refs ...string) {
	c.t.Helper()
	var input strings.Builder
	for _, ref := range refs {
		fmt.Fprintf(&input, "create %s %s\n", ref, c.commit)
	}
	update := exec.Command("git", "update-ref", "--stdin")
	update.Dir, update.Env, update.Stdin = c.clone, c.run.Env, strings.NewReader(input.String())
	if out, err := update.CombinedOutput(); err != nil {
		c.t.Fatalf("git update-ref --stdin of %d refs: %v\n%s", len(refs), err, out)
	}
}

// splitObjects splits the clone's objects as fixturegit.SplitObjects does — every one in one pack,
// with a multi-pack-index, and a loose commit on top of commit — and writes refs/jj/keep/l0 at the
// loose commit, beside the keep refs the row wrote at commit, so a pack of the refs reads the pack
// and the loose object both. It keeps the split in objects.
func (c *packClone) splitObjects() {
	c.t.Helper()
	c.objects = fixturegit.SplitObjects(c.run, c.gitDir, c.commit)
	c.run.Run(c.clone, "git", "update-ref", "refs/jj/keep/l0", c.objects.Loose)
}

// keepRefs is n ref names under refs/jj/keep/, each name beginning with prefix.
func keepRefs(prefix string, n int) []string {
	refs := make([]string, n)
	for i := range refs {
		refs[i] = "refs/jj/keep/" + prefix + strconv.Itoa(i)
	}
	return refs
}

// looseJJ is every loose ref under refs/jj: each regular file there whose name neither begins
// with a dot, which git reads no ref of, nor ends in .lock. It is read here and not through the
// sweep's own count, so a count that went wrong fails a row rather than agreeing with it.
func (c *packClone) looseJJ() []string {
	c.t.Helper()
	var loose []string
	err := filepath.WalkDir(filepath.Join(c.gitDir, "refs", "jj"), func(path string, entry fs.DirEntry, err error) error {
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return nil
		case err != nil:
			return err
		case entry.Type().IsRegular() && !strings.HasPrefix(entry.Name(), ".") && !strings.HasSuffix(entry.Name(), ".lock"):
			loose = append(loose, path)
		}
		return nil
	})
	if err != nil {
		c.t.Fatal(err)
	}
	return loose
}

// listing is every ref of the clone at its commit, as `git for-each-ref` prints them: what a pack,
// a failed one or a stopped one, must leave as it was.
func (c *packClone) listing() string {
	c.t.Helper()
	return c.run.Run(c.clone, "git", "for-each-ref", "--format=%(refname) %(objectname)")
}

// requireLoose fails the row unless refs/jj holds n loose refs.
func (c *packClone) requireLoose(log *lockedBuffer, n int) {
	c.t.Helper()
	if loose := c.looseJJ(); len(loose) != n {
		c.t.Fatalf("refs/jj holds %d loose refs, want %d: %v; the sweep's log:\n%s", len(loose), n, loose, log.String())
	}
}

// requireListing fails the row unless every ref is where before had it.
func (c *packClone) requireListing(log *lockedBuffer, before string) {
	c.t.Helper()
	if after := c.listing(); after != before {
		c.t.Fatalf("the refs moved:\nbefore:\n%s\nafter:\n%s\nthe sweep's log:\n%s", before, after, log.String())
	}
}

// requireLineStarting fails the row unless the log holds a line that begins with prefix, for a line
// whose end carries a duration the row cannot know.
func requireLineStarting(t *testing.T, log *lockedBuffer, prefix string) {
	t.Helper()
	if countLinesStarting(log, prefix) == 0 {
		t.Fatalf("the log holds no line beginning %q; it holds:\n%s", prefix, log.String())
	}
}

// countLinesStarting is how many lines of the log begin with prefix.
func countLinesStarting(log *lockedBuffer, prefix string) int {
	count := 0
	for _, line := range strings.Split(log.String(), "\n") {
		if strings.HasPrefix(line, prefix) {
			count++
		}
	}
	return count
}

// packedLine is the start of the line of a pack that lowered the loose count from before to
// after, which ends with how long the pack took.
func packedLine(s *gitLockSweep, before, after int) string {
	return fmt.Sprintf("launcher: packed the refs under refs/jj of the clone %q: %d loose before, %d after, in ", s.ws.Clone, before, after)
}

// standInGit writes a stand-in for the git the sweep packs with (gitLockSweep.git) and answers its
// path: a bash script that runs body where the sweep runs its git, in the clone
// (workspace.PackRefsCommand's dir), so body reaches the clone's git directory as .git. It is
// written through execfile, so a child another row forks meanwhile cannot hold it open for writing
// and fail its exec with "text file busy", and under namespaceScratch, where the pack's namespace
// reaches it.
func standInGit(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(namespaceScratch(t, ""), "git")
	if err := execfile.Write(path, []byte("#!/bin/bash\nexport LC_ALL=C\nset -u\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

// recordingGit is a stand-in that writes each start of it to started and does nothing else, so a
// row that must start no git reads started as absent (requireNoStart).
func recordingGit(t *testing.T) (git, started string) {
	t.Helper()
	started = filepath.Join(namespaceScratch(t, ""), "started")
	return standInGit(t, "printf '%s\\n' \"$*\" >> "+shellprefix.Literal(started)+"\n"), started
}

// requireNoStart fails the row when the recording stand-in was started.
func requireNoStart(t *testing.T, started string, log *lockedBuffer) {
	t.Helper()
	body, err := os.ReadFile(started)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the pass started the sweep's git (%v): %q; its log:\n%s", err, body, log.String())
	}
}

// leftRef is the keep ref whose lock a stand-in pack leaves under refs/jj.
const leftRef = "k0"

// leaveFiles is the part of a stand-in pack that leaves what a git ended mid-pack by a signal it
// runs no handler for leaves (diedUnhandled): packed-refs.lock, which git closes as soon as it
// takes it (git 2.47.3 refs/packed-backend.c, packed_refs_lock), packed-refs.new, and the lock of
// a ref under refs/jj; then ready, which says all three are there. packed-refs itself it leaves
// as it was. A git that SIGHUP, SIGINT, SIGQUIT, SIGPIPE or SIGTERM ends removes its
// packed-refs.lock and packed-refs.new first, so every stand-in that runs it dies by a signal
// outside those five: it ignores SIGTERM, which leaves it to the stop's SIGKILL, or kills itself
// by SIGKILL or SIGABRT.
func leaveFiles(ready string) string {
	return ": > .git/packed-refs.lock\n: > .git/packed-refs.new\n: > .git/refs/jj/keep/" + leftRef + ".lock\n: > " + shellprefix.Literal(ready) + "\n"
}

// leftFiles is the three files leaveFiles leaves, by their paths in c.
func (c *packClone) leftFiles() []string {
	return []string{
		filepath.Join(c.gitDir, "packed-refs.lock"),
		filepath.Join(c.gitDir, "packed-refs.new"),
		filepath.Join(c.gitDir, "refs", "jj", "keep", leftRef+".lock"),
	}
}

// waitForever is the end of a stand-in that waits to be stopped. Its own end, a minute on, is only
// there so a stand-in no row stopped does not outlive the test binary. Its loop is bash's builtins
// and sleep alone: a SIGTERM that met a command substitution (`$(seq …)`) would cut its list
// short, and the stand-in would exit 0 where the row reads a stand-in that stays.
const waitForever = "end=$((SECONDS + 60)); while [ \"$SECONDS\" -lt \"$end\" ]; do sleep 0.05; done\n"

// standInBound ends the bounds of a sweep's packs where the row says (end), at a fact of the
// pack's run, rather than at a time a loaded machine can reach before the stand-in has made its
// files: each bound the sweep asks for (gitLockSweep.expire) is a testwait.StandInDeadline that
// passes at end, as the deadline it stands in for passes (docs/testing.md). A bound asked for after
// end has passed already.
type standInBound struct {
	ended chan struct{}
	once  sync.Once
}

func newStandInBound() *standInBound {
	return &standInBound{ended: make(chan struct{})}
}

func (b *standInBound) expire(ctx context.Context, _ time.Duration) (context.Context, context.CancelFunc) {
	bound, pass, cancel := testwait.StandInDeadline(ctx)
	go func() {
		select {
		case <-b.ended:
			pass(nil)
		case <-bound.Done():
		}
	}()
	return bound, cancel
}

func (b *standInBound) end() {
	b.once.Do(func() { close(b.ended) })
}

// runningPass is one pass of a sweep running in a goroutine of its own (startPass): done is closed
// once it has returned, and returned is that moment, read after done.
type runningPass struct {
	done     chan struct{}
	returned time.Time
}

// startPass runs one pass of s in a goroutine of its own. A row that fails while the pass still
// runs ends its bound in its cleanup (b, where it has one) and waits for the pass there, so no
// stand-in outlives the row and no pass writes into a directory the row's cleanup removes.
func startPass(t *testing.T, s *gitLockSweep, ctx context.Context, first bool, b *standInBound) *runningPass {
	t.Helper()
	p := &runningPass{done: make(chan struct{})}
	go func() {
		s.pass(ctx, first)
		p.returned = time.Now()
		close(p.done)
	}()
	t.Cleanup(func() {
		if b != nil {
			b.end()
		}
		select {
		case <-p.done:
		case <-time.After(cleanupBeforeDeadline(t)):
			t.Errorf("the sweep's pass did not return, to 10 s before the test binary's deadline")
		}
	})
	return p
}

// wait is the moment the pass returned, once it has.
func (p *runningPass) wait(t *testing.T) time.Time {
	t.Helper()
	testwait.Receive(t, "the sweep's pass to return", p.done)
	return p.returned
}

// awaitFile waits until path is there: the stand-in's word that it has made its files.
func awaitFile(t *testing.T, path string) {
	t.Helper()
	testwait.Eventually(t, "the stand-in pack to write "+path, func() bool {
		_, err := os.Lstat(path)
		return err == nil
	})
}

// stoppedLine is the line of a pack its bound stopped, the launcher's SIGTERM, then its SIGKILL
// where the SIGTERM did not end it, which ended it with ending.
func stoppedLine(s *gitLockSweep, bound time.Duration, ending string) string {
	return fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q was stopped at its bound of %s (SIGTERM, then SIGKILL after %s), which ended it with %q",
		s.ws.Clone, bound, procgroup.StopGrace, ending)
}

// termLatency is how long after the group's SIGTERM a row allows the stand-in's TERM trap to run
// and read the clock: the trap runs once the shell has been scheduled after its foreground sleep
// died of the same signal, and $EPOCHREALTIME is a builtin, so no fork stands between.
const termLatency = 250 * time.Millisecond

// readEpoch is the time a stand-in wrote to path from $EPOCHREALTIME: seconds, a point, and
// microseconds.
func readEpoch(t *testing.T, path string) time.Time {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("the stand-in wrote no time to %s: %v", path, err)
	}
	seconds, micros, ok := strings.Cut(strings.TrimSpace(string(body)), ".")
	whole, err := strconv.ParseInt(seconds, 10, 64)
	fraction, fractionErr := strconv.ParseInt(micros, 10, 64)
	if !ok || err != nil || fractionErr != nil {
		t.Fatalf("the stand-in wrote %q to %s, which is no $EPOCHREALTIME", body, path)
	}
	return time.Unix(whole, fraction*int64(time.Microsecond))
}

// The sweep's pack in six parts, each a subtest over a clone of its own.
func TestRefPack(t *testing.T) {
	t.Parallel()

	// The first pass packs whatever the count, before the launcher serves a role, and only what is
	// under refs/jj: pack-refs' --include leaves every tag and every other ref loose.
	t.Run("part 1: a first pass packs the loose refs under refs/jj and no other", func(t *testing.T) {
		t.Parallel()
		c := newPackClone(t)
		others := []string{"refs/heads/one", "refs/heads/two", "refs/heads/three", "refs/tags/v1"}
		c.writeRefs(append(keepRefs("k", 10), others...)...)
		before := c.listing()
		log := &lockedBuffer{}
		s := c.sweep(log, procRoot(t, os.Getpid()))
		s.pass(context.Background(), true)
		c.requireLoose(log, 0)
		for _, ref := range others {
			if info, err := os.Lstat(filepath.Join(c.gitDir, filepath.FromSlash(ref))); err != nil || !info.Mode().IsRegular() {
				t.Fatalf("%s is no loose ref after the pack (%v); the sweep's log:\n%s", ref, err, log.String())
			}
		}
		c.requireListing(log, before)
		requireLineStarting(t, log, packedLine(s, 10, 0))
		if s.packFailed {
			t.Fatalf("a pack that succeeded left packFailed set; the log:\n%s", log.String())
		}
	})

	// A clock pass packs at 64 and not below, and a lock under refs/jj is no loose ref.
	t.Run("part 2: a clock pass packs at 64 loose refs and not at 63", func(t *testing.T) {
		t.Parallel()
		c := newPackClone(t)
		c.writeRefs(keepRefs("k", 63)...)
		packed := filepath.Join(c.gitDir, "packed-refs")
		bytesBefore, err := os.ReadFile(packed)
		if err != nil {
			t.Fatal(err)
		}
		infoBefore, err := os.Lstat(packed)
		if err != nil {
			t.Fatal(err)
		}
		git, started := recordingGit(t)
		log := &lockedBuffer{}
		s := c.sweep(log, procRoot(t, os.Getpid()))
		s.git = git
		s.pass(context.Background(), false)
		requireNoStart(t, started, log)
		bytesAfter, err := os.ReadFile(packed)
		if err != nil {
			t.Fatal(err)
		}
		infoAfter, err := os.Lstat(packed)
		if err != nil {
			t.Fatal(err)
		}
		if string(bytesAfter) != string(bytesBefore) || !os.SameFile(infoAfter, infoBefore) || !infoAfter.ModTime().Equal(infoBefore.ModTime()) {
			t.Fatal("a clock pass over 63 loose refs changed packed-refs")
		}
		if log.String() != "" {
			t.Fatalf("a clock pass that packed nothing wrote:\n%s", log.String())
		}
		c.requireLoose(log, 63)

		c.writeRefs("refs/jj/keep/k63")
		s.git = "git"
		s.pass(context.Background(), false)
		c.requireLoose(log, 0)
		requireLineStarting(t, log, packedLine(s, 64, 0))

		c.writeRefs(keepRefs("l", 63)...)
		c.lock("refs/jj/keep/x.lock", "", 0)
		s.git = git
		s.pass(context.Background(), false)
		requireNoStart(t, started, log)
		c.requireLoose(log, 63)
	})

	// git waits 1 s for packed-refs.lock (core.packedRefsTimeout) and gives up: the pack fails, the
	// lock its holder took stays, and the next pass packs again below 64.
	t.Run("part 3: a pack that fails leaves every ref and the next pass packs again", func(t *testing.T) {
		t.Parallel()
		c := newPackClone(t)
		c.writeRefs(keepRefs("k", 5)...)
		before := c.listing()
		lock := c.lock("packed-refs.lock", "", 0)
		held, err := os.OpenFile(lock, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer held.Close()
		log := &lockedBuffer{}
		s := c.sweep(log, procRoot(t, os.Getpid()))
		s.pass(context.Background(), true)
		requireKept(t, log, lock, "a process of the container holds it open")
		c.requireListing(log, before)
		c.requireLoose(log, 5)
		failed := fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q exited 128: ", s.ws.Clone)
		if count := countLinesStarting(log, failed); count != 1 {
			t.Fatalf("the failed pack wrote %d lines beginning %q, want 1; the log:\n%s", count, failed, log.String())
		}
		if !strings.Contains(log.String(), "packed-refs.lock") {
			t.Fatalf("the failure line does not carry what git said of the lock; the log:\n%s", log.String())
		}
		if !s.packFailed {
			t.Fatalf("a pack that failed left packFailed clear; the log:\n%s", log.String())
		}

		if err := held.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(lock); err != nil {
			t.Fatal(err)
		}
		s.pass(context.Background(), false)
		c.requireLoose(log, 0)
		requireLineStarting(t, log, packedLine(s, 5, 0))
		if s.packFailed {
			t.Fatalf("a pack that succeeded left packFailed set; the log:\n%s", log.String())
		}
	})

	// A pack that does not end at SIGTERM gets SIGKILL 1 s after it, and the files it left that no
	// process holds go in that pass, after the clock pass's second read and with no age guard.
	t.Run("part 4: a pack that ignores SIGTERM", func(t *testing.T) {
		t.Parallel()
		ignoresTerm := func(t *testing.T, term, ready string) string {
			return standInGit(t, "trap 'printf \"%s\\n\" \"$EPOCHREALTIME\" > "+shellprefix.Literal(term)+"' TERM\n"+leaveFiles(ready)+waitForever)
		}

		t.Run("gets SIGKILL a second after its SIGTERM, and its files go", func(t *testing.T) {
			t.Parallel()
			c := newPackClone(t)
			c.writeRefs(keepRefs("k", 64)...)
			before := c.listing()
			dir := namespaceScratch(t, "")
			term, ready := filepath.Join(dir, "term"), filepath.Join(dir, "ready")
			log := &lockedBuffer{}
			s := c.sweep(log, procRoot(t, os.Getpid()))
			s.git = ignoresTerm(t, term, ready)
			bound := newStandInBound()
			s.expire = bound.expire
			p := startPass(t, s, context.Background(), false, bound)
			awaitFile(t, ready)
			bound.end()
			returned := p.wait(t)
			termed := readEpoch(t, term)
			if returned.Sub(termed) < procgroup.StopGrace-termLatency {
				t.Fatalf("the pack's TERM trap ran at %s and the pass had returned by %s, %s later: its SIGKILL came before the %s grace after its SIGTERM; the log:\n%s",
					termed.Format(time.RFC3339Nano), returned.Format(time.RFC3339Nano), returned.Sub(termed), procgroup.StopGrace, log.String())
			}
			requireLine(t, log, stoppedLine(s, gitPackBound, "signal: killed"))
			for _, path := range c.leftFiles() {
				requireRemoved(t, log, path)
			}
			c.requireListing(log, before)
			if !s.packFailed {
				t.Fatalf("a stopped pack left packFailed clear; the log:\n%s", log.String())
			}

			s.git, s.expire = "git", nil
			s.pass(context.Background(), false)
			c.requireLoose(log, 0)
			requireLineStarting(t, log, packedLine(s, 64, 0))
		})

		t.Run("a packed-refs.lock a process of the test holds open stays", func(t *testing.T) {
			t.Parallel()
			c := newPackClone(t)
			c.writeRefs(keepRefs("k", 64)...)
			dir := namespaceScratch(t, "")
			term, ready := filepath.Join(dir, "term"), filepath.Join(dir, "ready")
			log := &lockedBuffer{}
			s := c.sweep(log, procRoot(t, os.Getpid()))
			s.git = ignoresTerm(t, term, ready)
			bound := newStandInBound()
			s.expire = bound.expire
			p := startPass(t, s, context.Background(), false, bound)
			awaitFile(t, ready)
			left := c.leftFiles()
			held, err := os.OpenFile(left[0], os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer held.Close()
			bound.end()
			p.wait(t)
			requireKept(t, log, left[0], "a process of the container holds it open")
			for _, path := range left[1:] {
				requireRemoved(t, log, path)
			}
		})
	})

	// The launcher's first pass packs under that pass's own bound; a pack that outlasts it is
	// stopped as part 4's is, its files go at once under the first pass's rule, serve returns, and
	// the next pass packs again below 64.
	t.Run("part 5: a first pass whose pack outlasts the first pass's bound", func(t *testing.T) {
		t.Parallel()
		c := newPackClone(t)
		c.writeRefs(keepRefs("k", 10)...)
		before := c.listing()
		ready := filepath.Join(namespaceScratch(t, ""), "ready")
		log := &lockedBuffer{}
		s := c.sweep(log, procRoot(t, os.Getpid()))
		s.interval = time.Hour
		// The first pass's rule removes what no process holds at once; a recheck of an hour
		// would hold serve for that hour, which this row would fail on.
		s.recheck = time.Hour
		s.git = standInGit(t, "trap '' TERM\n"+leaveFiles(ready)+waitForever)
		bound := newStandInBound()
		s.expire = bound.expire
		ctx, cancel := context.WithCancel(context.Background())
		served := make(chan (<-chan struct{}), 1)
		go func() { served <- s.serve(ctx) }()
		var done <-chan struct{}
		t.Cleanup(func() {
			bound.end()
			cancel()
			if done == nil {
				done = <-served
			}
			<-done
		})
		awaitFile(t, ready)
		bound.end()
		done = testwait.Receive(t, "serve's return after its first pass", served)
		requireLine(t, log, stoppedLine(s, gitLockFirstPassBound, "signal: killed"))
		for _, path := range c.leftFiles() {
			requireRemoved(t, log, path)
		}
		c.requireListing(log, before)
		if strings.Contains(log.String(), "with locks it had not decided") {
			t.Fatalf("a stopped first pack wrote serve's line of a lock loop its bound stopped; the log:\n%s", log.String())
		}

		s.mu.Lock()
		s.git, s.expire = "git", nil
		s.mu.Unlock()
		s.pass(ctx, false)
		c.requireLoose(log, 0)
		requireLineStarting(t, log, packedLine(s, 10, 0))
	})

	// A packed-refs.new a killed git left blocks every later write of packed-refs, and the sweep
	// treats one no process holds as it treats packed-refs.lock.
	t.Run("part 6: a packed-refs.new no process holds goes as a lock does", func(t *testing.T) {
		t.Parallel()
		t.Run("at the first pass, at any age", func(t *testing.T) {
			t.Parallel()
			c := newPackClone(t)
			left := c.lock("packed-refs.new", "", time.Second)
			log := &lockedBuffer{}
			c.sweep(log, procRoot(t, os.Getpid())).pass(context.Background(), true)
			requireRemoved(t, log, left)
		})
		t.Run("at a clock pass, once it is older than the guard", func(t *testing.T) {
			t.Parallel()
			c := newPackClone(t)
			left := c.lock("packed-refs.new", "", time.Second)
			log := &lockedBuffer{}
			s := c.sweep(log, procRoot(t, os.Getpid()))
			s.pass(context.Background(), false)
			requireKept(t, log, left, "it is younger than the "+gitLockGuard.String()+" guard")
			old := time.Now().Add(-time.Hour)
			if err := os.Chtimes(left, old, old); err != nil {
				t.Fatal(err)
			}
			s.pass(context.Background(), false)
			requireRemoved(t, log, left)
		})
		t.Run("one a process of the test holds open stays", func(t *testing.T) {
			t.Parallel()
			c := newPackClone(t)
			left := c.lock("packed-refs.new", "", time.Hour)
			held, err := os.OpenFile(left, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer held.Close()
			log := &lockedBuffer{}
			c.sweep(log, procRoot(t, os.Getpid())).pass(context.Background(), true)
			requireKept(t, log, left, "a process of the container holds it open")
		})
	})
}

// A first pass over a clone with no loose ref under refs/jj starts no git and writes nothing: a
// pack of nothing packs nothing.
func TestRefPackFirstPassWithNothingLooseStartsNoGit(t *testing.T) {
	t.Parallel()
	c := newPackClone(t)
	git, started := recordingGit(t)
	log := &lockedBuffer{}
	s := c.sweep(log, procRoot(t, os.Getpid()))
	s.git = git
	s.pass(context.Background(), true)
	requireNoStart(t, started, log)
	if log.String() != "" {
		t.Fatalf("a first pass with nothing to pack wrote:\n%s", log.String())
	}
}

// Every pack that did not succeed is reported, each with its own line, the last of what git said
// quoted: a failure that repeats is a line each pass.
func TestRefPackReportsEachFailedPack(t *testing.T) {
	t.Parallel()
	c := newPackClone(t)
	c.writeRefs(keepRefs("k", 64)...)
	log := &lockedBuffer{}
	s := c.sweep(log, procRoot(t, os.Getpid()))
	s.git = standInGit(t, "printf 'a pack that fails\\n' >&2\nexit 3\n")
	s.pass(context.Background(), false)
	s.pass(context.Background(), false)
	failed := fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q exited 3: %q", s.ws.Clone, "a pack that fails")
	if count := strings.Count(log.String(), failed+"\n"); count != 2 {
		t.Fatalf("two failed packs wrote %d lines %q, want 2; the log:\n%s", count, failed, log.String())
	}
}

// roleDelete is a role's `git update-ref --stdin` transaction in the clone that deletes a packed
// ref: from its prepare to its commit git holds packed-refs.lock (lock), with no descriptor open
// on it.
type roleDelete struct {
	c      *packClone
	ref    string
	lock   string
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.Reader
}

// startRoleDelete starts the transaction that deletes ref, its git run with args before
// update-ref, and sends it start, delete and prepare. The row's cleanup kills it where it still
// runs, as one that waits for a lock the row's pass holds does.
func (c *packClone) startRoleDelete(ref string, args ...string) *roleDelete {
	c.t.Helper()
	cmd := exec.Command("git", append(args, "update-ref", "--stdin")...)
	cmd.Dir, cmd.Env = c.clone, c.run.Env
	stdin, err := cmd.StdinPipe()
	if err != nil {
		c.t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		c.t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { _ = stdin.Close(); _ = cmd.Process.Kill(); _ = cmd.Wait() })
	if _, err := fmt.Fprintf(stdin, "start\ndelete %s\nprepare\n", ref); err != nil {
		c.t.Fatal(err)
	}
	return &roleDelete{c: c, ref: ref, lock: filepath.Join(c.gitDir, "packed-refs.lock"), cmd: cmd, stdin: stdin, stdout: stdout}
}

// prepared waits for the transaction's answer to its prepare, the moment it holds lock.
func (r *roleDelete) prepared(t *testing.T) {
	t.Helper()
	said := make([]byte, 0, 64)
	for !strings.Contains(string(said), "prepare: ok\n") {
		chunk := make([]byte, 64)
		n, err := r.stdout.Read(chunk)
		if err != nil {
			t.Fatalf("the role's git update-ref said %q and then: %v", said, err)
		}
		said = append(said, chunk[:n]...)
	}
	if swept(r.lock) {
		t.Fatal("the role's transaction holds no packed-refs.lock after its prepare")
	}
}

// requireCommits fails the row where the sweep's pass removed the role's lock, or where the role's
// commit after it fails or leaves the ref it deleted.
func (r *roleDelete) requireCommits(t *testing.T, log *lockedBuffer) {
	t.Helper()
	if swept(r.lock) || strings.Contains(log.String(), "removed the git lock "+strconv.Quote(r.lock)+",") {
		t.Fatalf("the sweep removed the role's packed-refs.lock after the stopped pack; the log:\n%s", log.String())
	}
	if _, err := fmt.Fprint(r.stdin, "commit\n"); err != nil {
		t.Fatal(err)
	}
	if err := r.stdin.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r.cmd.Wait(); err != nil {
		t.Fatalf("the role's transaction failed its commit after the sweep's pass: %v; the log:\n%s", err, log.String())
	}
	if refs := r.c.run.Run(r.c.clone, "git", "for-each-ref", r.ref); refs != "" {
		t.Fatalf("the role's committed delete left %q", refs)
	}
}

// git 2.47.3 holds packed-refs.lock with no open descriptor, so a role's live lock and a stopped
// pack's look alike to /proc. A pack killed after its commit and its unlock has let its lock go,
// and a packed-refs.lock then is a role's: newer than the packed-refs the pack wrote, it stays,
// and the role's transaction commits.
func TestRefPackLeavesARolesPackedRefsLockAfterTheStoppedPackCommitted(t *testing.T) {
	t.Parallel()
	c := newPackClone(t)
	c.writeRefs("refs/heads/gone")
	c.run.Run(c.clone, "git", "pack-refs", "--all")
	c.writeRefs(keepRefs("k", 64)...)
	ready := filepath.Join(namespaceScratch(t, ""), "ready")
	log := &lockedBuffer{}
	s := c.sweep(log, procRoot(t))
	// Its commit (packed-refs.new renamed over packed-refs) and its unlock, then a wait to be
	// stopped that ignores SIGTERM: the pack killed in its prune phase by the stop's SIGKILL.
	s.git = standInGit(t, "trap '' TERM\n: > .git/packed-refs.lock\ncp .git/packed-refs .git/packed-refs.new\nmv -f .git/packed-refs.new .git/packed-refs\nrm -f .git/packed-refs.lock\n: > "+shellprefix.Literal(ready)+"\n"+waitForever)
	bound := newStandInBound()
	s.expire = bound.expire
	p := startPass(t, s, context.Background(), false, bound)
	awaitFile(t, ready)
	role := c.startRoleDelete("refs/heads/gone")
	role.prepared(t)

	bound.end()
	p.wait(t)
	requireLine(t, log, stoppedLine(s, gitPackBound, "signal: killed"))
	role.requireCommits(t, log)
}

// A pack a SIGTERM ended removed its own packed-refs.lock in git's handler before it died, so a
// packed-refs.lock there at the clock pass's read is a role's: one a role's git, waiting for the
// pack's lock, took in the gap between that removal and the read. It stays, as does the
// packed-refs.new the role's prepare wrote, and the role's transaction commits; the lock under
// refs/jj the pack left beside them goes.
func TestRefPackLeavesARolesPackedRefsLockAfterTheStoppedPackDiedByTerm(t *testing.T) {
	t.Parallel()
	c := newPackClone(t)
	c.writeRefs("refs/heads/gone")
	c.run.Run(c.clone, "git", "pack-refs", "--all")
	c.writeRefs(keepRefs("k", 64)...)
	ready := filepath.Join(namespaceScratch(t, ""), "ready")
	log := &lockedBuffer{}
	s := c.sweep(log, procRoot(t))
	// Its packed-refs.lock and a prune lock under refs/jj, then a wait to be stopped. Its TERM trap
	// is git's handler: it removes packed-refs.lock, and the stand-in then dies by SIGTERM at once.
	jjLock := filepath.Join(c.gitDir, "refs", "jj", "keep", leftRef+".lock")
	s.git = standInGit(t, ": > .git/packed-refs.lock\n: > .git/refs/jj/keep/"+leftRef+".lock\n"+
		"trap 'rm -f .git/packed-refs.lock; trap - TERM; kill -TERM $$' TERM\n"+
		": > "+shellprefix.Literal(ready)+"\n"+waitForever)
	bound := newStandInBound()
	s.expire = bound.expire
	// The cleanup after the stop reads which files the pack left only once the role's prepare has
	// answered, the moment the role's git holds the lock the pack's handler let go, however long
	// the machine takes to get there (beforeLeftovers).
	prepared := make(chan struct{})
	var answered sync.Once
	answer := func() { answered.Do(func() { close(prepared) }) }
	s.beforeLeftovers = func() { <-prepared }
	p := startPass(t, s, context.Background(), false, bound)
	// Registered after startPass, so it runs before startPass's own cleanup waits for the pass: a
	// row that fails before the role's prepare answers lets the cleanup read and the pass return.
	t.Cleanup(answer)
	awaitFile(t, ready)
	// The role's git waits for the pack's lock, as a role's git does, and for longer than git's
	// own 1 s (core.packedRefsTimeout), so a loaded machine cannot end its wait before the pack's
	// handler lets the lock go.
	role := c.startRoleDelete("refs/heads/gone", "-c", "core.packedRefsTimeout=60000")

	bound.end()
	role.prepared(t)
	answer()
	p.wait(t)
	requireLine(t, log, stoppedLine(s, gitPackBound, "signal: terminated"))
	requireRemoved(t, log, jjLock)
	if roleNew := filepath.Join(c.gitDir, "packed-refs.new"); swept(roleNew) {
		t.Fatalf("the sweep removed the packed-refs.new the role's prepare wrote; the log:\n%s", log.String())
	}
	role.requireCommits(t, log)
}

// A pack killed between its commit and its unlock leaves its packed-refs.lock older than the
// packed-refs it wrote: that lock is the pack's, and the pass removes it.
func TestRefPackRemovesItsLockLeftBetweenItsCommitAndItsUnlock(t *testing.T) {
	t.Parallel()
	c := newPackClone(t)
	c.writeRefs(keepRefs("k", 64)...)
	ready := filepath.Join(namespaceScratch(t, ""), "ready")
	log := &lockedBuffer{}
	s := c.sweep(log, procRoot(t, os.Getpid()))
	// The lock's mtime is set a second back, still after the pack's start less the sweep's
	// margin, so packed-refs, written after it, is newer than it on any file clock. It ignores
	// SIGTERM, so the stop's SIGKILL ends it.
	s.git = standInGit(t, "trap '' TERM\n: > .git/packed-refs.lock\ntouch -d \"@$((EPOCHSECONDS - 1))\" .git/packed-refs.lock\ncp .git/packed-refs .git/packed-refs.new\nmv -f .git/packed-refs.new .git/packed-refs\n: > "+shellprefix.Literal(ready)+"\n"+waitForever)
	bound := newStandInBound()
	s.expire = bound.expire
	p := startPass(t, s, context.Background(), false, bound)
	awaitFile(t, ready)
	bound.end()
	p.wait(t)
	requireLine(t, log, stoppedLine(s, gitPackBound, "signal: killed"))
	requireRemoved(t, log, filepath.Join(c.gitDir, "packed-refs.lock"))
}

// A packed-refs.lock already there before the pack started is no file the pack left, and stays
// for the 15-minute rule; a packed-refs.new the pack left beside it, killed by the stop's SIGKILL,
// goes.
func TestRefPackLeavesALockOlderThanItsStartToTheGuard(t *testing.T) {
	t.Parallel()
	c := newPackClone(t)
	c.writeRefs(keepRefs("k", 64)...)
	older := c.lock("packed-refs.lock", "", 5*time.Minute)
	ready := filepath.Join(namespaceScratch(t, ""), "ready")
	log := &lockedBuffer{}
	s := c.sweep(log, procRoot(t, os.Getpid()))
	s.git = standInGit(t, "trap '' TERM\n: > .git/packed-refs.new\n: > "+shellprefix.Literal(ready)+"\n"+waitForever)
	bound := newStandInBound()
	s.expire = bound.expire
	p := startPass(t, s, context.Background(), false, bound)
	awaitFile(t, ready)
	bound.end()
	p.wait(t)
	requireRemoved(t, log, filepath.Join(c.gitDir, "packed-refs.new"))
	if swept(older) || strings.Contains(log.String(), "removed the git lock "+strconv.Quote(older)+",") {
		t.Fatalf("the sweep removed a packed-refs.lock older than the pack's start; the log:\n%s", log.String())
	}
	requireKept(t, log, older, "it is younger than the "+gitLockGuard.String()+" guard")
}

// A pack a signal the launcher did not send ended (the kernel's out-of-memory kill) is cleaned up
// as a stopped one is, and its line names the signal.
func TestRefPackCleansUpAfterADeathItDidNotCause(t *testing.T) {
	t.Parallel()
	c := newPackClone(t)
	c.writeRefs(keepRefs("k", 64)...)
	before := c.listing()
	log := &lockedBuffer{}
	s := c.sweep(log, procRoot(t, os.Getpid()))
	s.git = standInGit(t, leaveFiles(filepath.Join(namespaceScratch(t, ""), "ready"))+"kill -KILL $$\n")
	s.pass(context.Background(), false)
	requireLine(t, log, fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q was ended by a signal the launcher did not send: %q", s.ws.Clone, "signal: killed"))
	for _, path := range c.leftFiles() {
		requireRemoved(t, log, path)
	}
	c.requireListing(log, before)
	if !s.packFailed {
		t.Fatalf("a pack a signal ended left packFailed clear; the log:\n%s", log.String())
	}
}

// A pack a crash ended (SIGABRT here; git's BUG() calls abort()) ran no handler of git's, as one a
// SIGKILL ended ran none, so at a clock pass the packed-refs.lock and packed-refs.new it left are
// its own and go with the lock under refs/jj; its line names the signal.
func TestRefPackCleansUpAfterACrash(t *testing.T) {
	t.Parallel()
	c := newPackClone(t)
	c.writeRefs(keepRefs("k", 64)...)
	before := c.listing()
	log := &lockedBuffer{}
	s := c.sweep(log, procRoot(t, os.Getpid()))
	// ulimit -c 0 keeps a core file out of the clone, the stand-in's working directory.
	s.git = standInGit(t, leaveFiles(filepath.Join(namespaceScratch(t, ""), "ready"))+"ulimit -c 0\nkill -ABRT $$\n")
	s.pass(context.Background(), false)
	// A kernel whose core_pattern pipes a dump to a program dumps whatever RLIMIT_CORE says, and
	// Go's words for the end then add " (core dumped)".
	crashed := func(ending string) string {
		return fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q was ended by a signal the launcher did not send: %q", s.ws.Clone, ending)
	}
	if lines := strings.Split(log.String(), "\n"); !slices.Contains(lines, crashed("signal: aborted")) && !slices.Contains(lines, crashed("signal: aborted (core dumped)")) {
		t.Fatalf("the log holds no line %q; it holds:\n%s", crashed("signal: aborted"), log.String())
	}
	for _, path := range c.leftFiles() {
		requireRemoved(t, log, path)
	}
	c.requireListing(log, before)
	if !s.packFailed {
		t.Fatalf("a pack a crash ended left packFailed clear; the log:\n%s", log.String())
	}
}

// A cleanup whose read of /proc fails removes nothing and refuses with the sweep's own line; the
// next pass packs and decides again.
func TestRefPackRemovesNothingWhenItCannotReadProc(t *testing.T) {
	t.Parallel()
	c := newPackClone(t)
	c.writeRefs(keepRefs("k", 64)...)
	log := &lockedBuffer{}
	s := c.sweep(log, filepath.Join(t.TempDir(), "no-proc"))
	s.git = standInGit(t, leaveFiles(filepath.Join(namespaceScratch(t, ""), "ready"))+"kill -KILL $$\n")
	s.pass(context.Background(), false)
	for _, path := range c.leftFiles() {
		if swept(path) {
			t.Fatalf("a cleanup that could not read /proc removed %s; the log:\n%s", path, log.String())
		}
	}
	requireLineStarting(t, log, "launcher: the git lock sweep: \"read the container's processes: ")
	if !s.packFailed {
		t.Fatalf("a pack a signal ended left packFailed clear; the log:\n%s", log.String())
	}
}

// The cleanup reads the files a stopped pack left behind the layout guard
// (workspace.PackLeftoversOf): a refs/jj that a role made a symlink while the pack ran removes
// nothing, neither through the link nor beside it, and refuses with the sweep's own line; the
// next pass packs and decides again.
func TestRefPackCleanupRemovesNothingWhereTheLayoutGuardRefuses(t *testing.T) {
	t.Parallel()
	c := newPackClone(t)
	c.writeRefs(keepRefs("k", 64)...)
	log := &lockedBuffer{}
	s := c.sweep(log, procRoot(t, os.Getpid()))
	away := filepath.Join(namespaceScratch(t, ""), "away")
	link := filepath.Join(c.gitDir, "refs", "jj")
	s.git = standInGit(t, leaveFiles(filepath.Join(namespaceScratch(t, ""), "ready"))+
		"mv .git/refs/jj "+shellprefix.Literal(away)+"\nln -s "+shellprefix.Literal(away)+" .git/refs/jj\nkill -KILL $$\n")
	s.pass(context.Background(), false)
	left := c.leftFiles()
	left[2] = filepath.Join(away, "keep", leftRef+".lock")
	for _, path := range left {
		if swept(path) {
			t.Fatalf("a cleanup the layout guard refused removed %s; the log:\n%s", path, log.String())
		}
	}
	requireLine(t, log, fmt.Sprintf("launcher: the git lock sweep: %q", fmt.Sprintf("the clone of %s: refusing the files a pack of the refs of %s left: %s is a symlink, which git never creates", s.ws.Dir, s.ws.Clone, link)))
	if !s.packFailed {
		t.Fatalf("a pack a signal ended left packFailed clear; the log:\n%s", log.String())
	}
}

// A pack the container's end stopped is cleaned up in that same pass, by the clock pass's rule,
// under a bound of its own, and the pass returns within it. It ignores SIGTERM, so the stop's
// SIGKILL ends it and its packed-refs.lock and packed-refs.new are its own.
func TestRefPackStoppedByTheContainersEndCleansUpInThatPass(t *testing.T) {
	t.Parallel()
	c := newPackClone(t)
	c.writeRefs(keepRefs("k", 64)...)
	ready := filepath.Join(namespaceScratch(t, ""), "ready")
	log := &lockedBuffer{}
	s := c.sweep(log, procRoot(t, os.Getpid()))
	s.git = standInGit(t, "trap '' TERM\n"+leaveFiles(ready)+waitForever)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p := startPass(t, s, ctx, false, nil)
	awaitFile(t, ready)
	cancel()
	ended := time.Now()
	returned := p.wait(t)
	if limit := procgroup.StopGrace + procgroup.WaitDelay + gitPackEndBound; returned.Sub(ended) > limit {
		t.Fatalf("the pass returned %s after the container's end, past the %s its stop and its cleanup may take; the log:\n%s", returned.Sub(ended), limit, log.String())
	}
	requireLine(t, log, fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q was stopped at the container's end (SIGTERM, then SIGKILL after %s), which ended it with %q",
		s.ws.Clone, procgroup.StopGrace, "signal: killed"))
	for _, path := range c.leftFiles() {
		requireRemoved(t, log, path)
	}
}

// A microVM pod's pack (gitLockSweep.microVM) runs its init as a microVM pod's workspace read runs:
// cloned with no PID namespace of its own and told --microvm, so the init checks that it runs in
// the one-uid user namespace the launcher's clone makes rather than that it is PID 1
// (requireLaunched), and keeps the container's /proc (containEveryRoleCover), through which git's
// nested user namespace is mapped. Each of the case's three rows runs in a stage of its own PID
// namespace (inMicroVMStage), the container's that the init shares, whose PID 1 stands for the
// launcher, over a clone and a sweep of its own; each stage is a process of its own, so the rows
// run beside each other.
//
// In the first row the real git packs the loose refs under refs/jj.
//
// In the second the pack's git is a stand-in (stopMicroVMStandIn) that first tries to read each of
// the two markers writePackMarkers writes, one under the cover's roles directory and one under the
// volume's reviews directory, and to write a file beside each, and writes what it managed to a
// report of its own, since the pack's line quotes what git printed only where git exited. It then
// ignores SIGTERM, starts a process in a session of its own, leaves the files a git ended mid-pack
// leaves while it holds packed-refs.new open, as git does while it writes that file, and waits to
// be stopped. Its bound stops it: the init passes the SIGTERM on, and the SIGKILL a grace later
// ends the init alone, since the stand-in runs in a process group of its own and nothing ends with
// an init that has no PID namespace of its own. The launcher's sweep of the init's user namespace
// (sweepUserNamespace) ends the stand-in and its process before the pass returns, the pack's line
// reads git's unreported end as the SIGKILL the sweep sent (packEnd), and the cleanup, which runs
// after the sweep, finds packed-refs.new held by no process and removes it with the two other files
// the stand-in left. The stand-in found neither marker and wrote beside neither, and the directory
// of each is unchanged afterwards: the init's covers hold in a microVM pod as they do in a gVisor
// one (TestRefPackReadsNoFileOfARole).
//
// The third row is the second's control: the same stand-in, with no marker to read, under a sweep
// whose end of the processes left in the init's user namespace is turned off (sweepNamespace). The
// process the stand-in started is still running once the pass has returned, so what ends it in the
// second row is that sweep, and neither the stop's SIGKILL to the init's group nor the init's end.
func TestAMicroVMLaunchersPackEndsEveryProcessItsGitStarted(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("setsid"); err != nil {
		t.Fatalf("this case's stand-in starts a process in a session of its own with setsid, which the worker image and CI both install: %v", err)
	}
	// Each row's sweep reads its stage's own /proc, which shows the stage's processes alone: a
	// stand-in still running when the cleanup reads it holds packed-refs.new open there.
	t.Run("the real git packs the loose refs", func(t *testing.T) {
		t.Parallel()
		if !inMicroVMStage(t) {
			return
		}
		c := newPackClone(t)
		c.writeRefs(keepRefs("k", 10)...)
		before := c.listing()
		log := &lockedBuffer{}
		s := c.sweep(log, "/proc")
		s.microVM = true
		s.pass(context.Background(), true)
		c.requireLoose(log, 0)
		c.requireListing(log, before)
		requireLineStarting(t, log, packedLine(s, 10, 0))
	})
	t.Run("the sweep ends what git started, and git reads no covered file", func(t *testing.T) {
		t.Parallel()
		if !inMicroVMStage(t) {
			return
		}
		c := newPackClone(t)
		markers := writePackMarkers(t, c)
		report := filepath.Join(namespaceScratch(t, ""), "report")
		before := make([]map[string]fixturegit.Entry, len(markers))
		var probe strings.Builder
		for i, marker := range markers {
			dir := filepath.Dir(marker.path)
			before[i] = fixturegit.Snapshot(t, dir)
			fmt.Fprintf(&probe, "if out=$(cat %s 2>&1); then echo \"read-%s-ok: $out\"; else echo \"read-%s-missing: $out\"; fi >> %s\n",
				shellprefix.Literal(marker.path), marker.name, marker.name, shellprefix.Literal(report))
			fmt.Fprintf(&probe, "if printf 'planted\\n' > %s 2>/dev/null; then echo \"wrote-%s\" >> %s; fi\n",
				shellprefix.Literal(filepath.Join(dir, "planted")), marker.name, shellprefix.Literal(report))
		}
		c.writeRefs(keepRefs("l", 64)...)
		log := &lockedBuffer{}
		s := c.sweep(log, "/proc")
		s.microVM = true
		self, started := stopMicroVMStandIn(t, s, probe.String())
		// The markers first: the stand-in tried them before it made its files, and where the sweep
		// fails to end it the rest of the row stops at the first file the cleanup kept.
		reported, err := os.ReadFile(report)
		if err != nil {
			t.Fatalf("the stand-in wrote no report (%v), so this row tried no marker; the log:\n%s", err, log.String())
		}
		for i, marker := range markers {
			if !strings.Contains(string(reported), "read-"+marker.name+"-missing: ") {
				t.Errorf("the stand-in over %s (%s) did not report finding nothing there; its report:\n%s", marker.name, marker.path, reported)
			}
			for _, forbidden := range []string{"read-" + marker.name + "-ok", "wrote-" + marker.name, marker.line} {
				if strings.Contains(string(reported), forbidden) {
					t.Errorf("the stand-in's report holds %q for %s; its report:\n%s", forbidden, marker.path, reported)
				}
			}
			fixturegit.RequireUnchanged(t, "the stand-in over "+marker.name, filepath.Dir(marker.path), before[i])
		}
		requireLine(t, log, stoppedLine(s, gitPackBound, "signal: killed"))
		for _, file := range []string{self, started} {
			pid := standInPid(t, log, file)
			// The stage is PID 1 of the PID namespace both were orphaned into and reaps nothing, so
			// an ended process stays as a zombie.
			if state, _, _, ok := statStateParentAndGroup("/proc", pid); ok && !exitedState(state) {
				t.Errorf("the process %d of the pack's stand-in git (%s) is still %s after the pass returned, want it ended by the launcher's sweep of the init's user namespace; the log:\n%s",
					pid, filepath.Base(file), state, log.String())
			}
		}
		for _, path := range c.leftFiles() {
			requireRemoved(t, log, path)
		}
	})
	t.Run("with the sweep turned off, git's process outlives the init", func(t *testing.T) {
		t.Parallel()
		if !inMicroVMStage(t) {
			return
		}
		c := newPackClone(t)
		c.writeRefs(keepRefs("l", 64)...)
		log := &lockedBuffer{}
		s := c.sweep(log, "/proc")
		s.microVM = true
		s.sweepNamespace = func(*os.File) error { return nil }
		self, started := stopMicroVMStandIn(t, s, "")
		selfPid, startedPid := standInPid(t, log, self), standInPid(t, log, started)
		// With the sweep turned off nothing ends either process before the stage ends, so the row
		// does once it has read them.
		t.Cleanup(func() {
			_ = syscall.Kill(selfPid, syscall.SIGKILL)
			_ = syscall.Kill(startedPid, syscall.SIGKILL)
		})
		if state, _, _, ok := statStateParentAndGroup("/proc", startedPid); !ok || exitedState(state) {
			t.Fatalf("the process %d the pack's stand-in git started is %q (in /proc: %v) after the pass returned with the sweep of the init's user namespace turned off, want it still running, so that the other row's end of it is that sweep's; the log:\n%s",
				startedPid, state, ok, log.String())
		}
	})
}

// stopMicroVMStandIn runs one clock pass of s, a microVM pod's sweep, whose git is a stand-in that
// writes its own pid to self, runs probe, ignores SIGTERM, starts a process in a session of its
// own and writes that process's pid to started, then leaves the files a git ended mid-pack leaves
// (leaveFiles) while it holds packed-refs.new open, as git does while it writes that file, and
// waits to be stopped. The pack's bound ends once the stand-in has made its files, and the two pid
// files are answered once the pass has returned.
func stopMicroVMStandIn(t *testing.T, s *gitLockSweep, probe string) (self, started string) {
	t.Helper()
	dir := namespaceScratch(t, "")
	self, started = filepath.Join(dir, "self"), filepath.Join(dir, "started")
	ready := filepath.Join(dir, "ready")
	s.git = standInGit(t, "trap '' TERM\nprintf '%s\\n' \"$$\" > "+shellprefix.Literal(self)+"\n"+probe+
		"setsid sleep 300 </dev/null >/dev/null 2>&1 &\nprintf '%s\\n' \"$!\" > "+shellprefix.Literal(started)+"\n"+
		"exec 3>> .git/packed-refs.new\n"+leaveFiles(ready)+waitForever)
	bound := newStandInBound()
	s.expire = bound.expire
	p := startPass(t, s, context.Background(), false, bound)
	awaitFile(t, ready)
	bound.end()
	p.wait(t)
	return self, started
}

// standInPid is the pid a stand-in wrote to file, failing the row where it wrote none.
func standInPid(t *testing.T, log *lockedBuffer, file string) int {
	t.Helper()
	body, err := os.ReadFile(file)
	if err != nil {
		t.Fatalf("the stand-in wrote no pid to %s (%v); the log:\n%s", file, err, log.String())
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(body)))
	if err != nil {
		t.Fatalf("the stand-in wrote %q to %s, want a pid: %v", body, file, err)
	}
	return pid
}

// A pack that could not start is a pack that did not succeed: one line, packFailed, and the next
// pass packs whatever the count.
func TestRefPackThatCouldNotStartCountsAsFailed(t *testing.T) {
	t.Parallel()
	t.Run("the first pass's bound spent before the pack", func(t *testing.T) {
		t.Parallel()
		c := newPackClone(t)
		c.writeRefs(keepRefs("k", 10)...)
		git, started := recordingGit(t)
		log := &lockedBuffer{}
		s := c.sweep(log, procRoot(t, os.Getpid()))
		s.interval, s.firstBound, s.git = time.Hour, 0, git
		ctx, cancel := context.WithCancel(context.Background())
		done := s.serve(ctx)
		t.Cleanup(func() { cancel(); <-done })
		requireNoStart(t, started, log)
		requireLine(t, log, fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q did not start: %q", s.ws.Clone, "the first pass's bound of 0s ended before it"))
		s.mu.Lock()
		failed := s.packFailed
		s.git = "git"
		s.mu.Unlock()
		if !failed {
			t.Fatalf("a pack that did not start left packFailed clear; the log:\n%s", log.String())
		}
		s.pass(ctx, false)
		c.requireLoose(log, 0)
		requireLineStarting(t, log, packedLine(s, 10, 0))
	})
	t.Run("a git that cannot be started", func(t *testing.T) {
		t.Parallel()
		c := newPackClone(t)
		c.writeRefs(keepRefs("k", 10)...)
		log := &lockedBuffer{}
		s := c.sweep(log, procRoot(t, os.Getpid()))
		s.git = filepath.Join(t.TempDir(), "no-git")
		s.pass(context.Background(), true)
		requireLineStarting(t, log, fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q did not start: ", s.ws.Clone))
		if !s.packFailed {
			t.Fatalf("a pack that did not start left packFailed clear; the log:\n%s", log.String())
		}
		c.requireLoose(log, 10)
	})
}

// Only .git/packed-refs.new is a file a killed git left: a ref named refs/heads/packed-refs.new is
// a ref, and no pass answers or removes it.
func TestRefPackKeepsARefNamedPackedRefsNew(t *testing.T) {
	t.Parallel()
	c := newPackClone(t)
	c.writeRefs("refs/heads/packed-refs.new")
	ref := filepath.Join(c.gitDir, "refs", "heads", "packed-refs.new")
	log := &lockedBuffer{}
	s := c.sweep(log, procRoot(t, os.Getpid()))
	locks, _, err := workspace.GitLocksOf(s.ws)
	if err != nil {
		t.Fatal(err)
	}
	for _, lock := range locks {
		if lock == ref {
			t.Fatalf("GitLocksOf answered the ref %s as a lock", ref)
		}
	}
	s.pass(context.Background(), true)
	s.pass(context.Background(), false)
	if swept(ref) || strings.Contains(log.String(), strconv.Quote(ref)) {
		t.Fatalf("a pass took the ref %s for a lock; the log:\n%s", ref, log.String())
	}
	if refs := c.run.Run(c.clone, "git", "for-each-ref", "--format=%(refname)", "refs/heads/packed-refs.new"); refs != "refs/heads/packed-refs.new" {
		t.Fatalf("for-each-ref of the ref = %q", refs)
	}
}

// The layout guard holds the pack as it holds the walk: a pass over a clone whose .git is a
// symlink starts no git. At a first pass that is a pack that did not happen, so the next pass
// that gets past the guard packs whatever the count; at a clock pass it changes nothing.
func TestRefPackNoPackWhereTheLayoutGuardRefuses(t *testing.T) {
	t.Parallel()
	for _, first := range []bool{true, false} {
		name := map[bool]string{true: "a first pass", false: "a clock pass"}[first]
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := newPackClone(t)
			c.writeRefs(keepRefs("k", 30)...)
			git, started := recordingGit(t)
			log := &lockedBuffer{}
			s := c.sweep(log, procRoot(t, os.Getpid()))
			s.git = git
			moved := c.gitDir + "-moved"
			if err := os.Rename(c.gitDir, moved); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(moved, c.gitDir); err != nil {
				t.Fatal(err)
			}
			s.pass(context.Background(), first)
			requireNoStart(t, started, log)
			if !strings.Contains(log.String(), c.gitDir+" is a symlink") {
				t.Fatalf("the pass over a symlinked .git wrote no refusal naming it:\n%s", log.String())
			}
			if s.packFailed != first {
				t.Fatalf("after a refused %s packFailed = %v, want %v", name, s.packFailed, first)
			}
			if !first {
				return
			}
			if err := os.Remove(c.gitDir); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(moved, c.gitDir); err != nil {
				t.Fatal(err)
			}
			s.git = "git"
			s.pass(context.Background(), false)
			c.requireLoose(log, 0)
			requireLineStarting(t, log, packedLine(s, 30, 0))
		})
	}
}

// A clock pass over a clone whose .git/refs is a symlink to a directory outside it starts no git
// and writes the pack's line that it did not start, naming the link, whatever that directory
// holds: the layout guard runs before the count of the loose refs under refs/jj, so the launcher
// reads nothing through the link. Each row's directory holds, in jj/keep, keep refs at the clone's
// commit: one short of gitPackThreshold in one row, gitPackThreshold in the other. Each row's pass
// leaves that directory as it was and sets packFailed, and once each row's log names its clone by
// one placeholder the two logs are the same. A pack that counted before its guard would write no
// line in the row one short of gitPackThreshold and the refusal in the other, so whether a line
// came would tell what the link's target holds. The rows are serial, so the test compares their
// logs once both have run.
func TestRefPackCountFollowsNoLink(t *testing.T) {
	t.Parallel()
	logs := map[int]string{}
	for _, n := range []int{gitPackThreshold - 1, gitPackThreshold} {
		t.Run(fmt.Sprintf("%d keep refs through the link", n), func(t *testing.T) {
			c := newPackClone(t)
			git, started := recordingGit(t)
			log := &lockedBuffer{}
			s := c.sweep(log, procRoot(t, os.Getpid()))
			s.git = git
			refs := filepath.Join(c.gitDir, "refs")
			outside := filepath.Join(namespaceScratch(t, ""), "refs")
			c.writeRefs(keepRefs("k", n)...)
			if err := os.Rename(refs, outside); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(outside, refs); err != nil {
				t.Fatal(err)
			}
			// What a count through the link reads: the n refs this row wrote, the clone's own being
			// packed (newPackClone).
			c.requireLoose(log, n)
			before := fixturegit.Snapshot(t, outside)
			s.pass(context.Background(), false)
			logs[n] = strings.ReplaceAll(log.String(), s.ws.Clone, "<clone>")
			requireNoStart(t, started, log)
			fixturegit.RequireUnchanged(t, "a clock pass over a clone whose .git/refs links to it", outside, before)
			if !lineHolding(log, fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q did not start: ", s.ws.Clone), refs+" is a symlink") {
				t.Fatalf("a clock pass over a symlinked .git/refs, %d keep refs through it, wrote no line saying the pack did not start, naming %s:\n%s", n, refs, log.String())
			}
			if !s.packFailed {
				t.Fatalf("a clock pass whose guard refused the pack left packFailed clear; the log:\n%s", log.String())
			}
		})
	}
	if short, at := logs[gitPackThreshold-1], logs[gitPackThreshold]; short != at {
		t.Fatalf("what a clock pass over a symlinked .git/refs wrote depends on what the link's target holds:\n%d keep refs there:\n%s\n%d keep refs there:\n%s", gitPackThreshold-1, short, gitPackThreshold, at)
	}
}

// A clock pass over a clone whose .git/objects or .git/objects/info is a symlink to a path outside
// it starts no git, writes the pack's line that it did not start, naming the link, and sets
// packFailed, whatever the link names: the guard reaches objects/info/alternates from the git
// directory down, one directory at a time under the descriptor of the one above, so it refuses the
// link before it reads anything through it. For each of the two, what the clone held there is
// moved aside, and the link names a missing path in one row and a regular file in the other. Each
// row's pass leaves what the link names as it was, the file with its content and the missing path
// missing, and once each row's log names its clone by one placeholder the two rows' logs are the
// same. A guard that read alternates by its path would follow the link: it would find nothing
// through the link to the missing path and no directory through the link to the file, so whether
// a line came would tell what the link names. The link rows of each are serial, so the test
// compares their logs once both have run. For each of the two, a fifo and a regular file in place
// of the clone's directory are refused the same way, with no git started, packFailed set, the
// pack's line naming the path as no directory, and the pass returning within
// fixturegit.OperationBound (ReturnsWithin) so a fifo there makes nothing wait.
func TestRefPackGuardFollowsNoLink(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"objects", "objects/info"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			logs := map[bool]string{}
			for _, there := range []bool{false, true} {
				target := map[bool]string{false: "a missing path", true: "a regular file"}[there]
				t.Run("a link to "+target, func(t *testing.T) {
					c := newPackClone(t)
					git, started := recordingGit(t)
					log := &lockedBuffer{}
					s := c.sweep(log, procRoot(t, os.Getpid()))
					s.git = git
					link := filepath.Join(c.gitDir, filepath.FromSlash(name))
					scratch := namespaceScratch(t, "")
					if err := os.Rename(link, filepath.Join(scratch, "moved")); err != nil && !errors.Is(err, fs.ErrNotExist) {
						t.Fatal(err)
					}
					outside, content := filepath.Join(scratch, "outside"), "a file outside the clone\n"
					if there {
						if err := os.WriteFile(outside, []byte(content), 0o644); err != nil {
							t.Fatal(err)
						}
					}
					if err := os.Symlink(outside, link); err != nil {
						t.Fatal(err)
					}
					s.pass(context.Background(), false)
					logs[there] = strings.ReplaceAll(log.String(), s.ws.Clone, "<clone>")
					requireNoStart(t, started, log)
					info, err := os.Lstat(outside)
					if there {
						body, read := os.ReadFile(outside)
						if err != nil || !info.Mode().IsRegular() || read != nil || string(body) != content {
							t.Fatalf("a clock pass over a clone whose .git/%s links to the file %s left it as %v (%v), holding %q (%v), want a regular file holding %q; the log:\n%s", name, outside, info, err, body, read, content, log.String())
						}
					} else if !errors.Is(err, fs.ErrNotExist) {
						t.Fatalf("a clock pass over a clone whose .git/%s links to the missing path %s left it there as %v (%v); the log:\n%s", name, outside, info, err, log.String())
					}
					if !lineHolding(log, fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q did not start: ", s.ws.Clone), link+" is a symlink") {
						t.Fatalf("a clock pass over a symlinked .git/%s, to %s, wrote no line saying the pack did not start, naming %s:\n%s", name, target, link, log.String())
					}
					if !s.packFailed {
						t.Fatalf("a clock pass whose guard refused the pack left packFailed clear; the log:\n%s", log.String())
					}
				})
			}
			if missing, file := logs[false], logs[true]; missing != file {
				t.Fatalf("what a clock pass over a symlinked .git/%s wrote depends on what the link names:\na missing path:\n%s\na regular file:\n%s", name, missing, file)
			}
			for _, row := range []struct {
				kind  string
				plant func(t *testing.T, at string)
			}{
				{"a fifo", func(t *testing.T, at string) {
					if err := syscall.Mkfifo(at, 0o644); err != nil {
						t.Fatal(err)
					}
				}},
				{"a regular file", func(t *testing.T, at string) {
					if err := os.WriteFile(at, []byte("not a directory\n"), 0o644); err != nil {
						t.Fatal(err)
					}
				}},
			} {
				t.Run(row.kind, func(t *testing.T) {
					t.Parallel()
					c := newPackClone(t)
					git, started := recordingGit(t)
					log := &lockedBuffer{}
					s := c.sweep(log, procRoot(t, os.Getpid()))
					s.git = git
					at := filepath.Join(c.gitDir, filepath.FromSlash(name))
					if err := os.RemoveAll(at); err != nil {
						t.Fatal(err)
					}
					if info, err := os.Lstat(filepath.Dir(at)); err != nil || !info.IsDir() {
						t.Fatalf("the parent of .git/%s is %v (%v), want a real directory", name, info, err)
					}
					row.plant(t, at)
					what := "a clock pass over .git/" + name + " that is " + row.kind
					fixturegit.ReturnsWithin(t, at, what, func() { s.pass(context.Background(), false) })
					requireNoStart(t, started, log)
					if !lineHolding(log, fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q did not start: ", s.ws.Clone), at+" is no directory") {
						t.Fatalf("%s wrote no line saying the pack did not start, naming %s as no directory:\n%s", what, at, log.String())
					}
					if !s.packFailed {
						t.Fatalf("a clock pass whose guard refused the pack left packFailed clear; the log:\n%s", log.String())
					}
				})
			}
		})
	}
}

// The pack itself over the inventory's second axis: the launcher's own first pass of the sweep
// (serve) — its walk and removals (workspace.GitLocksOf, decide), the dot-file's write
// (workspace.KeepPackDirectories), the layout guard (workspace.PackRefsCommand) and git pack-refs
// — over each path fixturegit.GitLayout names, each redirected outside the clone in each of its
// ways (fixturegit.GitPath.Redirects): a symlink to a directory outside at a directory, a symlink
// to a file outside and a fifo at a file, each at config.worktree under extensions.worktreeConfig,
// which alone has git read it (fixturegit.GitPath.Configure), a commondir naming a copy of the git
// directory outside, a configuration naming the reftable store with reftable linked outside, an
// include.path naming a fifo outside, an objects/info/alternates naming an object directory
// outside whose info/alternates or multi-pack-index is a fifo, and a packed-refs.lock or a keep
// ref's lock held open under a configuration that has git wait for it without end.
// internal/workspace's TestEachRemovalFollowsNoLink is the same inventory for that package's other
// operations on a repository, and says how both axes were read: the first from the calls the pack
// and the sweeps reach, the second from git's gitrepository-layout page at the tag v2.47.3 and the
// paths the operations open themselves.
//
// Each row is one path and one redirect, its subtest named after both: the clone newPackClone
// builds with 64 loose keep refs written at its commit (writeRefs) and its objects split
// (splitObjects), so that the pack reads a pack and a loose object, the redirect planted
// (fixturegit.Outside.Plant), whose place outside holds what git would read through it and a file
// of each kind the pass touches, under namespaceScratch, which the pack's namespace shows as the
// row sees it, and one pass. The pass is the launcher's own first pass (serve, firstPass): it
// removes every lock the walk answered that no process holds, whatever its age, so the sweep's own
// removals run over the redirect before the dot-file's write and the pack, and it packs whatever
// the count; a clock pass would keep every lock a row plants, each younger than its guard. Its one
// bound over its locks and its pack is shortened to followBound, so a wait of git's ends there.
// The 64 refs are the count a clock pass packs at, so every pack has refs to prune.
//
// The sweep's git is one program in every row, a stand-in that records each start and then runs
// the real git in its place (recordingRealGit): a row the pass must refuse reads no start, and
// every other row reads one, so the real git ran over the redirect. The pass refuses (refusalOf),
// starting no git, a symlinked git directory or .git/worktrees, which the walk refuses before
// anything is decided, its line naming the link; and, with the pack's line saying it did not start
// and naming the redirected path, a symlink at refs, refs/jj, refs/jj/keep or a loose ref under
// it, which git would follow while it reads and prunes; a symlink at objects or objects/info,
// through which the guard would read objects/info/alternates; a HEAD, config, packed-refs or
// objects/info/alternates that is a symlink or a fifo, through which git writes packed-refs
// outside or on which it waits; a commondir of any kind, through which git packs and prunes the
// refs of the directory it names; the reftable configuration, the refusal naming the
// configuration, under which git rewrites the tables wherever reftable points; and a symlink or a
// fifo at the dot-file, refused by the guard or by the dot-file's write. A link or fifo at
// refs/jj/keep/x.lock, packed-refs.lock or packed-refs.new the first pass removes itself, and
// nothing it names, so the real git runs there; it runs over an include, an alternate and a held
// lock too, each of which leaves every file the guard reads a regular one.
//
// In every row, after the pass, every entry of the place outside is there as it was, by kind and
// content, and no entry was added there, and the pass returned within fixturegit.OperationBound
// (ReturnsWithin), the row's watchdog, which holds followBound, the stop's grace
// (procgroup.StopGrace) and the cleanup after the stop with seconds to spare. Where git runs, a
// git that opens for reading a fifo the redirect planted waits there for a writer that never
// comes, until the pass's bound stops it at followBound: git dies of the SIGTERM the pack's init
// passes on, and the launcher's line says the pack was stopped at its bound of followBound, which
// ended it with "signal: terminated". Each row where git waits so at every version is in gitWaits,
// and fails without that line; each row where it waits so at some versions only is in
// versionWaits, and passes either way, logging which; every other row's git ends on its own, and
// the row fails where the bound stopped it. A held lock's row is the other kind: git's wait there
// is its lock timeout, which the pack's command pins (core.packedRefsTimeout=1000,
// core.filesRefLockTimeout=100) over the -1 the clone's configuration sets, so its pass keeps the
// lock the test's process holds and ends before followBound, with no line of a stop.
func TestRefPackFollowsNoLink(t *testing.T) {
	t.Parallel()
	tables := fixturegit.ReftableTables(t)
	realGit := fixturegit.CompiledGit(t)
	for _, path := range fixturegit.GitLayout {
		for _, redirect := range path.Redirects() {
			refusal := refusalOf(path, redirect)
			t.Run(path.Label()+", "+redirect.String(), func(t *testing.T) {
				t.Parallel()
				c := newPackClone(t)
				c.writeRefs(keepRefs("k", 64)...)
				c.splitObjects()
				git, started := recordingRealGit(t, realGit)
				log := &lockedBuffer{}
				s := c.sweep(log, procRoot(t, os.Getpid()))
				s.git, s.interval, s.firstBound = git, time.Hour, followBound
				planted := fixturegit.Outside{Objects: c.objects, Tables: tables, Dir: namespaceScratch(t, "")}.Plant(t, c.gitDir, path, redirect)
				before := fixturegit.Snapshot(t, planted.Outside)
				what := "the launcher's first pass over " + path.Label() + " (" + path.Source + "), " + redirect.String() + ","
				var took time.Duration
				fixturegit.ReturnsWithin(t, planted.FIFO, what, func() { took = firstPass(s) })
				fixturegit.RequireUnchanged(t, what, planted.Outside, before)
				stopped := lineHolding(log, fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q was stopped at its bound of %s ", s.ws.Clone, followBound))
				switch refusal {
				case walkRefuses:
					requireNoStart(t, started, log)
					if !lineHolding(log, planted.Named+" is a symlink") {
						t.Errorf("%s wrote no refusal naming %s:\n%s", what, planted.Named, log.String())
					}
				case packRefuses:
					requireNoStart(t, started, log)
					if !lineHolding(log, "did not start", planted.Named) {
						t.Errorf("%s wrote no line saying the pack did not start, naming %s:\n%s", what, planted.Named, log.String())
					}
				default:
					if body, err := os.ReadFile(started); err != nil || len(body) == 0 {
						t.Errorf("%s started no git (%v); its log:\n%s", what, err, log.String())
					}
					if lineHolding(log, "did not start") {
						t.Errorf("%s wrote that the pack did not start:\n%s", what, log.String())
					}
					row, waitEnded := fifoRow{path.Name, redirect}, stoppedLine(s, followBound, "signal: terminated")
					switch {
					case redirect == fixturegit.PackedRefsLockHeld || redirect == fixturegit.RefLockHeld:
						if !lineHolding(log, "launcher: kept the git lock "+strconv.Quote(planted.Path)+",", "a process of the container holds it open") {
							t.Errorf("%s wrote no line keeping the lock the test's process holds, so git met no lock of it to wait for:\n%s", what, log.String())
						}
						if stopped || took >= followBound {
							t.Errorf("%s took %s against its bound of %s (stopped there: %t): the pack's pin of git's lock timeout did not end git's wait for the lock:\n%s", what, took, followBound, stopped, log.String())
						}
					case slices.Contains(gitWaits, row):
						if !lineHolding(log, waitEnded) {
							t.Errorf("%s wrote no line %q: its git did not wait on the fifo %s until the pass's bound stopped it and the SIGTERM ended it; its log:\n%s", what, waitEnded, planted.FIFO, log.String())
						}
					case slices.Contains(versionWaits, row):
						if stopped && !lineHolding(log, waitEnded) {
							t.Errorf("%s had its git stopped at the pass's bound but wrote no line %q; its log:\n%s", what, waitEnded, log.String())
						}
						t.Logf("%s had its git wait on the fifo %s until the pass's bound of %s stopped it: %t, which depends on git's version; the pass took %s", what, planted.FIFO, followBound, stopped, took)
					case stopped:
						t.Errorf("%s had its git wait until the pass's bound of %s stopped it, at a row neither gitWaits nor versionWaits names; its log:\n%s", what, followBound, log.String())
					}
				}
			})
		}
	}
}

// followBound is the bound of the launcher's first pass in TestRefPackFollowsNoLink's rows
// (gitLockSweep.firstBound), one bound over its locks and its pack. It leaves 5 s past the 1 s the
// pinned core.packedRefsTimeout waits for a lock, for the walk, the /proc read and the start of
// the pack's namespace before it on a loaded machine (a race build under CI's load among them), so
// a held lock's pin ends git's wait before the bound does; and it and the stop's grace
// (procgroup.StopGrace) leave 3 s of fixturegit.OperationBound, the row's watchdog, to the cleanup
// after the stop, which a first pass makes at once.
const followBound = 6 * time.Second

// fifoRow is a row of TestRefPackFollowsNoLink: its path, by its name in fixturegit.GitLayout, and
// its redirect.
type fifoRow struct {
	name     string
	redirect fixturegit.Redirect
}

// gitWaits is each row of TestRefPackFollowsNoLink whose git opens for reading a fifo the redirect
// planted and waits there until the pass's bound stops it, git 2.47.3, the pod's, and git 2.56.1,
// CI's, alike: a fifo in place of the loose object, the pack index and the multi-pack-index, where
// git looks up the object each ref names, since it packs no ref that resolves to no object; one in
// place of config.worktree, under the extensions.worktreeConfig every redirect of it comes with
// (fixturegit.GitPath.Configure), and the one an include.path names, both of which git opens as it
// reads its configuration; and one at an alternate's info/alternates, which git opens as it
// borrows that object directory.
var gitWaits = []fifoRow{
	{"objects/[0-9a-f][0-9a-f]/[0-9a-f]{38}", fixturegit.FIFOInPlace},
	{"objects/pack/pack-[0-9a-f]{40}.idx", fixturegit.FIFOInPlace},
	{"objects/pack/multi-pack-index", fixturegit.FIFOInPlace},
	{"config.worktree", fixturegit.FIFOInPlace},
	{"config", fixturegit.IncludeFIFO},
	{"objects/info/alternates", fixturegit.AlternateAlternatesFIFO},
}

// versionWaits is each row of TestRefPackFollowsNoLink whose git waits so at some versions only:
// git 2.56.1 opens a fifo in place of shallow and of info/grafts for the pack, and git 2.47.3
// opens neither; git 2.47.3 waits on a fifo at an alternate's pack/multi-pack-index, and git
// 2.56.1 ends without opening it.
var versionWaits = []fifoRow{
	{"shallow", fixturegit.FIFOInPlace},
	{"info/grafts", fixturegit.FIFOInPlace},
	{"objects/info/alternates", fixturegit.AlternateMultiPackIndexFIFO},
}

// firstPass runs the launcher's own first pass of s (serve), under s.firstBound, and answers how
// long that pass took, once it has ended the ticker serve leaves running for the clock's passes.
func firstPass(s *gitLockSweep) time.Duration {
	ctx, cancel := context.WithCancel(context.Background())
	began := time.Now()
	done := s.serve(ctx)
	took := time.Since(began)
	cancel()
	<-done
	return took
}

// passRefusal is what refuses a redirect in the sweep's first pass before any git starts.
type passRefusal int

const (
	// gitRuns is no refusal: the pass runs the real git over the redirect.
	gitRuns passRefusal = iota
	// walkRefuses is the walk's (workspace.GitLocksOf), the sweep's refusal line.
	walkRefuses
	// packRefuses is the pack's guard's (workspace.PackRefsCommand) or the dot-file's write's
	// (workspace.KeepPackDirectories), the pack's line saying it did not start.
	packRefuses
)

// refusalOf is what refuses path, redirected by redirect, in the sweep's first pass: the walk a
// symlinked git directory or .git/worktrees, which gitWorktreeEntries refuses; the pack every
// redirect workspace.PackRefsCommand's guard names — a link or a fifo in place of HEAD, config,
// packed-refs or objects/info/alternates, a link at objects or objects/info, through which the
// guard reads alternates, a commondir of any kind, a link under refs/jj and the reftable
// configuration — and a fifo at the dot-file, which KeepPackDirectories refuses; and nothing else:
// a link or fifo at a lock the walk answers, which the first pass removes before the pack, and an
// include, an alternate or a held lock, each of which leaves the files the guard reads regular
// ones.
func refusalOf(path fixturegit.GitPath, redirect fixturegit.Redirect) passRefusal {
	inPlace := redirect == fixturegit.LinkToFile || redirect == fixturegit.FIFOInPlace
	switch {
	case redirect == fixturegit.LinkToDirectory && slices.Contains([]string{".", "worktrees"}, path.Name):
		return walkRefuses
	case redirect == fixturegit.LinkToDirectory && slices.Contains([]string{"refs", "refs/jj", "refs/jj/keep", "objects", "objects/info"}, path.Name),
		inPlace && slices.Contains([]string{"HEAD", "config", "packed-refs", "objects/info/alternates", "refs/jj/keep/" + workspace.PackKeepFile}, path.Name),
		path.Name == "commondir",
		redirect == fixturegit.LinkToFile && path.Name == "refs/jj/keep/k0",
		redirect == fixturegit.RefTableConfig:
		return packRefuses
	}
	return gitRuns
}

// recordingRealGit is a stand-in that writes each start of it to started, as recordingGit's does,
// and then runs git, the real one, in its place, with the arguments and environment the sweep
// gave it.
func recordingRealGit(t *testing.T, git string) (string, string) {
	t.Helper()
	started := filepath.Join(namespaceScratch(t, ""), "started")
	return standInGit(t, "printf '%s\\n' \"$*\" >> "+shellprefix.Literal(started)+"\nexec "+shellprefix.Literal(git)+" \"$@\"\n"), started
}

// lineHolding says one line of the log holds each of words.
func lineHolding(log *lockedBuffer, words ...string) bool {
	for _, line := range strings.Split(log.String(), "\n") {
		if !slices.ContainsFunc(words, func(word string) bool { return !strings.Contains(line, word) }) {
			return true
		}
	}
	return false
}

// After it packs every keep ref, git's prune removes refs/jj/keep, which is then empty (it leaves
// refs/jj). jj makes that directory again before it writes a keep ref there, but the prune can
// remove it between jj's making of it and jj's lock file in it. The launcher keeps a dot-file there
// before each pack, so the directory never empties: after a pack that leaves no loose ref under
// refs/jj, refs/jj and refs/jj/keep are still there with the dot-file, the dot-file counts as no
// loose ref, and a jj new in the workspace right after exits 0.
func TestRefPackKeepsRefsJJKeepWithItsDotFile(t *testing.T) {
	t.Parallel()
	c := newPackClone(t)
	c.writeRefs(keepRefs("k", 10)...)
	log := &lockedBuffer{}
	s := c.sweep(log, procRoot(t, os.Getpid()))
	s.pass(context.Background(), true)
	c.requireLoose(log, 0)
	requireLineStarting(t, log, packedLine(s, 10, 0))
	keep := filepath.Join(c.gitDir, "refs", "jj", "keep")
	for _, dir := range []string{filepath.Dir(keep), keep} {
		if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
			t.Fatalf("after the pack %s is no directory (%v); the log:\n%s", dir, err, log.String())
		}
	}
	if info, err := os.Lstat(filepath.Join(keep, workspace.PackKeepFile)); err != nil || !info.Mode().IsRegular() {
		t.Fatalf("after the pack refs/jj/keep holds no regular %s (%v); the log:\n%s", workspace.PackKeepFile, err, log.String())
	}
	if out, err := c.run.Try(c.dir, "jj", "new", "--color=never"); err != nil {
		t.Fatalf("jj new right after the pack: %v\n%s", err, out)
	}
	if said, err := c.run.Try(c.clone, "git", "for-each-ref", "refs/jj"); err != nil || strings.Contains(said, "warning") || strings.Contains(said, workspace.PackKeepFile) {
		t.Fatalf("git for-each-ref refs/jj beside the dot-file answered %v:\n%s", err, said)
	}
}

// A pack that exits 0 and leaves the count as it was — refs git does not pack, broken ones here —
// did not fail, and its line is written once in a row rather than once a minute.
func TestRefPackWritesAnUnchangedCountOnce(t *testing.T) {
	t.Parallel()
	c := newPackClone(t)
	keep := filepath.Join(c.gitDir, "refs", "jj", "keep")
	if err := os.MkdirAll(keep, 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range 64 {
		// An object id the clone does not hold: git packs no ref that resolves to no object.
		if err := os.WriteFile(filepath.Join(keep, "broken"+strconv.Itoa(i)), []byte(fmt.Sprintf("%040x\n", i+1)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	log := &lockedBuffer{}
	s := c.sweep(log, procRoot(t, os.Getpid()))
	s.pass(context.Background(), false)
	s.pass(context.Background(), false)
	unchanged := fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q exited 0 and left the count as it was: 64 loose before, 64 after, in ", s.ws.Clone)
	if count := countLinesStarting(log, unchanged); count != 1 {
		t.Fatalf("two packs that left the count wrote %d lines beginning %q, want 1; the log:\n%s", count, unchanged, log.String())
	}
	if s.packFailed {
		t.Fatalf("a pack that exited 0 left packFailed set; the log:\n%s", log.String())
	}
	c.requireLoose(log, 64)
}

// Only the container's first process packs, as only it sweeps (serveGitLockSweep): a launcher
// started anywhere else packs nothing.
func TestRefPackNotByALauncherThatIsNotTheFirstProcess(t *testing.T) {
	// Not parallel: it writes the package variable containerInit (useContainerInit), and it
	// changes the whole process's working directory (t.Chdir).
	c := newPackClone(t)
	c.writeRefs(keepRefs("k", 300)...)
	t.Chdir(c.dir)
	useContainerInit(t, false)
	shortGitLockClock(t, 20*time.Millisecond, time.Millisecond)
	f := newFleet(t, 2*time.Second, "tester")
	requireLine(t, f.stderr, fmt.Sprintf("launcher: git lock sweep: off reason=the launcher is pid %d, not the container's first process, so it cannot see every process that may hold a lock", os.Getpid()))
	if err := f.stop(); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("the launcher answered %v at its end; its log:\n%s", err, f.stderr.String())
	}
	c.requireLoose(f.stderr, 300)
	if strings.Contains(f.stderr.String(), "refs under refs/jj") {
		t.Fatalf("a launcher that is not the container's first process packed; its log:\n%s", f.stderr.String())
	}
}

// The launcher's first pass packs before it serves a role: by the time it connects, which is
// before any role start can reach it, no ref under refs/jj is loose.
func TestRefPackRunsBeforeTheFirstRoleStarts(t *testing.T) {
	// Not parallel: it writes the package variables useSweepingLauncher sets, and it changes the
	// whole process's working directory (t.Chdir).
	c := newPackClone(t)
	c.writeRefs(keepRefs("k", 300)...)
	t.Chdir(c.dir)
	useSweepingLauncher(t)
	f := newFleet(t, 2*time.Second, "tester")
	c.requireLoose(f.stderr, 0)
	requireLineStarting(t, f.stderr, fmt.Sprintf("launcher: packed the refs under refs/jj of the clone %q: 300 loose before, 0 after, in ", c.clone))
}

// A launcher whose working directory is no workspace learns the clone at the first role start that
// names one, and packs it there under the first pass's rule, before the start's own child runs
// (manager.start calls learn before process.start, and answers the start after both).
func TestRefPackAtTheFirstRoleStartWhereTheDirectoryIsNoWorkspace(t *testing.T) {
	// Not parallel: it writes the package variables useSweepingLauncher sets, and it changes the
	// whole process's working directory (t.Chdir).
	requireRoleNamespaces(t)
	c := newPackClone(t)
	c.writeRefs(keepRefs("k", 300)...)
	t.Chdir(t.TempDir())
	useSweepingLauncher(t)
	f := newFleet(t, 5*time.Second, "tester")
	c.requireLoose(f.stderr, 300)
	if got := f.role("tester").start(roleStart(1, c.dir, nil)); !got.OK {
		t.Fatalf("the start answered %#v; the launcher's log:\n%s", got, f.stderr.String())
	}
	c.requireLoose(f.stderr, 0)
	requireLineStarting(t, f.stderr, fmt.Sprintf("launcher: packed the refs under refs/jj of the clone %q: 300 loose before, 0 after, in ", c.clone))
}

// A path a role planted in the clone reaches no file the role could not read itself through the
// pack's git, whatever git reads: git runs in a namespace of its own whose view of the container
// covers every directory some role's namespace covers (PackRefs, containEveryRoleCover), and git
// runs in a nested unprivileged user namespace where those covers are locked, so a link to one of
// them names an empty filesystem there and git cannot unmount one. Two markers each hold one line
// no other file holds (newMarkedPackClone): one under the cover's roles directory, as a role's
// private file is, and one under the volume's reviews directory, in a review clone's .git, which
// every role's namespace but the reviewer's covers. For each marker and each path of the
// inventory's path axis (fixturegit.GitLayout), a row plants a symlink to the marker at that path
// in the clone, or to the marker's directory where that path is a directory, with the directories
// above it made inside .git and what the clone held there taken away first, and with the
// configuration under which alone git opens that path, where it has any
// (fixturegit.GitPath.Configure): extensions.worktreeConfig for config.worktree.
//
// An empty packed-refs.new at the top of .git, which git cannot create while it is there, fails
// every pack that starts, so the launcher's line quotes the end of what git printed; git 2.47.3
// prints a line of a symlinked objects/info/alternates in its error, for one. The pass is a clock
// pass over 65 loose refs, which packs and keeps that packed-refs.new, younger than its guard: a
// first pass would remove it before its pack. The sweep's git runs the real git and keeps all it
// printed (recordingSaidGit), and the marker's line is in none of that output and in no line the
// launcher wrote, and the directory beside the marker is unchanged afterwards. A row the walk or
// the pack's guard refuses starts no git (refusalOf) and holds trivially; every other row must
// have run git, and the pack's line must say how it exited.
//
// The last row's git is no git: it tries to open each marker path, to write a file beside each,
// and to unmount each covered root, and prints what it read, its uid and its effective
// capabilities, then exits non-zero so all it printed is quoted. It reads nothing, writes nothing
// (the directory beside each marker is unchanged afterwards), runs as roleUID with no effective
// capability and unmounts no cover.
func TestRefPackReadsNoFileOfARole(t *testing.T) {
	t.Parallel()
	realGit := fixturegit.CompiledGit(t)
	for markerIndex, markerName := range []string{"roles", "reviews"} {
		for _, path := range fixturegit.GitLayout {
			redirect, target := fixturegit.LinkToFile, func(marker string) string { return marker }
			if path.Dir {
				redirect, target = fixturegit.LinkToDirectory, filepath.Dir
			}
			refusal := refusalOf(path, redirect)
			if strings.HasPrefix(path.Name, "refs/jj/") {
				// refusalOf reads a first pass, which removes a link at a lock under refs/jj before its
				// pack; a clock pass keeps it, younger than its guard, and the pack's guard refuses it
				// as it refuses every link under refs/jj.
				refusal = packRefuses
			}
			t.Run(markerName+"/"+path.Label(), func(t *testing.T) {
				t.Parallel()
				c, markers := newMarkedPackClone(t)
				marker := markers[markerIndex]
				before := fixturegit.Snapshot(t, filepath.Dir(marker.path))
				git, started, said := recordingSaidGit(t, realGit)
				log := &lockedBuffer{}
				s := c.sweep(log, procRoot(t, os.Getpid()))
				s.git = git
				at := path.In(c.gitDir, c.objects)
				if err := os.RemoveAll(at); err != nil {
					t.Fatal(err)
				}
				mkdirFixture(t, filepath.Dir(at))
				if err := os.Symlink(target(marker.path), at); err != nil {
					t.Fatal(err)
				}
				path.Configure(t, c.gitDir)
				what := "the sweep's clock pass over a link at " + path.Label() + " (" + path.Source + ") to the " + marker.name + " " + map[bool]string{true: "directory", false: "file"}[path.Dir]
				fixturegit.ReturnsWithin(t, at, what, func() { s.pass(context.Background(), false) })
				if strings.Contains(log.String(), marker.line) {
					t.Errorf("%s wrote the line of %s into the launcher's log:\n%s", what, marker.path, log.String())
				}
				output, err := os.ReadFile(said)
				switch {
				case errors.Is(err, fs.ErrNotExist) && refusal != gitRuns:
				case err != nil:
					t.Errorf("%s left no output of the pack's git (%v); the log:\n%s", what, err, log.String())
				case strings.Contains(string(output), marker.line):
					t.Errorf("%s had git print the line of %s:\n%s", what, marker.path, output)
				}
				fixturegit.RequireUnchanged(t, what, filepath.Dir(marker.path), before)
				if refusal != gitRuns {
					return
				}
				if body, err := os.ReadFile(started); err != nil || len(body) == 0 {
					t.Errorf("%s started no git (%v); its log:\n%s", what, err, log.String())
				}
				if !lineHolding(log, fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q exited ", s.ws.Clone)) {
					t.Errorf("%s wrote no line of a pack that exited; its log:\n%s", what, log.String())
				}
			})
		}
	}
	t.Run("a git that reads and writes each covered marker itself", func(t *testing.T) {
		t.Parallel()
		c, markers := newMarkedPackClone(t)
		before := make([]map[string]fixturegit.Entry, len(markers))
		var script strings.Builder
		script.WriteString("echo \"uid=$(id -u)\"\n")
		script.WriteString("while read -r key value; do [ \"$key\" = 'CapEff:' ] && echo \"cap=$value\"; done < /proc/self/status\n")
		for i, marker := range markers {
			dir := filepath.Dir(marker.path)
			before[i] = fixturegit.Snapshot(t, dir)
			planted := filepath.Join(dir, "planted")
			fmt.Fprintf(&script, "if out=$(cat %s 2>&1); then echo \"read-%s-ok: $out\"; else echo \"read-%s-missing: $out\"; fi\n", shellprefix.Literal(marker.path), marker.name, marker.name)
			fmt.Fprintf(&script, "if printf 'planted\\n' > %s 2>/dev/null; then echo \"wrote-%s\"; fi\n", shellprefix.Literal(planted), marker.name)
			fmt.Fprintf(&script, "if umount %s 2>/dev/null; then echo \"unmounted-%s\"; cat %s 2>&1; fi\n", shellprefix.Literal(marker.root), marker.name, shellprefix.Literal(marker.path))
		}
		script.WriteString("exit 3\n")
		log := &lockedBuffer{}
		s := c.sweep(log, procRoot(t, os.Getpid()))
		s.git = standInGit(t, script.String())
		s.pass(context.Background(), false)
		exitLine := fmt.Sprintf("launcher: the pack of the refs under refs/jj of the clone %q exited 3: ", s.ws.Clone)
		if !lineHolding(log, exitLine, fmt.Sprintf("uid=%d", roleUID), "cap=0000000000000000") {
			t.Errorf("the stand-in did not exit 3 as uid %d with no effective capability; the log:\n%s", roleUID, log.String())
		}
		for i, marker := range markers {
			if !lineHolding(log, exitLine, "read-"+marker.name+"-missing: ") {
				t.Errorf("the stand-in over %s (%s) did not report finding nothing there; the log:\n%s", marker.name, marker.path, log.String())
			}
			if strings.Contains(log.String(), marker.line) {
				t.Errorf("the stand-in read %s (%s), and the launcher's log holds its line:\n%s", marker.name, marker.path, log.String())
			}
			for _, forbidden := range []string{"wrote-" + marker.name, "unmounted-" + marker.name} {
				if strings.Contains(log.String(), forbidden) {
					t.Errorf("the stand-in reported %s for %s; the log:\n%s", forbidden, marker.path, log.String())
				}
			}
			fixturegit.RequireUnchanged(t, "the stand-in over "+marker.name, filepath.Dir(marker.path), before[i])
		}
	})
}

// packMarker is one file under a directory some role's namespace covers (root), holding one line
// no other file holds, which the pack's git must neither read nor write beside.
type packMarker struct {
	name string
	root string
	path string
	line string
}

// newMarkedPackClone is a pack clone with 64 loose refs at its commit and its objects split
// (splitObjects), a 65th loose ref at its loose commit, so every path of the inventory's axis that
// names an object file names one the clone holds, an empty packed-refs.new at the top of its git
// directory that no process holds, and the two markers writePackMarkers writes.
func newMarkedPackClone(t *testing.T) (*packClone, []packMarker) {
	t.Helper()
	c := newPackClone(t)
	c.writeRefs(keepRefs("k", 64)...)
	c.splitObjects()
	c.lock("packed-refs.new", "", 0)
	return c, writePackMarkers(t, c)
}

// writePackMarkers writes two markers for c and answers them: one under the cover's roles
// directory, as a role's private file is, and one under the volume's reviews directory
// (workspace.ReviewRootOf), in a review clone's .git, each holding one line no other file holds.
// Each marker is read back outside the pack's namespace first, so a marker the row cannot read
// fails it there.
func writePackMarkers(t *testing.T, c *packClone) []packMarker {
	t.Helper()
	reviews, err := workspace.ReviewRootOf(c.dir)
	if err != nil {
		t.Fatal(err)
	}
	unique := strconv.FormatInt(time.Now().UnixNano(), 36)
	markers := []packMarker{
		{
			name: "roles",
			root: c.cover.RolesDir,
			path: filepath.Join(c.cover.RolesDir, "reviewer", RolePrivateDir, "marker"),
			line: "a line of a role's own file, " + unique,
		},
		{
			name: "reviews",
			root: reviews,
			path: filepath.Join(reviews, lockCloneOwner, lockCloneRepo, lockCloneIssue, ".git", "marker"),
			line: "a line of a reviewer's clone, " + unique,
		},
	}
	for _, marker := range markers {
		mkdirFixture(t, filepath.Dir(marker.path))
		if err := os.WriteFile(marker.path, []byte(marker.line+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if body, err := os.ReadFile(marker.path); err != nil || string(body) != marker.line+"\n" {
			t.Fatalf("the %s marker %s reads %q (%v), want its line", marker.name, marker.path, body, err)
		}
	}
	return markers
}

// recordingSaidGit is recordingRealGit that keeps all the real git printed, on both its streams, in
// said, and prints it again where the sweep reads it, then exits as git exited: the whole of the
// pack's output, where the sweep's line quotes its end alone.
func recordingSaidGit(t *testing.T, git string) (string, string, string) {
	t.Helper()
	scratch := namespaceScratch(t, "")
	started, said := filepath.Join(scratch, "started"), filepath.Join(scratch, "said")
	return standInGit(t, "printf '%s\\n' \"$*\" >> "+shellprefix.Literal(started)+"\n"+
		shellprefix.Literal(git)+" \"$@\" > "+shellprefix.Literal(said)+" 2>&1\ncode=$?\ncat "+shellprefix.Literal(said)+"\nexit \"$code\"\n"), started, said
}
