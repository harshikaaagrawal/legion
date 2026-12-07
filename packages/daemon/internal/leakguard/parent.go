package leakguard

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/procgroup"
	"github.com/sjawhar/legion/daemon/internal/programbound"
	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/rolefile"
)

// parentHistory holds the exclusions and environment for a parent-assisted walk. scratch is
// retained for removal even if it could not be used; readErr explains a partial or failed read.
type parentHistory struct {
	not         string
	env         []string
	scratch     string
	readErr     error
	consequence string
}

// readParent reads the direct public parent's advertised tips for this push.
// It fetches only missing branch tips: branches always name commits, but a tag can name a blob
// or a tree that Git sends when asked for its id, regardless of the filter.
// A pushed commit reached only by a missing tag is still read by the rules.
// The walk can use tips already in the clone even if the fetch fails. The caller owns scratch removal.
func (g *Guard) readParent(ctx context.Context, req PushRequest, slug string) (p parentHistory) {
	p.consequence = "only the destination's tips count as held"
	format, err := g.git(ctx, req.Dir, "rev-parse", "--show-object-format")
	if err != nil {
		p.readErr = fmt.Errorf("git rev-parse of the clone's object format: %w", err)
		return p
	}
	if format = strings.TrimSpace(format); format != "sha1" {
		p.readErr = fmt.Errorf("git rev-parse reports the clone's object format as %q, not sha1", format)
		return p
	}
	url, err := g.publicParentURL(ctx, slug)
	if err != nil || url == "" {
		p.readErr = err
		return p
	}
	out, err := g.parentAdvertisement(ctx, url)
	if err != nil {
		p.readErr = err
		return p
	}
	ids, byBranch := advertisedIDs(out)
	var missing []string
	p.not, _, missing, err = g.commitTips(ctx, req.Dir, ids, fetchesNothing)
	if err != nil {
		p.readErr = fmt.Errorf("git cat-file of the parent's advertised tips: %w", err)
		return p
	}
	if p.not != "" {
		p.env = fetchesNothing
	}
	missing = slices.DeleteFunc(missing, func(id string) bool { return !byBranch[id] })
	if len(missing) == 0 {
		return p
	}

	p.consequence = "only the parent tips the clone has count as held"
	p.scratch, err = g.parentScratch(ctx, url)
	if err != nil {
		p.readErr = err
		return p
	}
	if err := g.fetchParent(ctx, url, p.scratch, missing); err != nil {
		p.readErr = err
		return p
	}
	env := g.parentObjects(p.scratch)
	not, _, _, err := g.commitTips(ctx, req.Dir, missing, env)
	if err != nil {
		p.readErr = fmt.Errorf("git cat-file of the parent's fetched tips: %w", err)
		return p
	}
	p.not += not
	if p.not != "" {
		p.env = env
	}
	return p
}

// publicParentURL asks GitHub afresh about the destination, using the guard's ordinary REST
// credential. A non-fork or a parent GitHub explicitly calls non-public has no URL to read.
func (g *Guard) publicParentURL(ctx context.Context, slug string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, programbound.Of(&heldReadBound))
	defer cancel()
	token, err := g.ghToken(ctx, slug)
	if err != nil {
		return "", fmt.Errorf("the token for the fork lookup could not be read: %w", err)
	}
	response, err := g.CurlGet(ctx, "repos/"+slug, token, TokenOf(g.base()))
	if err != nil {
		return "", fmt.Errorf("the fork lookup through curl: %w", err)
	}
	answer, err := ReadRepositoryAnswer(response, slug)
	if err != nil {
		return "", fmt.Errorf("the fork lookup: %w", err)
	}
	if answer.Fork == nil {
		return "", errors.New(`the fork lookup returned no "fork" field`)
	}
	if !*answer.Fork || answer.Parent.Visibility == Private || answer.Parent.Visibility == Internal {
		return "", nil
	}
	parent, err := ghrepo.Parse(`the fork lookup's "parent" full_name`, answer.Parent.FullName)
	if err != nil {
		return "", err
	}
	if answer.Parent.Visibility != Public {
		return "", fmt.Errorf(`the fork lookup returned "parent" visibility %q, not public, private or internal`, answer.Parent.Visibility)
	}
	return githubOrigin + "/" + parent.String() + ".git", nil
}

// parentAdvertisement lists the direct parent's public branches and tags with no credential.
// A successful anonymous read is the second check, after the REST lookup, that it is public.
func (g *Guard) parentAdvertisement(ctx context.Context, url string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, programbound.Of(&heldReadBound))
	defer cancel()
	return g.runParentGit(ctx, url, "git ls-remote "+url, nil, "ls-remote", "--heads", "--tags", "--", url)
}

// parentScratch makes a bare partial clone with no alternate, so Git cannot copy the push's
// clone objects into it during fetch. A path is returned even if its setup failed.
func (g *Guard) parentScratch(ctx context.Context, url string) (string, error) {
	base := value(g.base(), "TMPDIR")
	if base == "" {
		base = os.TempDir()
	}
	base, err := filepath.Abs(base)
	if err != nil {
		return "", fmt.Errorf("resolve the scratch repository's temporary directory: %w", err)
	}
	scratch, err := os.MkdirTemp(base, "legion-leak-parent-")
	if err != nil {
		return "", fmt.Errorf("make the scratch repository: %w", err)
	}
	gitDir := "--git-dir=" + scratch
	if _, err := g.runParentGit(ctx, url, "git init of the scratch repository", nil, gitDir,
		"init", "--bare", "--quiet", "--object-format=sha1"); err != nil {
		return scratch, err
	}
	config, err := os.OpenFile(filepath.Join(scratch, "config"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		return scratch, fmt.Errorf("write the scratch repository's configuration: %w", err)
	}
	// Git uses the last value, so this format version overrides the one set by init.
	_, writeErr := config.WriteString(`
[core]
	repositoryformatversion = 1
[extensions]
	partialClone = parent
[gc]
	auto = 0
[maintenance]
	auto = false
`)
	if err := errors.Join(writeErr, config.Close()); err != nil {
		return scratch, fmt.Errorf("write the scratch repository's configuration: %w", err)
	}
	return scratch, nil
}

// fetchParent fetches missing branch tips, which always name commits, in one bounded, anonymous
// read: a tag can name a blob or a tree, and Git sends a requested object regardless of the filter.
// With no haves, it fetches every commit those branch tips reach, filtering out trees and blobs.
func (g *Guard) fetchParent(ctx context.Context, url, scratch string, missing []string) error {
	ctx, cancel := context.WithTimeout(ctx, programbound.Of(&heldReadBound))
	defer cancel()
	args := []string{"--git-dir=" + scratch, "-c", "remote.parent.url=" + url,
		"-c", "remote.parent.promisor=true", "-c", "remote.parent.partialclonefilter=tree:0",
		"fetch", "--stdin", "--no-tags", "--filter=tree:0", "--no-write-fetch-head", "--quiet", "parent"}
	var specs strings.Builder
	for i, id := range missing {
		fmt.Fprintf(&specs, "%s:refs/parent/%d\n", id, i+1)
	}
	_, err := g.runParentGit(ctx, url, "git fetch of the fork parent", strings.NewReader(specs.String()), args...)
	return err
}

// runParentGit runs one isolated Git command, quoting stderr rather than mixing it into an
// advertisement. The step still identifies the command if it produced no stderr or was stopped.
func (g *Guard) runParentGit(ctx context.Context, url, step string, stdin io.Reader, args ...string) (string, error) {
	c, removeHome, err := anonymousGit(url, args...)
	if err != nil {
		return "", fmt.Errorf("%s: the empty home could not be made: %w", step, err)
	}
	defer removeHome()
	var stderr strings.Builder
	c.stdin, c.stderr = stdin, &stderr
	status, out, err := g.run(ctx, c)
	if err != nil {
		return "", fmt.Errorf("%s: %w", step, procgroup.Said(err, gitSaid(stderr.String())))
	}
	if status != 0 {
		return "", fmt.Errorf("%s exited %d: %s", step, status, gitSaid(stderr.String()))
	}
	return out, nil
}

// parentObjects lets a clone read the scratch as an alternate without lazy-fetching objects.
// Git takes a colon-delimited list on Unix and honors C-quoted paths that contain a colon.
func (g *Guard) parentObjects(scratch string) []string {
	objects := filepath.Join(scratch, "objects")
	if strings.ContainsRune(objects, os.PathListSeparator) {
		objects = `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(objects) + `"`
	}
	if existing := value(g.base(), "GIT_ALTERNATE_OBJECT_DIRECTORIES"); existing != "" {
		objects = existing + string(os.PathListSeparator) + objects
	}
	return slices.Concat(fetchesNothing, []string{"GIT_ALTERNATE_OBJECT_DIRECTORIES=" + objects})
}

// parentWarning names the effect of a failed parent read without turning it into a refusal.
func (g *Guard) parentWarning(ctx context.Context, req PushRequest, consequence string, err error) {
	g.parentLine(ctx, req, "the fork parent of "+RepoFromURL(req.URL)+" was not read, so "+consequence, err)
}

// removeParentScratch removes only the directory made for this push, even after cancellation.
// A failed removal changes no push result.
func (g *Guard) removeParentScratch(ctx context.Context, req PushRequest, scratch string) {
	if err := rolefile.RemoveTree(scratch); err != nil {
		g.parentLine(ctx, req, "the scratch repository "+shownText(scratch)+" could not be removed", err)
	}
}

// parentLine writes a bounded, credential-free diagnostic rather than a guard answer. Once the
// push's caller cancels the context, the guard writes neither read nor removal diagnostics.
func (g *Guard) parentLine(ctx context.Context, req PushRequest, message string, why error) {
	if ctx.Err() != nil {
		return
	}
	stderr := g.opts.Stderr
	if stderr == nil {
		stderr = os.Stderr
	}
	line := "legion leak-check: " + PushName(redact.URLCredentials(req.Remote)) + ": " + message + ": " + gitSaid(why.Error())
	line = strings.ReplaceAll(oneLine.Replace(line), "LEAK CHECK", "leak check")
	fmt.Fprintln(stderr, line)
}
