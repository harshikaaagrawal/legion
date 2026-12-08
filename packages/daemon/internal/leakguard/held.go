package leakguard

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/sjawhar/legion/daemon/internal/procgroup"
	"github.com/sjawhar/legion/daemon/internal/programbound"
	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/workspace"
)

// heldReadBound limits ls-remote because the hook's context has no deadline. Seven reads of
// cybermonklabs/legion's 5,749 branches and tags from an issue pod took 0.58–0.67 s (median 0.63 s).
// It also bounds each network read of a fork's parent (the lookup, the parent's ls-remote and
// the fetch), so a push's held reads can take at most 8 min. The parent's ls-remote took
// 0.33–0.42 s for can1357/oh-my-pi and BerriAI/litellm. With no haves, fetching the history of
// can1357/oh-my-pi up to eb5f79eb9c11 took 4 s (45,122 objects, 19.48 MiB), and fetching every tip
// of BerriAI/litellm took 6.39 s.
var heldReadBound = 2 * time.Minute

func init() {
	programbound.Register(&heldReadBound)
}

// fetchesNothing makes object checks report a missing object rather than fetch it from a promisor.
var fetchesNothing = []string{"GIT_NO_LAZY_FETCH=1"}

// readsNoConfigFile disables the system and user config files, including the XDG config file.
var readsNoConfigFile = []string{"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null"}

// advertised returns the destination's advertised branch and tag tips that the clone has as
// rev-list exclusions, including the commit an annotated tag peels to, and objects, the
// destination's tag objects, blobs and trees the clone has, which the push need not read again
// (Guard.pushRecords).
func (g *Guard) advertised(ctx context.Context, dir, url string) (not string, objects []string, err error) {
	ids, err := g.destinationTips(ctx, dir, url)
	if err != nil {
		return "", nil, err
	}
	not, objects, _, err = g.commitTips(ctx, dir, ids, fetchesNothing)
	return not, objects, err
}

// destinationTips reads url with `git ls-remote --heads --tags`, run in / with no git
// configuration but its own command line (heldReadInherits, readsNoConfigFile, heldReadCredential).
// Git hands the hook a URL the clone's configuration has rewritten once, and a read under that
// configuration can rewrite it again to another repository. A relative local path is read
// against dir (againstDir), as git read it for the push. An empty url names no destination.
// A read that cannot run, fails or outlasts heldReadBound is an error naming url without its
// credential, never a destination read as holding nothing.
func (g *Guard) destinationTips(ctx context.Context, dir, url string) ([]string, error) {
	if url == "" {
		return nil, errors.New("the hook was handed no URL, so there is no destination to read")
	}
	bounded, cancel := context.WithTimeout(ctx, programbound.Of(&heldReadBound))
	defer cancel()
	var stderr strings.Builder
	status, out, err := g.run(bounded, child{
		argv:    gitArgv(slices.Concat(heldReadCredential, []string{"ls-remote", "--heads", "--tags", "--", againstDir(dir, url)})...),
		dir:     "/",
		inherit: heldReadInherits,
		env:     readsNoConfigFile,
		stderr:  &stderr,
	})
	if err != nil {
		return nil, fmt.Errorf("git ls-remote %s: %w", redact.URLCredentials(url), procgroup.Said(err, gitSaid(stderr.String())))
	}
	if status != 0 {
		return nil, fmt.Errorf("git ls-remote %s exited %d: %s", redact.URLCredentials(url), status, gitSaid(stderr.String()))
	}
	ids, _ := advertisedIDs(out)
	return ids, nil
}

// advertisedIDs takes distinct full object ids from ls-remote, in the order Git printed them.
// A line whose first field is no object id (isObjectID) holds nothing. byBranch marks whether
// at least one branch (a ref under refs/heads/) names each id, even if a tag also names it.
func advertisedIDs(out string) (ids []string, byBranch map[string]bool) {
	byBranch = map[string]bool{}
	for line := range strings.Lines(out) {
		sha, ref, _ := strings.Cut(strings.TrimRight(line, "\r\n"), "\t")
		if !isObjectID(sha) {
			continue
		}
		branch, seen := byBranch[sha]
		if !seen {
			ids = append(ids, sha)
		}
		if !branch {
			byBranch[sha] = strings.HasPrefix(ref, "refs/heads/")
		}
	}
	return ids, byBranch
}

// commitTips runs one cat-file --batch-check in dir with env, which fetches nothing. It hands
// git each id as "<sha> <sha>". Git prints the object it resolves to, then the asked sha; a sha
// holds only where git resolved it to itself as a commit. A sha git resolves to itself as a tag, a
// blob or a tree is returned in objects: an annotated tag's own line names a tag object, and a
// peeled ^{} line, which names what a tag peels to, can name a blob or a tree. A sha dir lacks
// prints "<sha> missing" and is returned as missing. A full-length id of the other hash can
// resolve to another id: git reads 64 digits in a SHA-1 repository as a ref name, and 40 digits in
// a SHA-256 repository as a ref name or an abbreviated id. Neither holds.
func (g *Guard) commitTips(ctx context.Context, dir string, ids, env []string) (not string, objects, missing []string, err error) {
	if len(ids) == 0 {
		return "", nil, nil, nil
	}
	var shas strings.Builder
	for _, sha := range ids {
		shas.WriteString(sha)
		shas.WriteByte(' ')
		shas.WriteString(sha)
		shas.WriteByte('\n')
	}
	types, err := g.gitFed(ctx, child{dir: dir, env: env, stdin: strings.NewReader(shas.String())}, nil, "cat-file", "--batch-check=%(objectname) %(objecttype) %(rest)")
	if err != nil {
		return "", nil, nil, err
	}
	var exclusions strings.Builder
	// Git prints "<objectname> <objecttype> <rest>", or "<sha> missing".
	for line := range strings.Lines(types) {
		sha, rest, _ := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
		switch kind, asked, _ := strings.Cut(rest, " "); {
		case kind == "commit" && asked == sha:
			exclusions.WriteByte('^')
			exclusions.WriteString(sha)
			exclusions.WriteByte('\n')
		case (kind == "tag" || kind == "blob" || kind == "tree") && asked == sha:
			objects = append(objects, sha)
		case kind == "missing" && isObjectID(sha):
			missing = append(missing, sha)
		}
	}
	return exclusions.String(), objects, missing, nil
}

// heldReadInherits filters transport for heldReadCredential's directory helper, even under caller
// GH_TOKEN or GITHUB_TOKEN variables. It applies TokenChildKeeps with DirectoryToken and an empty
// token without reading the directory token. See TokenChildKeeps for the transport policy.
// It excludes GIT_DIR and every GIT_CONFIG* name. All other variables are unchanged.
func heldReadInherits(base []string) func(name, value string) bool {
	transport := TokenChildKeeps(base, DirectoryToken, "")
	return func(name, val string) bool {
		if name == "GIT_DIR" || strings.HasPrefix(name, "GIT_CONFIG") {
			return false
		}
		switch name {
		case "HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy",
			"ALL_PROXY", "all_proxy", "NO_PROXY", "no_proxy",
			"SSL_CERT_FILE", "SSL_CERT_DIR", "CURL_CA_BUNDLE",
			"GIT_SSL_CAINFO", "GIT_SSL_CAPATH", "GIT_SSL_NO_VERIFY", "SSLKEYLOGFILE":
			return transport(name, val)
		}
		return true
	}
}

// heldReadCredential passes the pod's GitHub settings on the command line, in sandbox order.
var heldReadCredential = func() []string {
	pairs := workspace.GitHubCredentialPairs()
	args := make([]string, 0, 2*len(pairs))
	for _, pair := range pairs {
		args = append(args, "-c", pair[0]+"="+pair[1])
	}
	return args
}()

// againstDir resolves a relative local path from dir; advertised refuses an empty URL before it
// gets here. Git treats a colon before any slash as scp syntax. Joining without cleaning preserves
// how Git resolves .. after a symbolic link.
func againstDir(dir, url string) string {
	if strings.Contains(url, "://") || filepath.IsAbs(url) {
		return url
	}
	if colon := strings.IndexByte(url, ':'); colon >= 0 {
		if slash := strings.IndexByte(url, '/'); slash < 0 || slash > colon {
			return url
		}
	}
	return dir + string(filepath.Separator) + url
}

// isObjectID accepts 40 or 64 lower-case hex digits, a full SHA-1 or SHA-256 as Git prints it, so
// a revision name, a revision expression, a sha in capitals and a sha shorter than 40 digits hold
// nothing. It cannot tell the two hashes apart, and cat-file reads a full-length id of the other
// hash as something else: 64 digits in a SHA-1 repository as a ref name, and 40 digits in a
// SHA-256 repository as a ref name or an abbreviated id. commitTips's echo comparison keeps
// both out of the exclusions.
func isObjectID(id string) bool {
	return (len(id) == 40 || len(id) == 64) && strings.Trim(id, "0123456789abcdef") == ""
}
