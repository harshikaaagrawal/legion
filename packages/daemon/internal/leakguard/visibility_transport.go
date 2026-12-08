package leakguard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sjawhar/envoy/cipheraddr"
	"github.com/sjawhar/legion/daemon/internal/procgroup"
	"github.com/sjawhar/legion/daemon/internal/programbound"
)

// The reads the guard makes when gh's REST read of a visibility fails on its connection to GitHub
// and GitHub answered nothing, or when a bound the caller's deadline shortened stops it
// (Guard.readWithoutGh). In a busy one-CPU pod, every gh call failed with `net/http: TLS handshake
// timeout` for over two hours, while curl and git, whose TLS is OpenSSL's through libcurl, finished
// their handshakes with the same hosts in under a second. The guard refused every push as a setup
// error for that whole time.

// transportError is a read that failed on its connection to GitHub before GitHub answered
// anything: a visibility read, or cmd/legion's fork read (CurlResponse.Unreached). For gh's REST
// visibility read it is a failure gh reported (ghTransportFailure), or a stop by the guard's own
// bound before gh printed GitHub's status line (ghStoppedByItsBound). program is the program that
// made the read (gh or curl), and said is what it printed about the failure, or, for a stop by
// the guard's own bound, the stop's own words, followed for gh by the first line gh printed where
// it printed any.
type transportError struct {
	program string
	said    string
}

func (e *transportError) Error() string {
	return e.program + " could not reach GitHub: " + e.said
}

// stoppedAfterAnswerError is gh's REST visibility read that a bound the caller's deadline
// shortened (ghReadContext's whole is false) stopped after gh printed GitHub's status line
// (ghStoppedByItsBound). GitHub answered, so it is no transportError, but that bound leaves
// curlReserve of the caller's bound, so the read goes on to curl as it does after a
// *transportError (Guard.readWithoutGh). stop is the stop's own words (stoppedError), and status
// is GitHub's status line (statusLine), read from gh's standard output alone.
type stoppedAfterAnswerError struct {
	stop, status string
}

func (e *stoppedAfterAnswerError) Error() string {
	return "gh's read was stopped by its bound after GitHub answered (" + e.status + "): " + e.stop
}

// gitHubAPIHost is the host of GitHub's REST API, which gh's REST read (`gh api --hostname
// github.com`) asks, and which the guard tells as the host of that read's stall where its own bound
// stops it (Guard.ghVisibility).
const gitHubAPIHost = "api.github.com"

// gitHubAPI is the origin of GitHub's REST API, which gh's REST read and the curl read both ask.
const gitHubAPI = "https://" + gitHubAPIHost

// ghTransportFailures are the endings of the line gh prints when its REST read failed on its
// connection. Each is the wording of Go's own net or net/http package, and each names a failure
// before any response arrived:
//
//   - "net/http: TLS handshake timeout": the HTTP transport's TLSHandshakeTimeout ended the
//     handshake. This is the failure of the busy one-CPU pod.
//   - "i/o timeout": a socket deadline ended a connect or a read, as in
//     `dial tcp 140.82.112.5:443: i/o timeout`, the wording of Go's dial timeout.
//   - "connection reset by peer": the connection was dropped (ECONNRESET) before any answer came.
//   - "connection refused": nothing accepted the connection (ECONNREFUSED), at GitHub or at the
//     proxy the environment names.
//   - "context deadline exceeded (Client.Timeout exceeded while awaiting headers)": the HTTP
//     client's own Timeout ended the request before any response header came. The caller's
//     bound is never this: a gh that the caller's bound stops is killed and is a *stoppedError.
//   - "EOF": legion gh's relay closed the connection because its upstream sent no answer.
var ghTransportFailures = []string{
	"net/http: TLS handshake timeout",
	"i/o timeout",
	"connection reset by peer",
	"connection refused",
	"context deadline exceeded (Client.Timeout exceeded while awaiting headers)",
	"EOF",
}

// ghTransportFailure is the transport failure that gh's REST read of slug reports, where gh exited
// with status after it printed stdout on its standard output and stderr on its standard error,
// and nil for any other outcome. It is one only where all of these hold:
//
//   - gh exited non-zero;
//   - gh printed nothing on standard output, so no status line, and GitHub sent no response: with
//     --include, gh prints the status line of every response there, an error response included;
//   - gh printed exactly one line on standard error, `Get "https://api.github.com/repos/<slug>":
//     <cause>`, the form of Go's error for the request itself (net/url's Error), naming this
//     read's own URL;
//   - and the cause ends with one of ghTransportFailures.
//
// gh 2.98.0 printed exactly that line on standard error, nothing on standard output, and exited 1,
// for a TLS handshake that never finished, for a connection reset after the proxy's tunnel opened,
// and for a proxy that refused the connection (measured on 2026-11-18 through a local proxy, and
// the last again on 2026-11-27, testdata/gh-rest-read/transport). Every other outcome stays what it
// was: a GitHub error body, a 404, a 403 that is not a rate limit, a malformed answer, a refusal by
// `legion gh`, and a failed DNS lookup, which gh prints as `error connecting to api.github.com`. A
// debug line gh wrote beside that line would make it no transport failure, which is why the REST
// read runs with GH_DEBUG empty (ghReadEnv).
func ghTransportFailure(status int, stdout, stderr, slug string) *transportError {
	if status == 0 || strings.TrimSpace(stdout) != "" {
		return nil
	}
	line := strings.TrimSpace(stderr)
	if strings.ContainsAny(line, "\r\n") {
		return nil
	}
	cause, ok := strings.CutPrefix(line, `Get "`+gitHubAPI+"/repos/"+slug+`": `)
	if !ok {
		return nil
	}
	for _, failure := range ghTransportFailures {
		if strings.HasSuffix(cause, failure) {
			return &transportError{program: "gh", said: line}
		}
	}
	return nil
}

// ghReadBound is the longest the guard lets gh's REST read run (Guard.ghVisibility, through
// ghReadContext). A healthy read takes about a second: five reads of a repository's visibility by
// the real gh took 0.72 to 0.88 s on 2026-11-18. A gh whose TLS handshake cannot finish takes far
// longer to fail: about 42 s in the busy one-CPU pod, which is longer than the whole bound some
// callers give a read (`legion gh` gives the shared check's own read 15 s). Stopping gh sooner leaves
// the rest of the caller's bound to curl. It is a variable so that a test can shorten it, and so
// that cmd/legion's tests, whose `legion gh` runs this read on a stand-in gh, can give it their own
// deadline (programbound): a stand-in slower than 8 s, as a loaded machine can make one, is stopped
// here and the read goes on to curl.
var ghReadBound = 8 * time.Second

func init() {
	programbound.Register(&ghReadBound, &curlBound)
}

// curlReserve is how much of a caller's bound the guard keeps for the curl read when it bounds gh's
// REST read (ghReadContext): 5 s. In the pod where gh could not finish a handshake, curl answered
// GitHub in under a second. It is a variable so that a test can shorten it.
var curlReserve = 5 * time.Second

// ghReadContext is the context gh's REST read runs under: ctx bounded at ghReadBound, or, where ctx
// has a deadline, at that deadline less curlReserve if that is sooner. Where ctx's deadline leaves
// curlReserve or less, gh runs under ctx alone, as it did before this bound: what time there is is
// the caller's, and a stop is the caller's. whole is whether the bound is ghReadBound itself, which
// no caller's deadline shortened: only a stop at that bound is the stall a TLS timeout record is
// made for (Guard.ghVisibility), and only at that bound is a gh that heard GitHub's status line
// before the stop refused (ghStoppedByItsBound). A shortened bound can be a few seconds (the
// capability report's `github` row hands `legion gh` a deadline 8 s ahead), which a gh slowed by a
// busy CPU alone can pass after GitHub's status line reached it, and it leaves curlReserve of the
// caller's bound for curl. So its stop goes on to curl whether or not gh printed that line, and it
// is told to nobody.
func ghReadContext(ctx context.Context) (bounded context.Context, cancel context.CancelFunc, whole bool) {
	bound := programbound.Of(&ghReadBound)
	if deadline, ok := ctx.Deadline(); ok {
		left := time.Until(deadline) - curlReserve
		if left <= 0 {
			return ctx, func() {}, false
		}
		if left < bound {
			bounded, cancel = context.WithTimeout(ctx, left)
			return bounded, cancel, false
		}
	}
	bounded, cancel = context.WithTimeout(ctx, bound)
	return bounded, cancel, true
}

// stoppedByItsOwnBound is the stop err carries, and whether it is a stop by a bound of the guard's
// own rather than the caller's: a child that run stopped (a *stoppedError) while the caller's ctx
// has not ended. A bound of the guard's own is a context.WithTimeout of ctx whose cancel runs only
// after its read returns, so it stops a child by its deadline alone. Any other stop is ctx's end,
// by its deadline or its cancel, which leaves no bound for another read.
func stoppedByItsOwnBound(ctx context.Context, err error) (*stoppedError, bool) {
	var stopped *stoppedError
	return stopped, errors.As(err, &stopped) && ctx.Err() == nil
}

// ghStoppedByItsBound is the error of a gh REST read that the guard's own bound (ghReadContext)
// stopped and that goes on to curl, and nil for any other outcome: err is run's error, stdout and
// stderr what gh printed on its standard output and on its standard error before the stop, ctx the
// caller's context, and whole whether that bound was ghReadBound itself (ghReadContext's whole).
// It is nil unless the stop was the guard's own bound (stoppedByItsOwnBound): a stop by the
// caller's deadline or by its cancel stays the error it is, since no bound is left for another
// read. Where gh printed no status line on standard output (responseHeaders), so GitHub sent no
// response, it is a *transportError at either bound, whose text is the stop's own words and, where
// gh printed anything on standard error, the first line of it. Where gh printed GitHub's status
// line, it is nil at the whole bound, so a gh that heard GitHub and then ran until ghReadBound
// itself stopped it stays the error it is too; at a bound the caller's deadline shortened it is a
// *stoppedAfterAnswerError, which carries the stop's own words and GitHub's status line
// (statusLine): that line alone, with none of the headers after it and nothing gh printed on
// standard error. Each text is one line.
func ghStoppedByItsBound(ctx context.Context, err error, stdout, stderr string, whole bool) error {
	stopped, own := stoppedByItsOwnBound(ctx, err)
	if !own {
		return nil
	}
	if httpStatus, _ := responseHeaders(stdout); httpStatus != 0 {
		if whole {
			return nil
		}
		status, _, _ := statusLine(stdout)
		return &stoppedAfterAnswerError{stop: stopped.Error(), status: status}
	}
	line, _, _ := strings.Cut(strings.TrimSpace(stderr), "\n")
	line = strings.TrimSpace(line)
	message := stopped.Error()
	if line != "" {
		message += ": " + line
	}
	return &transportError{program: "gh", said: message}
}

// errNoCurlRead is a read through curl that the guard could not make: no curl at the guard's curl,
// or a token that holds a line break (Guard.CurlGet), or no token for the visibility read
// (Guard.curlVisibility).
var errNoCurlRead = errors.New("the read through curl could not be made")

// errNoTimeForCurl is a curl read that the guard did not make because less than curlLeast of the
// caller's bound was left for it (curlTime).
var errNoTimeForCurl = errors.New("too little of the caller's bound is left for the read through curl")

// readWithoutGh reads slug's visibility after gh's REST read failed in a way that goes on to curl.
// ghFailed is the error that sent the read here (Guard.visibility): a *transportError, which is a
// failure on gh's connection to GitHub with no answer from GitHub (ghTransportFailure) or a stop by
// the guard's own bound before gh printed GitHub's status line, or a *stoppedAfterAnswerError,
// which is a stop by a bound the caller's deadline shortened after gh printed that line
// (ghStoppedByItsBound). It makes no GraphQL read, which goes through gh too, except where curl
// meets a spent core limit: then the reads after a rate limit follow (readWithoutREST), and the
// first of them is GraphQL's through gh.
//
// First it makes the same REST read through curl (Guard.curlVisibility). curl's public, private or
// internal is the answer, as gh's is, and it is kept as gh's is. A rate limit that curl's read meets
// goes on to the reads a rate-limited REST read goes on to (readWithoutREST). Where the curl read
// cannot be made (errNoCurlRead), or where curl fails on its connection too (a *transportError),
// the visibility is read with git's ls-remote and no credential (Guard.lsRemote), which answers
// public and nothing else. Every other outcome refuses the call, GitHub's 404 to curl among them,
// which the refusal wraps as the *notFoundError it is. A read that the caller's bound stops
// refuses the call too, because no bound is left for another read, and so does too little time
// left for curl (errNoTimeForCurl), which leaves none for ls-remote either. Each refusal wraps
// ghFailed and then what each read after it said, so its text begins with ghFailed's.
func (g *Guard) readWithoutGh(ctx context.Context, slug string, ghFailed error) (Visibility, VisibilitySource, error) {
	visibility, err := g.curlVisibility(ctx, slug)
	var limited *rateLimitError
	switch {
	case err == nil:
		return visibility, VisibilityFromCurl, nil
	case errors.As(err, &limited):
		visibility, source, err := g.readWithoutREST(ctx, slug, limited)
		if err != nil {
			return "", "", fmt.Errorf("%w; the read through curl: %w", ghFailed, err)
		}
		return visibility, source, nil
	case errors.As(err, new(*transportError)), errors.Is(err, errNoCurlRead):
		visibility, lsErr := g.lsRemote(ctx, githubOrigin, slug)
		if lsErr != nil {
			return "", "", fmt.Errorf("%w, %w, and git ls-remote could not answer: %w", ghFailed, err, lsErr)
		}
		return visibility, VisibilityFromLsRemote, nil
	case errors.Is(err, errNoTimeForCurl):
		return "", "", fmt.Errorf("%w, and %w", ghFailed, err)
	default:
		return "", "", fmt.Errorf("%w, and curl could not answer: %w", ghFailed, err)
	}
}

// curlBound is the longest the curl read runs, its token read included (Guard.curlVisibility). In
// the pod where every gh call failed its TLS handshake, curl answered GitHub's REST API in under a
// second. A curl read that takes longer than this leaves the rest of the caller's bound to
// ls-remote. It is a variable so that cmd/legion's tests, whose `legion gh` runs this read on a
// stand-in curl, can give it their own deadline (programbound): a stand-in slower than 20 s is
// stopped here, and the read goes on to ls-remote.
var curlBound = 20 * time.Second

// curlMargin is how much sooner than its read's deadline curl's --max-time ends, so that curl
// stops itself and says why before the deadline kills it.
const curlMargin = 500 * time.Millisecond

// curlLeast is the least time the curl read is made with. With less left there is no time for
// curl or for ls-remote after it, and the call is refused as it was before these reads existed.
const curlLeast = time.Second

// curlTime is the --max-time of a curl read that must end by deadline: the time left before it,
// less curlMargin, and whether that is at least curlLeast.
func curlTime(deadline time.Time) (time.Duration, bool) {
	left := time.Until(deadline) - curlMargin
	return left, left >= curlLeast
}

// curlProgram is the curl the guard's reads through curl run where Options.Curl names none: the
// system's own, at a fixed path, and never the first curl on the caller's PATH, which is the
// caller's to put there and would be handed the token on its standard input.
const curlProgram = "/usr/bin/curl"

// curlVisibility is gh's REST read of slug made through curl, whose TLS is OpenSSL's: the same
// request (GET /repos/<slug> at gitHubAPI, which Guard.CurlGet makes) with the same token
// (Guard.ghToken), read by curlAnswer. Its bound is curlBound, or the caller's own deadline where
// that is sooner, and the token read runs inside it, so curl's --max-time is what the token read
// left of it.
//
// Less than curlLeast left, before the token read or after it, is errNoTimeForCurl, and no curl
// runs; the first check also spares the token read, and so does the check that the guard's curl
// is there, which CurlGet makes again before it runs curl. No curl there, and no token, are
// errNoCurlRead. A curl that its own bound stops is a *transportError. A curl or a token read that
// the caller's bound stops is the *stoppedError run answers.
func (g *Guard) curlVisibility(ctx context.Context, slug string) (Visibility, error) {
	bounded, cancel := context.WithTimeout(ctx, programbound.Of(&curlBound))
	defer cancel()
	deadline, _ := bounded.Deadline()
	if _, ok := curlTime(deadline); !ok {
		return "", errNoTimeForCurl
	}
	if err := g.curlMissing(); err != nil {
		return "", err
	}
	token, err := g.ghToken(bounded, slug)
	switch {
	case err != nil && ctx.Err() != nil:
		return "", err
	case err != nil:
		return "", fmt.Errorf("%w: %w", errNoCurlRead, err)
	}
	response, err := g.CurlGet(bounded, "repos/"+slug, token, TokenOf(g.base()))
	if err != nil {
		if stopped, own := stoppedByItsOwnBound(ctx, err); own {
			return "", &transportError{program: "curl", said: stopped.Error()}
		}
		return "", err
	}
	return curlAnswer(response.Exit, response.Stdout, response.Stderr, slug)
}

// curlMissing is errNoCurlRead, naming the path, where the guard's curl is no regular file, and
// nil where it is one.
func (g *Guard) curlMissing() error {
	if info, err := os.Stat(g.curl); err != nil || !info.Mode().IsRegular() {
		return fmt.Errorf("%w: there is no curl at %s", errNoCurlRead, g.curl)
	}
	return nil
}

// CurlGet is one GET of path at gitHubAPI, made through the guard's curl with token, whose source
// is whose token it is. path is a path of GitHub's REST API without its leading slash, such as
// `repos/<owner>/<name>`; the host is gitHubAPI, which no caller can change. The guard's visibility
// fallback (Guard.curlVisibility), its fork-parent lookup (Guard.publicParentURL), and cmd/legion's
// credential helper's fork read all use CurlGet, so they send the token the same way.
//
// The token goes to curl on its standard input, as the `Authorization` header that `--header @-`
// reads, and never in its argv, which any process of the machine can read. curl keeps of the
// caller's environment only what TokenChildKeeps keeps for source and token, which holds neither
// GH_TOKEN nor GITHUB_TOKEN, no SSLKEYLOGFILE, a file OpenSSL writes the connection's TLS keys to,
// no name a later curl learns to read, and no trust store, so the CAs curl trusts are the system's
// own. A proxy the caller names then sees only the TLS tunnel curl opens through it, with two
// exceptions, both inside an `agent-secrets` command: for the caller's own token, curl keeps the
// secrets broker's airlock proxy, which reads inside that TLS session to swap the caller's
// placeholder for the real token, where the machine's store trusts it; and for a gh directory's
// token that is the airlock's placeholder, curl keeps that proxy and the airlock's bundle
// (SSL_CERT_FILE and GIT_SSL_CAINFO), by which it verifies the airlock. The predicate is made from
// the one base environment Guard.command reads for this child, since whether curl keeps ALL_PROXY
// depends on what HTTPS_PROXY names. curl runs in a process group of its own (Guard.run), which the
// end of ctx stops whole, with anything curl started. Its options are these:
//
//   - `-q`, first as curl requires, so curl reads no .curlrc, and `--no-netrc`, so it reads no
//     netrc: the token is the one credential the request carries;
//   - `--include` prints the status line and the headers, which CurlResponse reads apart from the
//     body, and `--suppress-connect-headers` leaves out a proxy's answer to CONNECT, which would
//     otherwise come first;
//   - `--globoff` takes the URL as written: path is the caller's, and curl would otherwise read a
//     `[...]` or `{...}` in it as a range or a set and send one request, each carrying the token,
//     for every URL it expands to;
//   - `--proto =https` allows no other protocol, and no redirect is followed;
//   - `--max-time` is the time left before ctx's deadline, less curlMargin (curlTime).
//
// ctx's deadline is the read's bound, and a ctx with none is refused, since curl's --max-time
// needs one. Less than curlLeast left is errNoTimeForCurl. No curl at the guard's curl is
// errNoCurlRead, and so is a token that holds a line break, a carriage return included: curl reads
// the header on its standard input a line at a time, so the token would add a header of its own to
// the request. In each of these cases no curl runs. A curl that the end of ctx stopped is the
// *stoppedError run answers, and one that a signal ended is that end with what curl printed
// beneath it (procgroup.Said). A curl that exited is a CurlResponse and no error, whatever its
// exit status and whatever GitHub answered: the caller reads which (CurlResponse).
func (g *Guard) CurlGet(ctx context.Context, path, token string, source TokenSource) (CurlResponse, error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return CurlResponse{}, errors.New("the read through curl has no deadline, which curl's --max-time needs")
	}
	maxTime, ok := curlTime(deadline)
	if !ok {
		return CurlResponse{}, errNoTimeForCurl
	}
	if err := g.curlMissing(); err != nil {
		return CurlResponse{}, err
	}
	if strings.ContainsAny(token, "\r\n") {
		return CurlResponse{}, fmt.Errorf("%w: the token holds a line break, which would add a header of its own to the request", errNoCurlRead)
	}
	if ctx.Err() != nil {
		return CurlResponse{}, ctx.Err()
	}
	var finish func(CurlResponse, error)
	var output func(io.Writer) (io.Writer, func(int))
	exit := -1
	if g.opts.BeforeCurl != nil {
		var err error
		finish, err = g.opts.BeforeCurl(ctx, path)
		if err != nil {
			return CurlResponse{}, err
		}
		if finish != nil {
			output = func(stderr io.Writer) (io.Writer, func(int)) {
				return stderr, func(status int) { exit = status }
			}
		}
	}
	var stderr bytes.Buffer
	status, printed, err := g.run(ctx, child{
		argv: []string{g.curl, "-q", "--no-netrc", "--silent", "--show-error", "--include", "--suppress-connect-headers",
			"--globoff", "--proto", "=https", "--max-time", strconv.FormatFloat(maxTime.Seconds(), 'f', 1, 64),
			"--header", "@-", "--header", "Accept: application/vnd.github+json", "--header", "X-GitHub-Api-Version: 2022-11-28",
			gitHubAPI + "/" + path},
		inherit: func(base []string) func(name, value string) bool { return TokenChildKeeps(base, source, token) },
		stdin:   strings.NewReader("Authorization: Bearer " + token + "\n"),
		stderr:  &stderr,
		output:  output,
	})
	response := CurlResponse{Exit: status, Stdout: printed, Stderr: stderr.String()}
	if err != nil {
		err = procgroup.Said(err, visibilityBody(printed)+"\n"+response.Stderr)
	}
	if finish != nil {
		response.Exit = exit
		finish(response, err)
	}
	if err != nil {
		return CurlResponse{}, err
	}
	return response, nil
}

// CurlResponse is a GET through curl (Guard.CurlGet). Exit is curl's exit status, which is 0 for
// any answer GitHub gave, whatever its HTTP status, since curl runs without --fail. The completion
// callback of Options.BeforeCurl also receives an interrupted read: Exit is 128+<signal>, or -1
// if curl never started, and Stdout retains any status and headers printed before the stop.
// Stdout is the status line, headers and body as --include prints them; Stderr is curl's diagnostic.
// Its methods read GitHub's answer with the same parse as the guard's visibility read.
type CurlResponse struct {
	Exit   int
	Stdout string
	Stderr string
}

// Status is the HTTP status of GitHub's answer, 0 where curl printed no status line, and the
// answer's headers, each name lowercased (responseHeaders).
func (r CurlResponse) Status() (int, map[string]string) { return responseHeaders(r.Stdout) }

// Body is the body of GitHub's answer: what follows its headers (visibilityBody).
func (r CurlResponse) Body() string { return visibilityBody(r.Stdout) }

// RateLimit is the rate limit GitHub refused the read for, read as rateLimitFrom reads gh's
// answer, and nil where the answer reports none. Its text names the reset of a spent core limit
// in UTC, or the wait that the secondary limit's Retry-After asks for.
func (r CurlResponse) RateLimit() error {
	if limited := rateLimitFrom(r.Stdout); limited != nil {
		return limited
	}
	return nil
}

// Unreached is the *transportError of a curl that got no answer from GitHub (curlUnreached), and
// nil for any other: a curl that printed a status line heard GitHub, whatever its exit. Its text
// quotes curl as it printed, as the visibility read's does (curlAnswer).
func (r CurlResponse) Unreached() error {
	if httpStatus, _ := r.Status(); !curlUnreached(r.Exit, httpStatus) {
		return nil
	}
	return &transportError{program: "curl", said: fmt.Sprintf("exit %d: %s", r.Exit, said(r.Body(), r.Stderr))}
}

// TokenSource is whose GitHub token a program carries: gh run with cmd/legion's ghChildEnviron
// (`legion gh`, and the guard's in-process read, ghGuardRead), or the guard's curl read. With the
// token itself, it decides whether the program keeps the secrets broker's airlock proxy and the
// airlock's bundle (TokenChildKeeps).
type TokenSource int

const (
	// DirectoryToken is the token of a gh directory, which gh sends from GH_CONFIG_DIR and `gh
	// auth git-credential` answers: in a pod, Legion's own installation token from the bundle,
	// which no airlock rule swaps. A daemon run inside an `agent-secrets` command, as the Claude
	// Code test deployment runs one (scripts/e2e/claude-backend-tmux.sh), writes the airlock's
	// placeholder there instead, which TokenChildKeeps tells by the token's own text.
	DirectoryToken TokenSource = iota
	// CallersToken is the caller's own GH_TOKEN or GITHUB_TOKEN, which gh sends in place of any
	// directory's token. Under `agent-secrets GH_TOKEN -- command` it is the airlock's placeholder.
	CallersToken
)

// TokenOf is whose token a program run with environ sends to GitHub: the caller's where environ
// sets GH_TOKEN or GITHUB_TOKEN to a value, as gh reads them (each where exec would read it, the
// last entry of its name), and the gh directory's otherwise. It is the one place that decides
// whose token it is. Guard.ghToken reads the caller's variables only where it answers CallersToken.
// Guard.curlVisibility and Guard.publicParentURL give CurlGet its answer for that environment.
func TokenOf(environ []string) TokenSource {
	if value(environ, "GH_TOKEN") != "" || value(environ, "GITHUB_TOKEN") != "" {
		return CallersToken
	}
	return DirectoryToken
}

// TokenChildKeeps is which entries of environ, each a variable's name and its value, a program
// that carries token, the GitHub token of source, keeps. Those programs are gh run with
// cmd/legion's ghChildEnviron (`legion gh`, and the guard's in-process read, ghGuardRead), and the
// guard's curl read. It keeps what any program needs to run (PATH, HOME, TMPDIR), the
// terminal (TERM), the locale and time zone (LANG and the LC_ names, TZ), and the proxy variables
// in both cases (HTTPS_PROXY, HTTP_PROXY, ALL_PROXY, NO_PROXY), which the daemon hands a pane or a
// pod as its route out (runtime/tmux's paneEnvAllowList, the guard's own ls-remote): gh and curl
// reach GitHub through such a proxy by a CONNECT tunnel, and with no trust store of the caller's,
// the proxy reads nothing inside it. Nothing else is kept: an allowlist, so that no trust store
// (SSL_CERT_FILE, SSL_CERT_DIR, CURL_CA_BUNDLE), no TLS key log (SSLKEYLOGFILE), no program the
// tool would hand text to (EDITOR, VISUAL, BROWSER, PAGER) and no name a later release learns to
// read reaches it from the caller. A proxy and a trust store the caller names together would hand
// the token to whatever the proxy is, and could answer the guard's visibility read for GitHub, so
// a deployment whose proxy inspects TLS with its own CA installs that CA in the system's trust
// store, which gh and curl read by default. A caller that needs more of its environment names it
// beside this, with what reads it.
//
// heldReadInherits applies this predicate to its transport subset with DirectoryToken and an
// empty token. It does not read the directory token.
//
// `agent-secrets NAME -- command` puts the secrets broker's airlock proxy in HTTPS_PROXY and
// https_proxy, replacing what the caller had there, and the proxy reads TLS to every host NAME's
// grant binds, GitHub's among them for a GitHub secret, to put the real value in place of NAME's
// placeholder. Its URL's user is cipheraddr.AirlockProxyUser (cipheraddr.NamesAirlockProxy), a
// convention of agent-secrets' and no proof of whose proxy it is: a caller can write a URL with
// that user too, and then loses that proxy here. What is kept depends on source and token:
//
//   - For a gh directory's token that is no placeholder of the airlock's, where HTTPS_PROXY or
//     https_proxy names the airlock, no variable that names the airlock is kept, and neither is
//     ALL_PROXY or all_proxy. Where the machine's store does not hold the airlock's roots, and
//     agent-secrets writes a trust bundle the program is not given, the program cannot verify the
//     airlock, so every call through it failed, the guard's visibility read of a push's target
//     among them; where the store does hold them, the airlock would read that token. Without the
//     airlock curl would fall back to ALL_PROXY, checked against the NO_PROXY agent-secrets
//     rewrote to send GitHub to the airlock, which is a route the caller's own NO_PROXY may have
//     kept GitHub off. So the program connects to GitHub directly, or through an https proxy
//     variable that names another proxy. Where the deployment's only route out was a proxy, in
//     HTTPS_PROXY, which agent-secrets replaced, or in ALL_PROXY, which this leaves out, the call
//     fails on its connection.
//   - For a gh directory's token that is the airlock's placeholder (it starts with
//     cipheraddr.PlaceholderPrefix), where HTTPS_PROXY or https_proxy names the airlock, everything
//     the first paragraph names is kept, the airlock's proxy included, and SSL_CERT_FILE too. A
//     placeholder of a kind that sets its own placeholder_prefix opens with that prefix in place of
//     cipheraddr.PlaceholderPrefix, so it reads here as a token that is no placeholder: the program
//     leaves the airlock out, and GitHub answers it 401. The rule takes no kind's prefix: those
//     exist to look like real keys, for a client that checks a key's shape before it sends it, so a
//     rule that took them would give a real token the caller's SSL_CERT_FILE. A daemon run inside
//     an `agent-secrets` command hands its roles such directories. Only the airlock swaps a
//     placeholder for the real token, and a placeholder sent past it is a token GitHub refuses with
//     401, so the program must reach GitHub through the airlock and verify the airlock's
//     certificate, which an authority of agent-secrets' own signs, whose bundle agent-secrets names
//     in SSL_CERT_FILE. gh and curl each verify the airlock with SSL_CERT_FILE alone (measured
//     through a real airlock: curl 8.14.1 on OpenSSL 3.5.9 and gh were answered with it, and failed
//     verifying the airlock without it). GIT_SSL_CAINFO, which agent-secrets sets to the same
//     bundle, is kept too, for the git that gh starts (gh repo clone, gh pr checkout): git 2.47.3
//     on libcurl-gnutls failed verifying the airlock with SSL_CERT_FILE alone, and reached GitHub
//     with GIT_SSL_CAINFO; no other trust store is kept. ALL_PROXY and all_proxy are kept, as for
//     the caller's own token: with the airlock in an https proxy variable, curl reads ALL_PROXY for
//     no https URL, and gh never reads it, so it routes none of these programs' requests. Where no
//     proxy variable names the airlock, a placeholder keeps what every other directory token
//     keeps: there is no airlock to reach, and SSL_CERT_FILE then names no airlock's bundle.
//   - For the caller's own token everything the first paragraph names is kept, the airlock's
//     proxy included, and no trust store. The token is the caller's, and under `agent-secrets
//     GH_TOKEN` it is the airlock's placeholder, which only the airlock swaps for the real token;
//     a placeholder sent past it is a token GitHub refuses. Such a read works where the machine's
//     store holds the airlock's roots, where agent-secrets writes no trust bundle, and fails
//     verifying the airlock where it does not. token is not read for it: the placeholder rule
//     above is a gh directory's, so a placeholder in the caller's own token keeps what any
//     caller's token keeps.
//
// The predicate takes the name and the value apart, so a predicate of the earlier shape, which
// took a name or a whole entry, does not compile in its place. token is the token's own text,
// never a word of the caller's for it, so no caller can hand a token that is no placeholder the
// airlock's bundle; an empty token, as a caller that could not read one passes, is no placeholder.
func TokenChildKeeps(environ []string, source TokenSource, token string) func(name, value string) bool {
	airlocked := source == DirectoryToken && NamesAirlock(environ)
	placeholder := airlocked && strings.HasPrefix(token, cipheraddr.PlaceholderPrefix)
	return func(name, val string) bool {
		switch {
		case placeholder:
			return tokenChildNames[name] || name == "SSL_CERT_FILE" || name == "GIT_SSL_CAINFO"
		case !tokenChildNames[name]:
			return false
		case !airlocked:
			return true
		case name == "ALL_PROXY" || name == "all_proxy":
			return false
		}
		return !cipheraddr.NamesAirlockProxy(val)
	}
}

// NamesAirlock reports whether environ's HTTPS_PROXY or https_proxy, each as exec reads it (the
// last entry of its name wins), names the secrets broker's airlock proxy
// (cipheraddr.NamesAirlockProxy), as `agent-secrets NAME -- command` names it to a command whose
// NAME the broker holds back. TokenChildKeeps reads a gh directory's token only where it does, so
// a caller that must read that token from a file reads it only there (cmd/legion's ghChildKeeps).
func NamesAirlock(environ []string) bool {
	return cipheraddr.NamesAirlockProxy(value(environ, "HTTPS_PROXY")) || cipheraddr.NamesAirlockProxy(value(environ, "https_proxy"))
}

// tokenChildNames are the names TokenChildKeeps keeps, each by its whole name, as
// runtime/tmux's paneEnvAllowList lists the locale's.
var tokenChildNames = map[string]bool{
	"PATH": true, "HOME": true, "TMPDIR": true, "TERM": true, "TZ": true, "LANG": true,
	"LC_ADDRESS": true, "LC_ALL": true, "LC_COLLATE": true, "LC_CTYPE": true, "LC_IDENTIFICATION": true,
	"LC_MEASUREMENT": true, "LC_MESSAGES": true, "LC_MONETARY": true, "LC_NAME": true, "LC_NUMERIC": true,
	"LC_PAPER": true, "LC_TELEPHONE": true, "LC_TIME": true,
	"HTTPS_PROXY": true, "https_proxy": true, "HTTP_PROXY": true, "http_proxy": true,
	"ALL_PROXY": true, "all_proxy": true, "NO_PROXY": true, "no_proxy": true,
}

// curlTransportExits are curl's exit statuses for a read that got no answer (the EXIT CODES of
// curl's manual): 5 and 6, a proxy or a host whose name did not resolve; 7, no connection; 28, the
// --max-time bound ran out; 35, a TLS handshake that failed; 52, a server that sent nothing back;
// and 55 and 56, a connection that failed while curl sent or received.
var curlTransportExits = []int{5, 6, 7, 28, 35, 52, 55, 56}

// curlUnreached is whether a curl that exited exit, after it printed the HTTP status httpStatus,
// 0 for no status line, got no answer from GitHub: it exited with one of curlTransportExits and
// printed no status line. A curl that printed one heard GitHub, whatever its exit.
func curlUnreached(exit, httpStatus int) bool {
	return httpStatus == 0 && slices.Contains(curlTransportExits, exit)
}

// curlAnswer is what the curl read of slug answered. status is curl's exit status, stdout what it
// printed on standard output (the status line, the headers and the body, as --include prints
// them), and stderr its standard error, which only a failure quotes. An exit status of
// curlTransportExits with no status line printed is a *transportError; a curl that printed one
// heard GitHub, so its failure is refused, not read with ls-remote. A rate limit, read as
// rateLimitFrom reads gh's answer, is a *rateLimitError. GitHub's 404 is a *notFoundError. A 200
// whose body's visibility is public, private or internal, read as gh's is, is the answer. Anything
// else is an error.
func curlAnswer(status int, stdout, stderr, slug string) (Visibility, error) {
	body := visibilityBody(stdout)
	httpStatus, _ := responseHeaders(stdout)
	if status != 0 {
		if curlUnreached(status, httpStatus) {
			return "", &transportError{program: "curl", said: fmt.Sprintf("exit %d: %s", status, said(body, stderr))}
		}
		return "", fmt.Errorf("curl's read of repos/%s exited %d: %s", shownText(slug), status, said(body, stderr))
	}
	if limited := rateLimitFrom(stdout); limited != nil {
		return "", limited
	}
	if httpStatus == http.StatusNotFound {
		return "", &notFoundError{slug: slug}
	}
	if httpStatus != http.StatusOK {
		return "", fmt.Errorf("curl's read of repos/%s answered the status %d: %s", shownText(slug), httpStatus, said(body, stderr))
	}
	var answer struct {
		Visibility string `json:"visibility"`
	}
	if err := json.Unmarshal([]byte(body), &answer); err != nil {
		return "", fmt.Errorf("curl's read of repos/%s answered a body that is not JSON: %v", shownText(slug), err)
	}
	switch visibility := Visibility(strings.ToLower(strings.TrimSpace(answer.Visibility))); visibility {
	case Public, Private, Internal:
		return visibility, nil
	default:
		return "", fmt.Errorf("curl's read of repos/%s answered no visibility GitHub reports", shownText(slug))
	}
}

// ghToken is the token that gh sends with its reads of slug, which the curl read sends in gh's
// place. Where the caller's own token is the one gh sends (TokenOf), it is the caller's GH_TOKEN,
// else its GITHUB_TOKEN: gh sends either one first, in that order, and `legion gh` runs the
// guard's reads under it (cmd/legion's ghVisibilityRead). Else it is the password that `gh auth
// git-credential get` answers for the repository's URL.
//
// In a pod, that gh is `legion gh`. It answers this request before anything else (cmd/legion's
// runGh) with runGitCredential: it reads the hosts.yml of the bundle's directory for the repository
// (ghroute.DirFor), which is the directory it runs the guard's REST read with. For a repository of
// an owner the bundle holds a directory for, it runs no gh and makes no request, so it answers
// while gh's TLS cannot. The guard's visibility read of any other owner's repository is one
// `legion gh` refuses before gh runs, so that read never reaches this one
// (Guard.readUnservedOwner). The fork lookup (Guard.publicParentURL) does reach it, for every
// public GitHub destination. For an unserved owner's repository, `legion gh` answers the token of
// the fork's parent's or source's owner where the bundle holds one (cmd/legion's
// forkUpstreamDir), and otherwise no token: the lookup then fails with one line and refuses
// nothing (Guard.readParent).
// A real gh answers from its own
// configuration, which is what it authenticates the REST read with. A request through `legion gh`
// writes an `auth git-credential` line to its call log, as every credential request through it
// does.
//
// The token comes back on gh's standard output. That output is read apart from gh's standard
// error, and no error quotes it. A token that holds a line break, a carriage return included, is
// refused wherever it comes from: curl reads the header on its standard input a line at a time, so
// the token would put a header of its own on the request.
func (g *Guard) ghToken(ctx context.Context, slug string) (string, error) {
	base := g.base()
	if TokenOf(base) == CallersToken {
		for _, name := range []string{"GH_TOKEN", "GITHUB_TOKEN"} {
			switch token := value(base, name); {
			case token == "":
			case strings.ContainsAny(token, "\r\n"):
				return "", fmt.Errorf("%s holds a line break", name)
			default:
				return token, nil
			}
		}
	}
	var stderr bytes.Buffer
	status, printed, err := g.run(ctx, child{
		argv:   []string{"gh", "auth", "git-credential", "get"},
		stdin:  strings.NewReader("protocol=https\nhost=github.com\npath=" + slug + ".git\n\n"),
		stderr: &stderr,
	})
	if err != nil {
		return "", procgroup.Said(err, stderr.String())
	}
	if status != 0 {
		return "", fmt.Errorf("gh auth git-credential get exited %d: %s", status, said("", stderr.String()))
	}
	// git's credential protocol takes the last value of a key, as git itself reads gh's answer.
	token := ""
	for line := range strings.Lines(printed) {
		if password, ok := strings.CutPrefix(strings.TrimRight(line, "\r\n"), "password="); ok {
			token = password
		}
	}
	switch {
	case token == "":
		return "", errors.New("gh auth git-credential get answered no password")
	case strings.ContainsAny(token, "\r\n"):
		return "", errors.New("gh auth git-credential get answered a password that holds a line break")
	}
	return token, nil
}
