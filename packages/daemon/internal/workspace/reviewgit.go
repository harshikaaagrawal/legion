package workspace

import (
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/sjawhar/envoy/programfile"

	"github.com/sjawhar/legion/daemon/internal/runtime/shellprefix"
)

// A reviewer's git runs no program its repository or another role supplies: no diff
// driver's command or text conversion, no hook and no fsmonitor command. Each of those is a
// program a git configuration names, and a head reaches one in two ways. A repository the head
// commits below its root (a directory holding HEAD, objects/ and refs/, which git takes for a
// repository of its own) carries a configuration, attributes and hooks that every git run below
// that directory reads as its own. And a run of another role — the implementer's or the
// tester's, of the head's own code — writes the shared clone's configuration and hooks and the
// configuration files the roles of a machine share. The head's .gitattributes alone runs
// nothing: it names a driver, whose program only a configuration can name.
//
// So the reviewer's git reads its own clone, which no other role works in (ProvisionReviewClone),
// no global or system configuration (GIT_CONFIG_GLOBAL=/dev/null, GIT_CONFIG_NOSYSTEM=1), and
// core.fsmonitor off and core.hooksPath at /dev/null after every file, through GIT_CONFIG_COUNT
// (ReviewGitEnv) and, for the git the reviewer runs itself, as `-c` before the subcommand, after
// the caller's own: git takes the last `-c` of a name. /dev/null is the hooks directory the rest of
// the daemon pins (pinnedGitConfig): no hook is ever found under it, and no role can put one
// there. A diff, a log, a show, a format-patch, a whatchanged, a blame, an annotate and a reflog's
// show run with --no-ext-diff and --no-textconv, which no configuration can take back: every one
// but format-patch runs a driver's command or its text conversion by default (measured with git
// 2.43: diff runs the command, and log, show, whatchanged, blame and annotate the text conversion,
// and with git 2.47.3 `reflog -p` the text conversion), and format-patch takes both flags too. A
// reflog's show takes them after its own word show, where its options are, and a bare reflog,
// which is a show, after reflog; its list, exists, expire and delete take none, which they would
// read as their own words and fail on. A git that deprecates whatchanged (git 2.56.1 does) runs it
// only with --i-still-use-this, which git reads wherever it stands, so a reviewer that passes it
// keeps both flags in front of it; the reviewer's git adds no such option itself, and a bare
// whatchanged gets git's own refusal. A command of any subcommand that names --ext-diff or
// --textconv itself before a `--` is refused: after the reviewer's flags it would take them back,
// and a grep, a cat-file or a diff-tree that names --textconv runs the conversion, which none of
// them does by default (measured with git 2.47.3). A range-diff is refused too, and so is a
// format-patch that names --range-diff: the inner log of each takes no flag of its caller's (git
// 2.47.3 runs the conversion with both flags given). On the tmux runtime this is the shim
// InstallReviewGit writes, first on the reviewer's PATH; in a pod the image's git wrapper
// (packages/daemon/docker/git), first on every role's PATH, for LEGION_ROLE=reviewer. Both carry
// the one rule this file writes (reviewGitGlobalOptions, reviewerGitRules), which a test holds the
// wrapper to.
//
// What this leaves open: a git alias, which only a configuration defines and which neither the
// shim nor the wrapper reads, and a program git runs for some other setting (a filter, a pager,
// a credential helper, a difftool) that a repository the head commits names. On the tmux runtime
// every pane runs as the daemon's own user, so any role can rewrite the shim; there this is
// defence, not a boundary (config.go).

// reviewDiffCommands are the subcommands the reviewer's git runs with --no-ext-diff and
// --no-textconv right after the subcommand: every one that runs a diff driver's command or text
// conversion by default, and format-patch. A reflog's show takes them too, after its own word
// (reviewerGitRules).
var reviewDiffCommands = []string{"diff", "log", "show", "format-patch", "whatchanged", "blame", "annotate"}

// reviewGitGlobalOptions are the lines of the reviewer's git's scan for its subcommand that read
// git's own global options: those whose value is the next word (value=1), and the words that end
// git's options before any subcommand (break). The image's git wrapper holds them word for word.
const reviewGitGlobalOptions = `      -C | -c | --git-dir | --work-tree | --namespace | --config-env | --attr-source | --shallow-file) value=1 ;;
      --help | -h | --version | -v | --html-path | --man-path | --info-path) break ;;
      --exec-path=*) ;;
      --exec-path*) break ;;
`

// reviewerGitRules is the reviewer's git's rule once its scan found the subcommand, sub, and the
// ahead words in front of it, with each line after indent: only those words are rebuilt, each
// quoted for the eval at the end, which hands the rest of the list on as it came, so its cost does
// not grow with the square of the argument count; a command of reviewDiffCommands runs with
// --no-ext-diff and --no-textconv after its subcommand, and a reflog's show after its word show, a
// bare reflog after reflog and its list, exists, expire and delete with neither; a command of any
// subcommand that names --ext-diff or --textconv before a `--` is refused, and so are a range-diff
// and a format-patch that names --range-diff; and the command runs with `-c core.fsmonitor=false
// -c core.hooksPath=/dev/null` before its subcommand. The tmux shim runs it at the top level
// (reviewGitScript), and the image's git wrapper inside its reviewer's branch, two spaces in; a
// test holds the wrapper to it.
func reviewerGitRules(indent string) string {
	rules := `front=
while [ "$ahead" -gt 0 ]; do
  word=$1
  shift
  ahead=$((ahead - 1))
  quoted=
  while :; do
    case $word in
      *\'*)
        quoted=$quoted${word%%\'*}\'\\\'\'
        word=${word#*\'}
        ;;
      *) break ;;
    esac
  done
  front="$front '$quoted$word'"
done
shift
flags=
verb=
case $sub in
  ` + strings.Join(reviewDiffCommands, " | ") + `)
    flags='--no-ext-diff --no-textconv'
    ;;
  reflog)
    case ${1-} in
      show)
        verb=show
        shift
        flags='--no-ext-diff --no-textconv'
        ;;
      list | exists | expire | delete) ;;
      *) flags='--no-ext-diff --no-textconv' ;;
    esac
    ;;
  range-diff)
    echo "legion: a reviewer's git runs no range-diff: its inner log runs a text conversion no flag stops" >&2
    exit 2
    ;;
esac
for arg; do
  case $arg in
    --) break ;;
    --ext-diff | --textconv)
      echo "legion: a reviewer's git runs no diff driver or text conversion: refusing $sub $arg" >&2
      exit 2
      ;;
    --range-diff | --range-diff=*)
      if [ "$sub" = format-patch ]; then
        echo "legion: a reviewer's git runs no range-diff: its inner log runs a text conversion no flag stops" >&2
        exit 2
      fi
      ;;
  esac
done
eval "set -- $front"' -c core.fsmonitor=false -c core.hooksPath=/dev/null "$sub" '"$verb $flags"' "$@"'
exec "$real" "$@"
`
	var indented strings.Builder
	for _, line := range strings.SplitAfter(rules, "\n") {
		if line != "" && line != "\n" {
			indented.WriteString(indent)
		}
		indented.WriteString(line)
	}
	return indented.String()
}

// ReviewGitConfig is the configuration a reviewer's git reads after every file: the fsmonitor
// off, the hooks at /dev/null, and no automatic maintenance (noAutoMaintenance). The review clone
// is a repository of its own, so neither the shared clone's configuration nor the pins of
// provisioning's runner (pinnedGitConfig) reach the reviewer's git, and each fetch it runs, a lazy
// fetch of a tree or blob it first reads among them, would otherwise start `git maintenance run
// --auto`, whose `git gc --auto` repacks the clone and takes its ref locks while jj exports refs.
// `legion gh` keeps a caller's GIT_CONFIG pair that is one of these, whatever the caller's role
// (cmd/legion's ghChildGitConfig), so an entry added here reaches the git gh runs.
func ReviewGitConfig() [][2]string {
	return slices.Concat([][2]string{{"core.fsmonitor", "false"}, {"core.hooksPath", "/dev/null"}}, noAutoMaintenance)
}

// ReviewGitEnv is a reviewer's git environment, as NAME=value entries: no global and no system
// configuration (isolatedGitConfig), and pairs as GIT_CONFIG_COUNT, GIT_CONFIG_KEY_<n> and
// GIT_CONFIG_VALUE_<n>, which git reads after every configuration file, as it reads `-c`. A
// runtime that sets pairs of its own for every process passes them first and ReviewGitConfig
// last, so the reviewer's win.
func ReviewGitEnv(pairs [][2]string) []string {
	env := append(slices.Clone(isolatedGitConfig), "GIT_CONFIG_COUNT="+strconv.Itoa(len(pairs)))
	for i, pair := range pairs {
		index := strconv.Itoa(i)
		env = append(env, "GIT_CONFIG_KEY_"+index+"="+pair[0], "GIT_CONFIG_VALUE_"+index+"="+pair[1])
	}
	return env
}

// ReviewGitDir is where a tmux daemon installs its reviewers' git (InstallReviewGit), under its
// state directory.
func ReviewGitDir(stateDir string) string { return filepath.Join(stateDir, "review-git") }

// ReviewGit is a tmux reviewer's git: Bin, the directory whose git is the shim InstallReviewGit
// wrote.
type ReviewGit struct {
	Bin string
}

// InstallReviewGit writes the reviewer's git shim at dir/bin/git and answers it. Every reviewer
// launch of the daemon runs it, so a shim a reviewer edited is gone at the next launch. The shim
// is written to a new temporary name and renamed over the old one, so a launch beside a running
// reviewer never leaves that reviewer half a script, and it is written under the fork lock
// (programfile.Write), so no child the daemon starts meanwhile holds it open when a pane runs it.
func InstallReviewGit(dir string) (ReviewGit, error) {
	git := ReviewGit{Bin: filepath.Join(dir, "bin")}
	if err := os.MkdirAll(git.Bin, 0o700); err != nil {
		return ReviewGit{}, fmt.Errorf("make the reviewer's git directory: %w", err)
	}
	staged := filepath.Join(git.Bin, ".git-"+rand.Text())
	defer func() { _ = os.Remove(staged) }()
	err := programfile.Write(staged, os.O_EXCL, 0o700, strings.NewReader(reviewGitScript(git.Bin)))
	if err == nil {
		err = os.Rename(staged, filepath.Join(git.Bin, "git"))
	}
	if err != nil {
		return ReviewGit{}, fmt.Errorf("write the reviewer's git: %w", err)
	}
	return git, nil
}

// Env is a tmux reviewer's environment for its git: PATH, which is path with the shim's directory
// first, exactly once, and ReviewGitEnv of base and then ReviewGitConfig.
func (g ReviewGit) Env(path string, base [][2]string) map[string]string {
	kept := slices.DeleteFunc(filepath.SplitList(path), func(dir string) bool { return dir == g.Bin })
	env := map[string]string{"PATH": strings.Join(append([]string{g.Bin}, kept...), string(filepath.ListSeparator))}
	for _, entry := range ReviewGitEnv(slices.Concat(base, ReviewGitConfig())) {
		name, value, _ := strings.Cut(entry, "=")
		env[name] = value
	}
	return env
}

// reviewGitScript is the shim: it runs the first git on PATH after bin, the directory it is in,
// under the reviewer's rule (reviewerGitRules), finding the subcommand as the image's git wrapper
// does (reviewGitGlobalOptions). Only an absolute entry of PATH is read, so a git in the directory
// a command runs in — the head's checkout — is never the one it runs.
func reviewGitScript(bin string) string {
	return `#!/bin/sh
# A reviewer's git on the tmux runtime, written by the Legion daemon
# (packages/daemon/internal/workspace/reviewgit.go, which says what it is for).
set -u
bin=` + shellprefix.Literal(bin) + `

real=
after=0
IFS=:
set -f
for dir in $PATH; do
  case $dir in
    "$bin") after=1; continue ;;
    /*) ;;
    *) continue ;;
  esac
  if [ "$after" -eq 1 ] && [ -f "$dir/git" ] && [ -x "$dir/git" ]; then
    real=$dir/git
    break
  fi
done
set +f
unset IFS
if [ -z "$real" ]; then
  echo "legion: no git on PATH after $bin, the reviewer's git that runs it" >&2
  exit 127
fi

value=0
ahead=0
sub=
for arg; do
  if [ "$value" -eq 1 ]; then
    value=0
  else
    case $arg in
` + reviewGitGlobalOptions + `      -*) ;;
      *) sub=$arg; break ;;
    esac
  fi
  ahead=$((ahead + 1))
done
if [ -z "$sub" ]; then
  exec "$real" "$@"
fi

` + reviewerGitRules("")
}
