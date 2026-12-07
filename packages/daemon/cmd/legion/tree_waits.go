package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	legionclaim "github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/procgroup"
	"github.com/sjawhar/legion/daemon/internal/programbound"
)

const treeParentLimit = 12

var (
	treeIssueKey = regexp.MustCompile(`^[A-Z][A-Z0-9]*-[1-9][0-9]*$`)
	treeComment  = regexp.MustCompile(`^dispatch://([^/]+)/comment/([a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12})$`)
	treePRURL    = regexp.MustCompile(`^https://github\.com/([^/]+/[^/]+)/pull/([1-9][0-9]*)$`)
	treeHead     = regexp.MustCompile(`^[a-f0-9]{40}$`)
	treeReadTime = 15 * time.Second
	treeRunTime  = 45 * time.Second
)

func init() { programbound.Register(&treeReadTime, &treeRunTime) }

func newTreeWaitsCommand(stdout io.Writer) *cobra.Command {
	var compare, prURL string
	cmd := &cobra.Command{
		Use:   "tree-waits <tree> <delivery> <dispatch-comment>",
		Short: "read evidence of waits on a selected delivery issue using your existing access",
		Long: "Read the delivery issue's recorded direct prerequisites and the pull request you select with --pr. " +
			"Missing evidence is unknown, not clear. This command does not infer a critical path or verify production delivery.",
		Args: exactWords(3, "a tree, a delivery issue, and a Dispatch comment reference"),
		RunE: func(cmd *cobra.Command, args []string) error {
			root, delivery, ref := args[0], args[1], args[2]
			if !treeIssueKey.MatchString(root) || !treeIssueKey.MatchString(delivery) {
				return usageError{errors.New("use full Dispatch issue keys for the tree and delivery")}
			}
			if compare == delivery || cmd.Flags().Changed("compare") && !treeIssueKey.MatchString(compare) {
				return usageError{errors.New("--compare needs a Dispatch issue key other than the delivery issue")}
			}
			parts := treeComment.FindStringSubmatch(ref)
			if parts == nil || parts[1] != root && parts[1] != delivery {
				return usageError{errors.New("use a full dispatch://KEY/comment/UUID reference on the tree or delivery issue")}
			}
			var pr *treePull
			if cmd.Flags().Changed("pr") {
				pr = parseTreePull(prURL)
				if pr == nil {
					return usageError{errors.New("--pr needs a full GitHub pull request URL")}
				}
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), programbound.Of(&treeRunTime))
			defer cancel()
			q := treeWaitQuery{ctx: ctx, issues: make(map[string]*treeIssue), sources: make(map[string]treeSource)}
			encoder := json.NewEncoder(stdout)
			encoder.SetIndent("", "  ")
			return encoder.Encode(q.report(root, delivery, ref, parts[1], parts[2], compare, pr))
		},
	}
	cmd.Flags().StringVar(&compare, "compare", "", "check recorded direct links to another issue in the tree")
	cmd.Flags().StringVar(&prURL, "pr", "", "read GitHub waits on this pull request, not the issue's latest pull request")
	return cmd
}

type treeSource struct {
	Link   string    `json:"link"`
	State  string    `json:"state"`
	ReadAt time.Time `json:"read_at"`
	Reason string    `json:"reason,omitempty"`
}

type treeIssue struct {
	Key          string               `json:"key"`
	Parent       json.RawMessage      `json:"parent"`
	Status       string               `json:"status"`
	Title        string               `json:"title"`
	BlockedBy    []string             `json:"blocked_by"`
	ResolvedRepo string               `json:"resolved_repo"`
	Links        []dispatch.IssueLink `json:"external_links"`
}

type treePull struct {
	repo   ghrepo.Repository
	url    string
	number int
}

func parseTreePull(ref string) *treePull {
	m := treePRURL.FindStringSubmatch(ref)
	if m == nil {
		return nil
	}
	repo, err := ghrepo.Parse("pull request repository", m[1])
	if err != nil {
		return nil
	}
	n, err := strconv.Atoi(m[2])
	if err != nil {
		return nil
	}
	return &treePull{repo: repo, url: ref, number: n}
}

type treeFinding struct {
	State   string   `json:"state"`
	Sources []string `json:"sources"`
	Reason  string   `json:"reason,omitempty"`
}

type treeDependency struct {
	Issue  string `json:"issue"`
	State  string `json:"state"`
	Status string `json:"status,omitempty"`
	Source string `json:"source"`
}

type treeComparison struct {
	Issue    string   `json:"issue"`
	Relation string   `json:"relation"`
	Sources  []string `json:"sources"`
	Limit    string   `json:"limit"`
	Reason   string   `json:"reason,omitempty"`
}

type treeWaitReport struct {
	Tree         string                `json:"tree"`
	Delivery     string                `json:"delivery_issue"`
	Membership   string                `json:"membership"`
	ResultSource string                `json:"result_source"`
	ResultTitle  string                `json:"result_title,omitempty"`
	Head         string                `json:"head,omitempty"`
	Wait         treeFinding           `json:"wait"`
	Dependencies []treeDependency      `json:"dependencies"`
	Comparison   *treeComparison       `json:"comparison,omitempty"`
	Sources      map[string]treeSource `json:"sources"`
}

type treeWaitQuery struct {
	ctx     context.Context
	issues  map[string]*treeIssue
	sources map[string]treeSource
}

func treeWaitLink(key string) string { return "dispatch://" + key }

func (q *treeWaitQuery) read(name, link string, dst any, valid func() bool, tool string, args ...string) bool {
	s := treeSource{Link: link, State: "unknown", ReadAt: time.Now().UTC()}
	defer func() { q.sources[name] = s }()
	ctx, cancel := context.WithTimeout(q.ctx, programbound.Of(&treeReadTime))
	defer cancel()
	if ctx.Err() != nil {
		s.Reason = "read deadline ended"
		return false
	}
	cmd := exec.CommandContext(ctx, tool, args...)
	if tool == "gh" {
		deadline, _ := ctx.Deadline()
		cmd.Env = append(cmd.Environ(), ghDeadlineVar+"="+strconv.FormatInt(deadline.UnixMilli(), 10))
	}
	killed := procgroup.Configure(cmd)
	var output bytes.Buffer
	cmd.Stdout = &output
	if err := procgroup.Run(cmd, procgroup.NoReaper); err != nil {
		s.Reason = tool + " could not read the record"
		if killed() {
			s.Reason = "read deadline ended"
		} else if ending := procgroup.Ended(err).String(); ending != "" {
			s.Reason += " (" + ending + ")"
		}
		return false
	}
	if json.Unmarshal(output.Bytes(), dst) != nil || !valid() {
		s.Reason = "missing, incomplete, or mismatched record"
		return false
	}
	s.State = "read"
	return true
}

func (q *treeWaitQuery) issue(key string) *treeIssue {
	if i, ok := q.issues[key]; ok {
		return i
	}
	i := new(treeIssue)
	if !q.read("issue:"+key, treeWaitLink(key), i, func() bool { return i.Key == key },
		"dispatch", "api", "--path", "/api/v1/issues/"+key) {
		i = nil
	}
	q.issues[key] = i
	return i
}

func (q *treeWaitQuery) membership(root, key string) (state, reason string) {
	var seen [treeParentLimit]string
	for n := range seen {
		if slices.Contains(seen[:n], key) {
			return "unknown", "the parent chain contains a cycle"
		}
		seen[n] = key
		i := q.issue(key)
		if i == nil {
			return "unknown", "an issue in the parent chain could not be read"
		}
		if key == root {
			return "verified", ""
		}
		if string(i.Parent) == "null" {
			return "outside_tree", "the parent chain ends before reaching the selected tree"
		}
		if json.Unmarshal(i.Parent, &key) != nil || !treeIssueKey.MatchString(key) {
			return "unknown", "an issue in the parent chain has no valid parent key"
		}
	}
	return "unknown", fmt.Sprintf("cannot verify tree membership after reading the limit of %d issue records", treeParentLimit)
}

func (q *treeWaitQuery) report(root, delivery, ref, noteIssue, noteID, compare string, pr *treePull) treeWaitReport {
	out := treeWaitReport{Tree: root, Delivery: delivery, ResultSource: ref, Sources: q.sources, Dependencies: []treeDependency{},
		Wait: treeFinding{State: "unknown", Sources: []string{treeWaitLink(delivery), ref}}}
	var reason string
	out.Membership, reason = q.membership(root, delivery)
	if out.Membership != "verified" {
		out.Wait.Reason = reason
		return out
	}
	var note struct {
		Comment struct {
			ID      string          `json:"id"`
			Issue   string          `json:"issue_key"`
			Body    string          `json:"body"`
			Deleted json.RawMessage `json:"deleted_at"`
		} `json:"comment"`
	}
	if !q.read("result", ref, &note, func() bool {
		c := note.Comment
		return c.ID == noteID && c.Issue == noteIssue && string(c.Deleted) == "null" && strings.TrimSpace(c.Body) != ""
	}, "dispatch", "api", "--path", "/api/v1/comments/"+noteID) {
		out.Wait.Reason = "cannot verify the selected result record"
		return out
	}
	target := q.issue(delivery)
	out.ResultTitle = target.Title
	if !treeDependenciesKnown(target) || target.Status == "" {
		out.Wait.Reason = "the delivery issue's status or recorded prerequisites are incomplete"
		return out
	}
	if compare != "" {
		out.Comparison = q.compare(root, target, compare)
	}
	if target.Status == "done" {
		out.Wait.Reason = "the issue is marked done; this read does not verify delivery"
		return out
	}
	var open []string
	incomplete := false
	seen := make(map[string]bool)
	for _, key := range target.BlockedBy {
		if seen[key] {
			continue
		}
		seen[key] = true
		d := treeDependency{Issue: key, State: "unknown", Source: treeWaitLink(key)}
		if dep := q.issue(key); dep != nil && dep.Status != "" {
			d.Status, d.State = dep.Status, "open"
			if dep.Status == "done" {
				d.State = "done"
			} else {
				open = append(open, d.Source)
			}
		} else {
			incomplete = true
		}
		out.Dependencies = append(out.Dependencies, d)
	}
	if len(open) > 0 {
		out.Wait = treeFinding{State: "recorded_prerequisites_open", Sources: append([]string{treeWaitLink(delivery)}, open...)}
		if incomplete {
			out.Wait.Reason = "other prerequisite records could not be read"
		}
		return out
	}
	if incomplete {
		out.Wait.Reason = "one or more prerequisite records could not be read"
		return out
	}
	if pr == nil {
		out.Wait.Reason = "no open direct prerequisite found and no pull request selected"
		return out
	}
	q.pullWait(pr, target, &out)
	return out
}

func treeDependenciesKnown(i *treeIssue) bool {
	if i == nil || i.BlockedBy == nil {
		return false
	}
	for _, key := range i.BlockedBy {
		if !treeIssueKey.MatchString(key) {
			return false
		}
	}
	return true
}

func (q *treeWaitQuery) compare(root string, target *treeIssue, key string) *treeComparison {
	out := &treeComparison{Issue: key, Relation: "unknown", Sources: []string{treeWaitLink(target.Key), treeWaitLink(key)},
		Limit: "This checks direct recorded links, not indirect or unrecorded dependencies."}
	if state, reason := q.membership(root, key); state != "verified" {
		out.Reason = reason
		return out
	}
	if slices.Contains(target.BlockedBy, key) {
		out.Relation = "recorded_direct_prerequisite"
	} else if other := q.issue(key); treeDependenciesKnown(other) {
		out.Relation = "not_a_recorded_direct_prerequisite"
		if slices.Contains(other.BlockedBy, target.Key) {
			out.Relation = "downstream"
		}
	}
	return out
}

func (q *treeWaitQuery) github(name, link, endpoint string, dst any, valid func() bool, paged bool) bool {
	args := []string{"api", "--method", "GET", endpoint}
	if paged {
		args = append(args, "--paginate", "--slurp")
	}
	return q.read(name, link, dst, valid, "gh", args...)
}

func (q *treeWaitQuery) pullWait(link *treePull, issue *treeIssue, out *treeWaitReport) {
	out.Wait.Reason = "no verified wait in the sources read; this does not mean the result is clear"
	repo, prURL := link.repo.String(), link.url
	endpoint := "repos/" + repo
	var pr struct {
		Number         int    `json:"number"`
		URL            string `json:"html_url"`
		State          string `json:"state"`
		Merged         *bool  `json:"merged"`
		Mergeable      *bool  `json:"mergeable"`
		MergeableState string `json:"mergeable_state"`
		Head           struct {
			SHA, Ref string
			Repo     struct {
				FullName string `json:"full_name"`
			} `json:"repo"`
		} `json:"head"`
		Base struct {
			Ref  string `json:"ref"`
			Repo struct {
				FullName string `json:"full_name"`
			} `json:"repo"`
		} `json:"base"`
	}
	if !q.github("pull_request", prURL, endpoint+"/pulls/"+strconv.Itoa(link.number), &pr, func() bool {
		return pr.Number == link.number && strings.EqualFold(pr.URL, prURL) && pr.Merged != nil &&
			(pr.State == "open" || pr.State == "closed") && treeHead.MatchString(pr.Head.SHA)
	}, false) {
		out.Wait.Reason = "the selected pull request could not be verified"
		return
	}
	key, namesIssue := legionclaim.BranchIssue(pr.Head.Ref)
	linked := slices.ContainsFunc(issue.Links, func(l dispatch.IssueLink) bool {
		return strings.EqualFold(l.URL, prURL)
	})
	ownBranch := namesIssue && strings.EqualFold(repo, issue.ResolvedRepo) &&
		strings.EqualFold(repo, pr.Head.Repo.FullName) && strings.EqualFold(repo, pr.Base.Repo.FullName)
	out.Wait.Sources = append(out.Wait.Sources, prURL)
	if namesIssue && key != issue.Key || !linked && !ownBranch {
		out.Wait.Reason = "the selected pull request is not verified as work for this issue"
		return
	}
	out.Head = pr.Head.SHA
	if *pr.Merged {
		out.Wait.Reason = "the pull request merged; production delivery is not verified"
		return
	}
	if pr.State != "open" || pr.Mergeable == nil {
		return
	}
	if !*pr.Mergeable && pr.MergeableState == "dirty" {
		out.Wait.State, out.Wait.Reason = "confirmed_merge_conflict", "GitHub reports a conflict on the current head"
		return
	}
	if !*pr.Mergeable || !strings.EqualFold(pr.Base.Repo.FullName, repo) || pr.Base.Ref == "" || pr.Base.Ref == "." || pr.Base.Ref == ".." {
		return
	}
	q.pendingCheck(endpoint, repo, pr.Base.Ref, pr.Head.SHA, out)
}

func (q *treeWaitQuery) pendingCheck(endpoint, repo, base, head string, out *treeWaitReport) {
	basePath := endpoint + "/rules/branches/" + url.PathEscape(base)
	checkPath := endpoint + "/commits/" + head + "/check-runs"
	rulesURL, checkURL := "https://api.github.com/"+basePath, "https://github.com/"+repo+"/commit/"+head+"/checks"
	var rulePages [][]struct {
		Type       string `json:"type"`
		Parameters struct {
			Checks []struct {
				Name  string `json:"context"`
				AppID int64  `json:"integration_id"`
			} `json:"required_status_checks"`
		} `json:"parameters"`
	}
	if !q.github("base_rules", rulesURL, basePath+"?per_page=100", &rulePages, func() bool { return len(rulePages) != 0 }, true) {
		return
	}
	out.Wait.Sources = append(out.Wait.Sources, rulesURL)
	required := make(map[string][]int64)
	for _, page := range rulePages {
		for _, rule := range page {
			if rule.Type != "required_status_checks" {
				continue
			}
			for _, c := range rule.Parameters.Checks {
				if c.Name != "" && c.AppID > 0 {
					required[c.Name] = append(required[c.Name], c.AppID)
				}
			}
		}
	}
	if len(required) == 0 {
		return
	}
	var pages []struct {
		Total  *int `json:"total_count"`
		Checks []struct {
			ID     int64              `json:"id"`
			Name   string             `json:"name"`
			Head   string             `json:"head_sha"`
			Status string             `json:"status"`
			URL    string             `json:"html_url"`
			App    struct{ ID int64 } `json:"app"`
		} `json:"check_runs"`
	}
	if !q.github("head_checks", checkURL, checkPath+"?per_page=100&filter=latest", &pages, func() bool {
		if len(pages) == 0 || pages[0].Total == nil {
			return false
		}
		ids := make(map[int64]bool)
		for _, p := range pages {
			if p.Total == nil || *p.Total != *pages[0].Total || p.Checks == nil {
				return false
			}
			for _, c := range p.Checks {
				if c.Head != head || c.ID <= 0 || ids[c.ID] {
					return false
				}
				ids[c.ID] = true
			}
		}
		return len(ids) == *pages[0].Total
	}, true) {
		return
	}
	out.Wait.Sources = append(out.Wait.Sources, checkURL)
	type checkKey struct {
		name string
		app  int64
	}
	matches := make(map[checkKey]int)
	for _, page := range pages {
		for _, c := range page.Checks {
			if slices.Contains(required[c.Name], c.App.ID) {
				matches[checkKey{c.Name, c.App.ID}]++
			}
		}
	}
	for _, page := range pages {
		for _, c := range page.Checks {
			switch matches[checkKey{c.Name, c.App.ID}] {
			case 0:
				continue
			case 1:
			default:
				if out.Wait.State == "unknown" {
					out.Wait.Reason = "more than one check run matches the required name and App on this head"
				}
				continue
			}
			switch c.Status {
			case "queued", "in_progress", "pending", "waiting", "requested":
			default:
				continue
			}
			out.Wait.State, out.Wait.Reason = "required_check_pending", "an App-bound required check is pending on the current head"
			prefix := "https://github.com/" + repo + "/actions/runs/"
			if strings.HasPrefix(c.URL, prefix) && treeJobPath.MatchString(strings.TrimPrefix(c.URL, prefix)) && !slices.Contains(out.Wait.Sources, c.URL) {
				out.Wait.Sources = append(out.Wait.Sources, c.URL)
			}
		}
	}
}

var treeJobPath = regexp.MustCompile(`^[1-9][0-9]*/job/[1-9][0-9]*$`)
