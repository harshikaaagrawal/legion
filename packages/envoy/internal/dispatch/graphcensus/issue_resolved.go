package graphcensus

import (
	"context"
	"fmt"

	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// IssueResolvedRow is one issue's row of issue_resolved, or what the walks resolve for it: its
// repository and whether that walk ran out of depth, its priority and the issue it comes from,
// and the owner of its component attachment. A null is the empty string, for the report.
type IssueResolvedRow struct {
	IssueKey       string
	Repo           string
	RepoTooDeep    bool
	Priority       string
	PrioritySource string
	ComponentOwner string
}

func (d IssueResolvedRow) censusFields() string {
	return fmt.Sprintf("issue=%s repo=%q repo_too_deep=%t priority=%q priority_source=%q component_owner=%q",
		d.IssueKey, d.Repo, d.RepoTooDeep, d.Priority, d.PrioritySource, d.ComponentOwner)
}

// IssueResolvedReport is the census of issue_resolved against the walks up each issue's parent
// chain, taken in one read-only repeatable-read transaction so both sides read one snapshot.
type IssueResolvedReport = tableWalkReport[IssueResolvedRow]

// issueResolvedCensus is the census of issue_resolved against what each issue resolves by the
// walks the listing climbs (api/issue_queries.go's walking texts), each by its own text over one
// refs.IssueChainTerm up the chain of every issue: refs.IssueRepoTermsOn and
// refs.IssuePriorityTermsOn, read by refs' own columns and join, and the component owner by refs'
// one component-owner rule (refs.IssueComponentOwnerTerms over refs.IssueComponentChainOn), the
// terms api's issueComponentsTermsOn splice. Every walk is bounded by refs.IssueDepthCap (32). Each
// side's digest writes a null field as \N and reads the rows in issue_key order under collate "C".
var issueResolvedCensus = tableWalkCensus{
	table: "issue_resolved",
	terms: refs.IssueChainTerm("census_chain", "issues i") + `,
` + refs.IssueRepoTermsOn("census_chain") + `,
` + refs.IssuePriorityTermsOn("census_chain") + `,
` + refs.IssueComponentOwnerTerms(refs.IssueComponentChainOn("census_chain"), false),
	walk: `select i.key as issue_key,
	       repo.owned as repo,
	       ` + refs.IssueRepoTooDeep + ` as repo_too_deep,
	       ` + refs.IssuePriorityResolved + ` as priority,
	       ` + refs.IssuePrioritySource + ` as priority_source,
	       comp_owner.owner_key as component_owner
	from issues i
	left join repo on repo.key = i.key
	` + refs.IssuePriorityJoin + `
	left join comp_owner on comp_owner.key = i.key`,
	keys:   []string{"issue_key"},
	values: []string{"repo", "repo_too_deep", "priority", "priority_source", "component_owner"},
	digest: `issue_key, coalesce(repo, '\N'), repo_too_deep::text, coalesce(priority::text, '\N'),
		       coalesce(priority_source, '\N'), coalesce(component_owner, '\N')`,
	sample: `issue_key, coalesce(repo, ''), repo_too_deep, coalesce(priority::text, ''),
		       coalesce(priority_source, ''), coalesce(component_owner, '')`,
}

// CensusIssueResolved compares issue_resolved against the walks up each issue's parent chain on
// database, in one repeatable-read read-only transaction (issueResolvedCensus). Zero differences
// means the projection equals its sources, counted and digested.
func CensusIssueResolved(ctx context.Context, database *store.Store) (*IssueResolvedReport, error) {
	return censusTableWalk[IssueResolvedRow](ctx, database, issueResolvedCensus)
}
