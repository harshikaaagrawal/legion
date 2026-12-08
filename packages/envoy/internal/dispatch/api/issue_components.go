package api

import (
	"context"
	"encoding/json"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/text"
)

// componentsInput is the decoded `components` field of an issue write. Mode "inherit" deletes
// the issue's own row (the default state); "explicit" replaces it with IDs; "none" records a
// Reason the issue is not architectural.
type componentsInput struct {
	Mode   string
	IDs    []string
	Reason string
}

// issueComponentsInput is the object the `components` field of an issue write holds: the shape
// createIssueInput and updateIssueInput both carry as json.RawMessage, so absent and explicit
// null stay apart (parseIssueComponents).
type issueComponentsInput struct {
	Mode   *string   `json:"mode" required:"true"`
	IDs    *[]string `json:"ids"`
	Reason *string   `json:"reason"`
}

// parseIssueComponents decodes the tri-state `components` field of an issue write. Absent →
// (nil, false): leave it alone. JSON null or {"mode":"inherit"} → back to inheriting.
// {"mode":"explicit","ids":[...]} needs one or more bare component ids (`web`, `daemon`);
// {"mode":"none","reason":"..."} needs a non-blank reason. Anything else → 400 COMPONENTS_INPUT.
func parseIssueComponents(raw json.RawMessage) (*componentsInput, bool, error) {
	if len(raw) == 0 {
		return nil, false, nil
	}
	if strings.TrimSpace(string(raw)) == "null" {
		return &componentsInput{Mode: "inherit"}, true, nil
	}
	var input issueComponentsInput
	if err := json.Unmarshal(raw, &input); err != nil || input.Mode == nil {
		return nil, true, errorf(apicode.ComponentsInput, "components must be null or an object with mode inherit, explicit, or none")
	}
	parsed := &componentsInput{Mode: strings.TrimSpace(*input.Mode)}
	switch parsed.Mode {
	case "inherit":
		return parsed, true, nil
	case "explicit":
		if input.IDs == nil || len(*input.IDs) == 0 {
			return nil, true, errorf(apicode.ComponentsInput, "components.ids must name at least one component for mode explicit")
		}
		if len(*input.IDs) > contracts.MaxIssueComponents {
			return nil, true, countExceededError(apicode.ComponentsInput, "components.ids", len(*input.IDs), contracts.MaxIssueComponents)
		}
		seen := make(map[string]struct{}, len(*input.IDs))
		for _, raw := range *input.IDs {
			id := strings.TrimSpace(raw)
			if !text.IsComponentID(id) {
				return nil, true, errorf(apicode.ComponentsInput, "%q is not a component id (a lowercase slug such as web or dispatch-server)", raw)
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			parsed.IDs = append(parsed.IDs, id)
		}
		sort.Strings(parsed.IDs)
		return parsed, true, nil
	case "none":
		if input.Reason == nil || strings.TrimSpace(*input.Reason) == "" {
			return nil, true, errorf(apicode.ComponentsInput, "components.reason must say why the issue is not architectural for mode none")
		}
		parsed.Reason = strings.TrimSpace(*input.Reason)
		return parsed, true, nil
	}
	return nil, true, errorf(apicode.ComponentsInput, "components.mode must be inherit, explicit, or none")
}

// writeIssueComponents replaces the issue's own attachment row inside tx. For mode explicit
// every id must be a component of the issue's project that is not external; the 400 names each
// id that is unknown (never imported, or retired by a re-import) and each that is external.
//
// Mode inherit deletes the row, whose members go with it (on delete cascade). Modes explicit and
// none write the row as one statement: it clears the old members and upserts the row on its key,
// setting created_at and updated_at to the statement's now() as a fresh insert's defaults do, so
// the row and its members are what a delete and an insert would leave
// (TestAComponentsEditLeavesTheRowsADeleteAndInsertLeft). The row is updated in place rather than
// deleted and inserted because an edit that keeps a row, explicit or none to either, moves no
// owner: an update of the row's mode or reason fires none of issue_resolved's triggers
// (20261205103101), so such an edit recomputes no subtree, where a delete and an insert would each
// recompute it under the lock every write of the projections takes
// (TestAComponentsEditThatKeepsItsRowRecomputesNoSubtree).
func writeIssueComponents(ctx context.Context, tx pgx.Tx, key, project string, input componentsInput) error {
	if input.Mode == "explicit" {
		rows, err := tx.Query(ctx, `select id, external from components where project_key = $1 and id = any($2)`, project, input.IDs)
		if err != nil {
			return err
		}
		defer rows.Close()
		present := make(map[string]bool, len(input.IDs))
		for rows.Next() {
			var id string
			var external bool
			if err := rows.Scan(&id, &external); err != nil {
				return err
			}
			present[id] = external
		}
		if err := rows.Err(); err != nil {
			return err
		}
		var unknown, external []string
		for _, id := range input.IDs {
			isExternal, ok := present[id]
			switch {
			case !ok:
				unknown = append(unknown, id)
			case isExternal:
				external = append(external, id)
			}
		}
		if len(unknown) > 0 {
			return errorf(apicode.ComponentsInput, "%s has no component %s in its current architecture model", project, strings.Join(unknown, ", "))
		}
		if len(external) > 0 {
			return errorf(apicode.ComponentsInput, "external components cannot be attached: %s", strings.Join(external, ", "))
		}
	}
	if input.Mode == "inherit" {
		_, err := tx.Exec(ctx, `delete from issue_components where issue_key = $1`, key)
		return err
	}
	var reason any
	if input.Mode == "none" {
		reason = input.Reason
	}
	if _, err := tx.Exec(ctx, `
		with cleared as (delete from issue_component_members where issue_key = $1)
		insert into issue_components (issue_key, mode, reason) values ($1, $2, $3)
		on conflict (issue_key) do update set mode = excluded.mode, reason = excluded.reason,
			created_at = excluded.created_at, updated_at = excluded.updated_at
	`, key, input.Mode, reason); err != nil {
		return err
	}
	if input.Mode == "explicit" {
		if _, err := tx.Exec(ctx, `
			insert into issue_component_members (issue_key, project_key, component_id)
			select $1, $2, unnest($3::text[])
		`, key, project, input.IDs); err != nil {
			return err
		}
	}
	return nil
}

// issueComponentsTerms resolve the effective attachment of every issue of `subjects`, the
// one-column term of issue keys each statement that splices these defines before them: for each
// of those issues the nearest issue of its own project on its parent chain (itself first) with an
// issue_components row of either mode, that row's members split into ids still in the project's
// component model and ids a re-import retired. The walk carries the subject's project and climbs
// only to a parent of that project, so it ends at the first ancestor of another project as at a
// root: component ids belong to one project's model, and a parent of another project passes on
// no attachment. One walk climbs every subject's chain together and one grouped
// read splits every owner's members, so a listing pays one set of joins rather than a walk and
// two subqueries per row; `comp` holds a row for each issue an ancestor chose for, and
// issueComponentsJoin leaves the columns null for an issue none chose for, as the per-row lateral
// this replaced did. The walk climbs with `union all` bounded by parentDepthCap, like
// refs.IssueRepoTerms, so it terminates even if a raced reparent ever commits a cycle: a row carries
// its depth, so no two rows of one chain are equal and `union`'s distinct step would remove
// nothing. These terms walk on their own (issueComponentsWalk); the listing reads the same rows
// from the one walk its other values share instead (issueComponentsTermsOn).
var issueComponentsTerms = issueComponentsTermsWith(issueComponentsWalk, false)

// issueComponentsTermsWith are issueComponentsTerms with chain as their walk, the term comp_chain:
// issueComponentsWalk, or refs.IssueComponentChainOn a walk the statement shares, and comp_owner
// over it by refs' one component-owner rule (refs.IssueComponentOwnerTerms). It writes both forms
// of the terms, and byteOrder picks one; the two answer the same rows:
//
//   - byteOrder false, the collated form: comp_owner sorts the subjects' keys under the database's
//     collation, and comp joins each owner to its members and groups them by the owner's row. Every
//     statement but the listing's takes it. The issue read (issueRowStatement, and
//     issueRowStatementAtCut through issueComponentsTermsAtCut) takes it for the reason below. The
//     read of several issues (issueRowsStatement), the architecture tree and the delivery
//     timeline's issue facts sort many keys, so that reason does not cover them: they keep the
//     collated form, and the byte order is unmeasured on them.
//   - byteOrder true, the byte-order form, which the listing's statements take (issueListingQuery:
//     every listing of /api/v1 and /api/v2, pinned or not, paged or not, and at a cut): comp_owner
//     sorts the keys in byte order (collate "C"), comp_members groups the members of those owners
//     alone by owner key in byte order, and comp joins each owner to its group. comp_owner is read
//     twice here, by comp_members and by comp, so Postgres materializes it, one store for the
//     statement, as is wanted: inlined, its distinct on would run twice.
//
// The answers are the same because the database's collation is deterministic: two keys are equal
// under it exactly when their bytes are, so each subject's rows of the walk, and so its owner, are
// the same in either order, and each array still sorts its ids under the collation (`order by
// m.component_id`). What the order changes is the cost of the sorts: under a collation such as
// en_US every comparison of two keys goes through the collation, and in byte order it compares
// bytes. The listing's many keys gain from that, so its whole and open lists answer faster under
// both plans, and its page of 50 no slower. One issue's few keys gain nothing, and for one issue
// the byte-order form's plan reads issue_components and issue_component_members whole, where the
// collated form probes issue_components_pkey, so the issue read is slower in it. So the listing
// alone takes the byte order.
func issueComponentsTermsWith(chain string, byteOrder bool) string {
	if !byteOrder {
		return refs.IssueComponentOwnerTerms(chain, false) + `, comp as (
		select o.key, o.owner_key, o.mode, o.reason,
		       ` + issueComponentsMemberArrays + `
		from comp_owner o
		left join issue_component_members m on m.issue_key = o.owner_key
		` + issueComponentsModelJoin + `
		group by o.key, o.owner_key, o.mode, o.reason
	)`
	}
	return refs.IssueComponentOwnerTerms(chain, true) + issueComponentsMembersByOwner
}

// issueComponentsMembersByOwner are the byte-order form's terms after comp_owner, which the
// statement defines before them with each subject's key, its owner's key, and the owner's mode and
// reason: comp_members groups the members of those owners alone by owner key in byte order, and
// comp joins each owner to its group. issueComponentsTermsWith's byte-order form and
// issueComponentsTermsResolved both end in them, so the two read the members alike.
//
// cm.owner_key carries collate "C" and o.owner_key the database's default collation. Of two
// implicit collations Postgres takes the one that is not the default, and only two different
// non-default ones conflict, so the join is valid and compares bytes.
const issueComponentsMembersByOwner = `, comp_members as (
		select m.issue_key collate "C" as owner_key,
		       ` + issueComponentsMemberArrays + `
		from issue_component_members m
		` + issueComponentsModelJoin + `
		where m.issue_key in (select owner_key from comp_owner)
		group by 1
	), comp as (
		select o.key, o.owner_key, o.mode, o.reason, coalesce(cm.ids, '{}'::text[]) as ids, coalesce(cm.unknown, '{}'::text[]) as unknown
		from comp_owner o left join comp_members cm on cm.owner_key = o.owner_key
	)`

// issueComponentsTermsResolved are issueComponentsTermsOn read from issue_resolved rather than
// climbed, for the resolved listing texts once the fill of issue_resolved is done (listingResolved):
// comp_owner takes each subject's owner, the nearest issue of its own project on its chain with
// an issue_components row, from the subject's stored row (component_owner), which the walk's rule
// wrote (migration 20261205103100), and the owner's mode and reason from that issue_components row
// by the owner's key, as the walk's comp_owner reads them; the members follow as the byte-order
// form reads them (issueComponentsMembersByOwner). A subject with no owner has no row, as the walk
// answers none for it.
const issueComponentsTermsResolved = `comp_owner as (
		select r.issue_key as key, r.component_owner as owner_key, ic.mode, ic.reason
		from issue_resolved r
		join issue_components ic on ic.issue_key = r.component_owner
		where r.issue_key in (select key from subjects)
	)` + issueComponentsMembersByOwner

// issueComponentsMemberArrays split the members `m` of an owner, joined to the project's component
// model `x` by issueComponentsModelJoin, into the ids the model still holds and the ids a re-import
// retired, each sorted under the database's collation: the two arrays of both forms of
// issueComponentsTermsWith.
const issueComponentsMemberArrays = `coalesce(array_agg(m.component_id order by m.component_id) filter (where x.id is not null), '{}'::text[]) as ids,
		       coalesce(array_agg(m.component_id order by m.component_id) filter (where m.component_id is not null and x.id is null), '{}'::text[]) as unknown`

// issueComponentsModelJoin joins each member `m` to the component of its project's model it names.
const issueComponentsModelJoin = `left join components x on x.project_key = m.project_key and x.id = m.component_id`

// issueComponentsWalk is comp_chain as a walk of its own: each subject and each issue above it
// of the subject's project, up to the first parent of another project or parentDepthCap links.
// Its step is refs.IssueParentInProject, which refs.IssueChainTerm's in_project flag splices too,
// so refs.IssueComponentChainOn keeps the rows this walk makes.
var issueComponentsWalk = `comp_chain as (
		select s.key as start, i.project_key, i.key, i.parent_key, 0 as depth
		from subjects s join issues i on i.key = s.key
		union all
		select c.start, c.project_key, p.key, p.parent_key, c.depth + 1
		from comp_chain c join issues p on p.key = c.parent_key and ` + refs.IssueParentInProject + `
		where c.depth < ` + parentDepthCapSQL + `
	)`

// issueComponentsTermsAtCut are issueComponentsTerms for a read at a cut (asof): the same owner,
// mode and reason of each subject, which the shadows of issues and issue_components give at the
// cut, with no member. The members and the project's component model (issue_component_members,
// components) keep no history, so the read at a cut does not read them. An explicit attachment
// leaves out its ids and its unknown ids (issueAtTheCut, issueSummariesAtTheCut), and an
// attachment of another mode holds no member.
var issueComponentsTermsAtCut = issueComponentsTermsAtCutWith(issueComponentsWalk, false)

// issueComponentsTermsAtCutWith are issueComponentsTermsAtCut with chain as their walk, as
// issueComponentsTermsWith are issueComponentsTerms with it, and with comp_owner in the order
// byteOrder picks, which statements take which order and why as issueComponentsTermsWith says. They
// read no member, so comp_owner's sort is all the order changes.
func issueComponentsTermsAtCutWith(chain string, byteOrder bool) string {
	return refs.IssueComponentOwnerTerms(chain, byteOrder) + `, comp as (
		select o.key, o.owner_key, o.mode, o.reason, '{}'::text[] as ids, '{}'::text[] as unknown
		from comp_owner o
	)`
}

// issueComponentsTermsOn and issueComponentsTermsAtCutOn are issueComponentsTerms and
// issueComponentsTermsAtCut over chain, the name of a refs.IssueChainTerm the statement defines
// before them, as refs.IssueRepoTermsOn are IssueRepoTerms over one, in byte order: the listing,
// their one caller, reads its rows' components so (issueListingQuery), for the reason
// issueComponentsTermsWith gives.
func issueComponentsTermsOn(chain string) string {
	return issueComponentsTermsWith(refs.IssueComponentChainOn(chain), true)
}

func issueComponentsTermsAtCutOn(chain string) string {
	return issueComponentsTermsAtCutWith(refs.IssueComponentChainOn(chain), true)
}

// issueComponentsJoin attaches issueComponentsTerms' answer to the issue aliased `i` in the
// enclosing query. It yields one row per issue, all null when no ancestor chose.
const issueComponentsJoin = `left join comp on comp.key = i.key`

// issueComponentsColumns are comp's columns in the order componentsScan expects.
const issueComponentsColumns = `comp.owner_key, comp.mode, comp.reason, comp.ids, comp.unknown`

// componentsScan receives issueComponentsColumns for one issue.
type componentsScan struct {
	ownerKey *string
	mode     *string
	reason   *string
	ids      []string
	unknown  []string
}

func (c *componentsScan) targets() []any {
	return []any{&c.ownerKey, &c.mode, &c.reason, &c.ids, &c.unknown}
}

// resolve turns the scanned columns into the issue's effective attachment.
func (c componentsScan) resolve(issueKey string) model.IssueComponents {
	components := model.IssueComponents{Mode: "inherit", IDs: []string{}, Unknown: []string{}}
	if c.ownerKey == nil {
		return components
	}
	components.Mode = *c.mode
	components.Reason = c.reason
	if c.ids != nil {
		components.IDs = c.ids
	}
	if c.unknown != nil {
		components.Unknown = c.unknown
	}
	if *c.ownerKey != issueKey {
		components.InheritedFrom = c.ownerKey
	}
	return components
}
