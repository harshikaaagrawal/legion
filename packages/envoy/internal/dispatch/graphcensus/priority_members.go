package graphcensus

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/prioritystore"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/pgmigrate"
)

// PriorityMemberDifference is one disagreement between priority_members and the recursive walk
// over priority_tuples and issues: a pair one side holds and the other does not hold with the same
// own and inherited, with the values of the side that holds it. A pair both sides hold with other
// values is one difference in each direction, so the report shows both sides' values.
type PriorityMemberDifference struct {
	PriorityID string
	IssueKey   string
	Own        bool
	Inherited  bool
}

func (d PriorityMemberDifference) censusFields() string {
	return fmt.Sprintf("priority=%s issue=%s own=%t inherited=%t", d.PriorityID, d.IssueKey, d.Own, d.Inherited)
}

// PriorityMemberFields are the issue values priority_members stores on each row (migration
// 20261206010100), as a row stores them or as its issue holds them: the project, the status,
// when it closed, whether a session holds it (claimed_by is not null), its last_seq and its
// newest-event pair (last_event_at, last_event_at_seq). A row written before that migration and
// not yet filled holds them null.
type PriorityMemberFields struct {
	Project        *string
	Status         *string
	ClosedAt       *time.Time
	Claimed        *bool
	LastSeq        *int64
	LastEventAt    *time.Time
	LastEventAtSeq *int64
}

func (f PriorityMemberFields) String() string {
	return fmt.Sprintf("project=%s status=%s closed_at=%s claimed=%s last_seq=%s last_event_at=%s last_event_at_seq=%s",
		fieldText(f.Project), fieldText(f.Status), fieldText(f.ClosedAt), fieldText(f.Claimed),
		fieldText(f.LastSeq), fieldText(f.LastEventAt), fieldText(f.LastEventAtSeq))
}

// scanTargets are f's targets in the order priorityMemberFieldsDifferingQuery answers them.
func (f *PriorityMemberFields) scanTargets() []any {
	return []any{&f.Project, &f.Status, &f.ClosedAt, &f.Claimed, &f.LastSeq, &f.LastEventAt, &f.LastEventAtSeq}
}

// fieldText is the value p points to as the census prints it, and null for none.
func fieldText[T any](p *T) string {
	if p == nil {
		return "null"
	}
	if at, isTime := any(*p).(time.Time); isTime {
		return at.UTC().Format(time.RFC3339Nano)
	}
	return fmt.Sprint(*p)
}

// PriorityMemberFieldsDifference is a row of priority_members whose stored fields are not its
// issue's: the pair, what the row stores and what the issue holds.
type PriorityMemberFieldsDifference struct {
	PriorityID string
	IssueKey   string
	Stored     PriorityMemberFields
	Issue      PriorityMemberFields
}

// PriorityMembersReport is the census of priority_members against the recursive walk over its two
// sources (`priority_tuples` and `issues.parent_key`), and of the fields each row stores against
// its issue's, taken in one read-only repeatable-read transaction so both sides read one snapshot:
// the walk's census of the pairs (tableWalkReport) and the rows whose stored fields are not their
// issue's.
type PriorityMembersReport struct {
	tableWalkReport[PriorityMemberDifference]
	FieldsDiffering         int64
	ReportedFieldsDiffering []PriorityMemberFieldsDifference
}

// Differences is the total number of disagreements: the pairs of each direction, and the rows
// whose stored fields are not their issue's.
func (r *PriorityMembersReport) Differences() int64 {
	return r.tableWalkReport.Differences() + r.FieldsDiffering
}

// Equal answers whether priority_members matches the walk and its issues: zero differences in
// either direction and no row whose fields are not its issue's. Zero differences of the pairs alone
// makes the two counts and the two digests equal (tableWalkReport.Equal); Write still prints both
// counts and both digests.
func (r *PriorityMembersReport) Equal() bool {
	return r.Differences() == 0
}

// Write prints the census summary, up to reportedDifferences disagreements per direction, and the
// count of the rows whose fields differ with up to reportedDifferences of them.
func (r *PriorityMembersReport) Write(w io.Writer) {
	r.writeSides(w)
	fmt.Fprintf(w, "census: priority_members fields_differing=%s\n", pgmigrate.Thousands(r.FieldsDiffering))
	for _, d := range r.ReportedFieldsDiffering {
		fmt.Fprintf(w, "census: priority_members fields_differ priority=%s issue=%s stored=(%s) issue=(%s)\n",
			d.PriorityID, d.IssueKey, d.Stored, d.Issue)
	}
	r.writeNotPrinted(w, "fields_differ", r.FieldsDiffering, len(r.ReportedFieldsDiffering))
	r.writeVerdict(w, r.Differences())
}

// priorityMembersCensus is the census of priority_members against the authoritative `advances`
// membership, which its walk computes from priority_tuples and issues.parent_key with the
// priorities read's own downward walk (prioritystore.AdvancesMemberWalk, which
// api/priority_queries.go's priorityMemberTerms splice), over live and gone priorities alike and
// restricted to existing issues, bounded by refs.IssueDepthCap (32). No field of a pair is null,
// and each side's digest reads the rows in (priority_id, issue_key) order under collate "C".
var priorityMembersCensus = tableWalkCensus{
	table: "priority_members",
	terms: `member_children as materialized (
	select parent_key, key from issues where parent_key is not null
),
members_seed as (
	select newest.from_id as key, newest.to_id as priority
	from (
		` + prioritystore.AdvancesTupleRead(`, t.asserted`, ``) + `
	) newest
	join issues i on i.key = newest.from_id
	where newest.asserted
),
` + prioritystore.AdvancesMemberWalk("member_children", refs.IssueDepthCap),
	walk: `select priority as priority_id,
	       key as issue_key,
	       bool_or(depth = 0) as own,
	       bool_or(depth > 0) as inherited
	from members_spread
	group by priority, key`,
	keys:   []string{"priority_id", "issue_key"},
	values: []string{"own", "inherited"},
	digest: `priority_id, issue_key, own::text, inherited::text`,
	sample: `priority_id, issue_key, own, inherited`,
}

// priorityMemberFieldsDifferingQuery reads the rows of priority_members whose stored fields are not
// their issue's (PriorityMemberFields), each with both: the census counts them and takes its
// samples from them, so the count and the samples read one predicate. A row whose issue is gone has
// no issue to differ from, and the pairs' census names it (only_in_table).
const priorityMemberFieldsDifferingQuery = `
	select m.priority_id, m.issue_key,
	       m.project_key, m.status, m.closed_at, m.claimed, m.last_seq::bigint, m.last_event_at, m.last_event_at_seq,
	       i.project_key, i.status, i.closed_at, i.claimed_by is not null, i.last_seq::bigint, i.last_event_at, i.last_event_at_seq
	from priority_members m
	join issues i on i.key = m.issue_key
	where (m.project_key, m.status, m.closed_at, m.claimed, m.last_seq, m.last_event_at, m.last_event_at_seq)
	      is distinct from (i.project_key, i.status, i.closed_at, i.claimed_by is not null, i.last_seq, i.last_event_at, i.last_event_at_seq)`

// CensusPriorityMembers compares priority_members against the recursive walk over priority_tuples
// and issues on database (priorityMembersCensus), and the fields each of its rows stores against
// its issue's, in one repeatable-read read-only transaction. Zero differences means the projection
// equals its sources, counted and digested.
func CensusPriorityMembers(ctx context.Context, database *store.Store) (*PriorityMembersReport, error) {
	tx, err := beginCensus(ctx, database, priorityMembersCensus.table)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	walk, err := censusTableWalkIn[PriorityMemberDifference](ctx, tx, priorityMembersCensus)
	if err != nil {
		return nil, err
	}
	report := &PriorityMembersReport{tableWalkReport: *walk}
	if err := tx.QueryRow(ctx, `select count(*) from (`+priorityMemberFieldsDifferingQuery+`
		) fields_differing`).Scan(&report.FieldsDiffering); err != nil {
		return nil, fmt.Errorf("read priority_members fields_differing: %w", err)
	}
	if report.FieldsDiffering > 0 {
		diffs, err := readPriorityMemberFieldsDiffs(ctx, tx)
		if err != nil {
			return nil, fmt.Errorf("read priority_members fields_differ samples: %w", err)
		}
		report.ReportedFieldsDiffering = diffs
	}
	return report, nil
}

// readPriorityMemberFieldsDiffs reads the first reportedDifferences rows of
// priorityMemberFieldsDifferingQuery in the order the report prints them.
func readPriorityMemberFieldsDiffs(ctx context.Context, tx pgx.Tx) ([]PriorityMemberFieldsDifference, error) {
	rows, err := tx.Query(ctx, priorityMemberFieldsDifferingQuery+`
		order by m.priority_id collate "C", m.issue_key collate "C"
		limit `+strconv.Itoa(reportedDifferences))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (PriorityMemberFieldsDifference, error) {
		var d PriorityMemberFieldsDifference
		targets := append([]any{&d.PriorityID, &d.IssueKey}, d.Stored.scanTargets()...)
		err := row.Scan(append(targets, d.Issue.scanTargets()...)...)
		return d, err
	})
}
