package graphcensus

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/pgmigrate"
)

// tableWalkRow is one row of a stored projection or of the walk it stores, as its census prints a
// difference: the row's fields after the side, as `name=value` pairs.
type tableWalkRow interface {
	censusFields() string
}

// tableWalkReport is the census of a stored projection, table, against the walk over its sources
// that it stores, taken in one read-only repeatable-read transaction so both sides read one
// snapshot (censusTableWalk). Each side holds one row per key, the table by its primary key and the
// walk by its group by, so two sides of which neither holds a row the other lacks hold the same
// rows, and both digests read them in the same order.
type tableWalkReport[R tableWalkRow] struct {
	table               string
	TableCount          int64
	WalkCount           int64
	TableDigest         string
	WalkDigest          string
	OnlyInTable         int64
	OnlyInWalk          int64
	ReportedOnlyInTable []R
	ReportedOnlyInWalk  []R
}

// Differences is the total number of disagreements in both directions.
func (r *tableWalkReport[R]) Differences() int64 {
	return r.OnlyInTable + r.OnlyInWalk
}

// Equal answers whether the table matches the walk: zero differences in either direction. That
// alone makes the two counts and the two digests equal; Write still prints both.
func (r *tableWalkReport[R]) Equal() bool {
	return r.Differences() == 0
}

// Write prints the census summary and up to reportedDifferences disagreements per direction.
func (r *tableWalkReport[R]) Write(w io.Writer) {
	r.writeSides(w)
	r.writeVerdict(w, r.Differences())
}

// writeSides prints the census summary and the differences found of each side, which Write
// follows with the verdict, and PriorityMembersReport.Write with the rows whose fields differ first.
func (r *tableWalkReport[R]) writeSides(w io.Writer) {
	fmt.Fprintf(w, "census: %s table=%s walk=%s table_md5=%s walk_md5=%s only_in_table=%s only_in_walk=%s\n",
		r.table, pgmigrate.Thousands(r.TableCount), pgmigrate.Thousands(r.WalkCount),
		r.TableDigest, r.WalkDigest,
		pgmigrate.Thousands(r.OnlyInTable), pgmigrate.Thousands(r.OnlyInWalk))
	r.writeDifferences(w, "only_in_table", r.OnlyInTable, r.ReportedOnlyInTable)
	r.writeDifferences(w, "only_in_walk", r.OnlyInWalk, r.ReportedOnlyInWalk)
}

// writeVerdict prints the census's last line: ok where differences is zero, and REFUSED with their
// count where it is not.
func (r *tableWalkReport[R]) writeVerdict(w io.Writer, differences int64) {
	if differences == 0 {
		fmt.Fprintf(w, "census: %s ok\n", r.table)
	} else {
		fmt.Fprintf(w, "census: %s REFUSED (%s difference(s))\n", r.table, pgmigrate.Thousands(differences))
	}
}

// writeDifferences prints the differences found of one side, and how many more of that side's
// total it does not print.
func (r *tableWalkReport[R]) writeDifferences(w io.Writer, side string, total int64, found []R) {
	for _, d := range found {
		fmt.Fprintf(w, "census: %s %s %s\n", r.table, side, d.censusFields())
	}
	r.writeNotPrinted(w, side, total, len(found))
}

// writeNotPrinted prints how many more of side's total than the printed it does not print, where
// there are more.
func (r *tableWalkReport[R]) writeNotPrinted(w io.Writer, side string, total int64, printed int) {
	if total > int64(printed) {
		fmt.Fprintf(w, "census: %s and %s more %s not printed\n", r.table, pgmigrate.Thousands(total-int64(printed)), side)
	}
}

// The terms of a census's statement that the census itself defines and reads (censusTableWalkIn),
// whatever projection it takes: the walk's rows (walkTerm) and the table's (tableTerm), and the
// rows each of the two holds that the other does not hold with the same values (onlyInTableTerm,
// onlyInWalkTerm).
const (
	walkTerm        = "walk"
	tableTerm       = "tbl"
	onlyInTableTerm = "only_tbl"
	onlyInWalkTerm  = "only_walk"
)

// tableWalkCensus is what the census of one stored projection names of its own (censusTableWalk,
// censusTableWalkIn).
type tableWalkCensus struct {
	// table is the stored projection, which the report names.
	table string
	// terms are the terms of a `with recursive` list that the walk reads, and walk the select over
	// them that answers the walk's rows: one row per key, with a column of each name of keys and
	// values.
	terms, walk string
	// keys are the columns of a row's key, the table's primary key and the walk's group by, and
	// values the columns the census compares beside them, each side's by the same name. The report
	// prints the differences, and both digests read the rows, in the key's order under collate "C"
	// (censusTableWalkIn).
	keys, values []string
	// digest is a row's fields as text, each null written as \N, which each side's digest reads
	// (tableWalkSummary), and sample the select list a difference's row is read with, in R's order.
	digest, sample string
}

// with is the census's `with recursive` list: the walk's terms, then walkTerm, the walk's rows,
// tableTerm, the table's, read once each, and onlyInTableTerm and onlyInWalkTerm, the rows each
// side holds that the other does not hold with the same values, each with its own side's values.
func (c tableWalkCensus) with() string {
	columns := slices.Concat(c.keys, c.values)
	return `with recursive ` + c.terms + `,
` + walkTerm + ` as materialized (
	` + c.walk + `
),
` + tableTerm + ` as materialized (
	select ` + strings.Join(columns, ", ") + ` from ` + c.table + `
),
` + onlyInTableTerm + ` as (` + c.onlyIn(tableTerm, walkTerm, columns) + `),
` + onlyInWalkTerm + ` as (` + c.onlyIn(walkTerm, tableTerm, columns) + `)`
}

// onlyIn is the select of the rows of the term side that the term other does not hold with the
// same values: a key other does not hold, or a key both hold with a value that differs, a null
// differing from every value but a null. Each row is side's, with its columns.
func (c tableWalkCensus) onlyIn(side, other string, columns []string) string {
	on := make([]string, len(c.keys))
	for i, key := range c.keys {
		on[i] = "o." + key + " = s." + key
	}
	return `
	select ` + qualifiedColumns("s", columns) + `
	from ` + side + ` s
	left join ` + other + ` o on ` + strings.Join(on, " and ") + `
	where o.` + c.keys[0] + ` is null
	   or (` + qualifiedColumns("s", c.values) + `) is distinct from (` + qualifiedColumns("o", c.values) + `)
`
}

// qualifiedColumns is columns, each qualified by alias, as a select list.
func qualifiedColumns(alias string, columns []string) string {
	qualified := make([]string, len(columns))
	for i, column := range columns {
		qualified[i] = alias + "." + column
	}
	return strings.Join(qualified, ", ")
}

// beginCensus begins the one read-only repeatable-read transaction a census of table reads both
// sides in, so both read one snapshot.
func beginCensus(ctx context.Context, database *store.Store, table string) (pgx.Tx, error) {
	tx, err := database.Pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, fmt.Errorf("begin %s census transaction: %w", table, err)
	}
	return tx, nil
}

// censusTableWalk takes census, the census of a stored projection against its walk, on database,
// in one repeatable-read read-only transaction (beginCensus, censusTableWalkIn).
func censusTableWalk[R tableWalkRow](ctx context.Context, database *store.Store, census tableWalkCensus) (*tableWalkReport[R], error) {
	tx, err := beginCensus(ctx, database, census.table)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	return censusTableWalkIn[R](ctx, tx, census)
}

// censusTableWalkIn takes census, the census of a stored projection against its walk, in tx, a
// transaction beginCensus began. The census counts the differences from onlyInTableTerm and
// onlyInWalkTerm and takes its samples from them, so the counts and the samples read one
// predicate. Both digests read the rows, and the report prints the samples, in order, each column
// of the key in byte order (collate "C"), so the two sides' digests of the same rows are the same
// digest whatever the database's collation.
func censusTableWalkIn[R tableWalkRow](ctx context.Context, tx pgx.Tx, census tableWalkCensus) (*tableWalkReport[R], error) {
	table := census.table
	byKey := make([]string, len(census.keys))
	for i, key := range census.keys {
		byKey[i] = key + ` collate "C"`
	}
	order := strings.Join(byKey, ", ")
	with := census.with()
	report := tableWalkReport[R]{table: table}
	if err := tx.QueryRow(ctx, with+`,
		`+tableWalkSummary(tableTerm+"_summary", tableTerm, census.digest, order)+`,
		`+tableWalkSummary(walkTerm+"_summary", walkTerm, census.digest, order)+`
		select (select cnt from `+tableTerm+`_summary),
		       (select digest from `+tableTerm+`_summary),
		       (select cnt from `+walkTerm+`_summary),
		       (select digest from `+walkTerm+`_summary),
		       (select count(*) from `+onlyInTableTerm+`),
		       (select count(*) from `+onlyInWalkTerm+`)
	`).Scan(
		&report.TableCount,
		&report.TableDigest,
		&report.WalkCount,
		&report.WalkDigest,
		&report.OnlyInTable,
		&report.OnlyInWalk,
	); err != nil {
		return nil, fmt.Errorf("read %s census summary: %w", table, err)
	}

	read := func(term string) ([]R, error) {
		rows, err := tx.Query(ctx, with+`
		select `+census.sample+`
		from `+term+`
		order by `+order+`
		limit `+strconv.Itoa(reportedDifferences))
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, pgx.RowToStructByPos[R])
	}
	if report.OnlyInTable > 0 {
		diffs, err := read(onlyInTableTerm)
		if err != nil {
			return nil, fmt.Errorf("read %s only_in_table samples: %w", table, err)
		}
		report.ReportedOnlyInTable = diffs
	}
	if report.OnlyInWalk > 0 {
		diffs, err := read(onlyInWalkTerm)
		if err != nil {
			return nil, fmt.Errorf("read %s only_in_walk samples: %w", table, err)
		}
		report.ReportedOnlyInWalk = diffs
	}
	return &report, nil
}

// tableWalkSummary is the term name, which counts the rows of the term from, one of the two sides,
// and digests them in one order: the md5 of each row's fields joined by the unit separator, joined
// in order. concat_ws leaves a null out, so fields write each null as \N, and a row of no null
// digests as the fields joined by the separator.
func tableWalkSummary(name, from, fields, order string) string {
	return name + ` as (
			select count(*) as cnt,
			       coalesce(
			         md5(string_agg(
			           md5(concat_ws(E'\x1f', ` + fields + `)),
			           ','
			           order by ` + order + `
			         )),
			         md5('')
			       ) as digest
			from ` + from + `
		)`
}
