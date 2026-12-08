package refs

// DocumentRetired is true of the document whose uuid is the SQL expression artifact while it is
// retired: artifact_retirements holds a row of it (docs' RetireDocument). A statement that reads
// only documents that are not retired writes `not ` before it. It reads that table by its primary
// key, one probe for each row the statement reads it for. Read before the statement's
// transaction holds the document's owner lock, it decides nothing, since a retirement can commit
// after it; read in a statement after that lock, which docs' RetireDocument takes too, it decides
// (graphcensus' HeldBlockRowsStatement and HeldBlockRefRowsStatement, replaceInTx).
//
// It is a scalar subquery with a limit, which Postgres runs for each row by its key rather than
// pulling it up into a join, and whose negation it estimates to keep half the rows whatever
// artifact_retirements' statistics say. A `not exists` is planned as an anti-join, which can read
// artifact_retirements whole, and is estimated from that table's statistics: a table never
// analyzed - empty, as on the walk-plan test's seed - read as retiring every document, so each of
// the graph backfill's walks, estimated to answer one row, read every row still naming no node and
// sorted them, rather than one batch through its index in its order: the block walk under the
// generic plan, and the block-reference walk under both plan-cache modes (graphcensus'
// TestTheBackfillsWalksReadOnlyTheirBatch).
//
// It is declared here, where docs and graphcensus both read it, as BlockIndexMarkingRule is.
func DocumentRetired(artifact string) string {
	return `coalesce((select true from artifact_retirements retired
		where retired.artifact_id = ` + artifact + ` limit 1), false)`
}
