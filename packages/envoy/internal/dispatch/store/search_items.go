package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5"
)

// search_items (migration 20261201082431) holds one row for every item today's five keyword
// arms search (api/search.go, buildSearchKeywordLegs), and nothing in this release reads it: a
// later release builds its bm25 indexes on the filled table and moves search onto it. Two writers
// keep it, and only these two: the worker, which takes the queue 20261201082432's triggers fill
// inside each person's write (DrainSearchItemsQueue), and the fill, which walks every item once
// (FillSearchItems). Both write from the same per-kind read (searchItemSources), compute the
// name in Go (SearchNameOfIssue, SearchNameOfDocument), and write through the same upsert.

// SearchNameWords is the one normalization of the name field: the words of text in lower case,
// with each `-`, `_` and `.` read as a space, each run of white space read as one space, and no
// space at either end. Every stored name goes through it (SearchNameOfIssue,
// SearchNameOfDocument), and so must a query's typed name, so that `Infra_Controller` and
// `infra-controller` are the one name `infra controller`.
func SearchNameWords(text string) string {
	words := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		switch r {
		case '-', '_', '.':
			return true
		}
		return unicode.IsSpace(r)
	})
	return strings.Join(words, " ")
}

// SearchNameOfIssue is an issue's name field: its key and its title, in SearchNameWords' words.
func SearchNameOfIssue(key, title string) string {
	return SearchNameWords(key + " " + title)
}

// SearchNameOfDocument is a document's name field: the words of its name with the name's
// extension left out, then the words of its slug with that same extension left out of its end,
// and the slug's words left out where they are the name's. A slug model.ArtifactSlug made from
// the name spells the extension as its last word (`infra-controller.md` is
// `infra-controller-md`), so a document named for a file and a document named in words give one
// name: SearchNameOfDocument("infra-controller.md", "infra-controller-md") and
// SearchNameOfDocument("Infra_Controller", "infra-controller") are both `infra controller`.
func SearchNameOfDocument(name, slug string) string {
	stem, extension := documentNameExtension(name)
	nameWords := SearchNameWords(stem)
	slugWords := SearchNameWords(slug)
	if extension != "" {
		slugWords = strings.TrimSuffix(slugWords, " "+extension)
	}
	switch {
	case slugWords == "" || slugWords == nameWords:
		return nameWords
	case nameWords == "":
		return slugWords
	}
	return nameWords + " " + slugWords
}

// documentNameExtension splits a document's name at its extension, answering the name before it
// and the extension in lower case, or the whole name and "" where it has none. An extension is
// what follows the name's last `.`: 1 to 10 ASCII letters or digits, at least one of them a
// letter, after a stem that holds a word. So `report.tar.gz` is `report.tar` and `gz`, while
// `v1.2` keeps its `2` (no letter) and `.env` keeps its `env` (no stem).
func documentNameExtension(name string) (stem, extension string) {
	dot := strings.LastIndexByte(name, '.')
	if dot < 0 {
		return name, ""
	}
	candidate := name[dot+1:]
	if len(candidate) == 0 || len(candidate) > 10 {
		return name, ""
	}
	letter := false
	for i := range len(candidate) {
		switch c := candidate[i]; {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z':
			letter = true
		case '0' <= c && c <= '9':
		default:
			return name, ""
		}
	}
	if !letter || SearchNameWords(name[:dot]) == "" {
		return name, ""
	}
	return name[:dot], strings.ToLower(candidate)
}

// searchItemSource is one kind's source: the statement that reads the current row of each of
// its items from the live tables, exactly the rows today's arm of that kind searches, and the
// key the fill walks it by.
//
// The statement answers, in this order: id, project_key, issue_key, author as text, written_at,
// node_kind, node_id, the two parts the name is made of (nameParts), text, and search as text;
// the item's kind is the source's (readSearchItems). A vector's text form reads back as the same
// vector (`::tsvector`), which is how it crosses Go to the upsert without a codec of its own, and
// an author's jsonb does the same.
type searchItemSource struct {
	kind string
	// selected is the select list and the from clause, with no where.
	selected string
	// filter is the predicate every row of the kind meets, "" where the joins alone decide.
	filter string
	// key is the source's primary key, which the fill's keyset walks and the worker reads by,
	// and keyType the type its values compare as: text for an issue's key, uuid for the others,
	// so that the keyset is the order the primary key's index holds.
	key, keyType string
	// nameParts makes the name from the two parts the statement answers; nil is the empty name
	// of a comment, an ask and a message.
	nameParts func(first, second string) string

	// byIDsQuery reads the items of the kind whose key is one of $1, for the worker. firstQuery
	// reads the first $1 items of the kind in key order, and afterQuery the $2 items after $1, for
	// the fill. They are two statements rather than one whose predicate tests whether the cursor
	// is empty or the key is past it, so that each one's plan is a range of the primary key's
	// index: an `or` the planner cannot resolve at plan time is no index condition, and a generic
	// plan of that statement would read the kind from its first key in every batch. All three are
	// built once, from the parts above, as searchItemSources is (withSearchItemStatements).
	byIDsQuery, firstQuery, afterQuery string
}

// searchItemSources are the five kinds in the order the fill walks them. Each one's from and where
// are its arm's (api/search.go buildSearchKeywordLegs, searchDocumentKeywordLegIn), each text
// the functions that make the kind's search column today, and each vector the vector today's arm
// of the kind matches, copied as it stands: an issue's, a comment's, an ask's and a message's is
// the item's own search column, and a document's is its document_search vector, the whole vector
// of its latest version's markdown. A document's name and slug are in its text and its name, and
// not in its vector, as they are not in the vector today's arm matches: a vector of the two
// beside the markdown would pass Postgres's 1 MB limit where the markdown's alone does not, and
// search_vector would then keep only the markdown's first half. A strict function is never handed
// a null: a null spec is the empty spec, a null markdown the empty markdown, and a null vector
// the empty vector.
var searchItemSources = withSearchItemStatements([]searchItemSource{
	{
		kind: "issue",
		selected: `
		select i.key, i.project_key, i.key, i.created_by::text, i.created_at, 'issue', i.key,
		       i.key, i.title,
		       search_text(i.key) || ' ' || search_text(i.title) || E'\n' ||
		         search_document_text(coalesce(issue_embedding_spec(i.key), '')),
		       coalesce(i.search, ''::tsvector)::text
		  from issues i`,
		key: "i.key", keyType: "text",
		nameParts: SearchNameOfIssue,
	},
	{
		kind: "document",
		selected: `
		select a.id::text, a.project_key, a.issue_key, a.created_by::text, d.created_at, 'artifact', a.ref_key,
		       a.name, a.slug,
		       search_text(a.name) || ' ' || search_text(a.slug) || E'\n' || search_document_text(coalesce(v.markdown, '')),
		       coalesce(d.search, ''::tsvector)::text
		  from artifacts a
		  join projects p on p.key = a.project_key
		  join document_search d on d.artifact_id = a.id
		  join artifact_versions v on v.artifact_id = a.id and v.number = d.number`,
		filter: `a.kind = 'doc'`,
		key:    "a.id", keyType: "uuid",
		nameParts: SearchNameOfDocument,
	},
	{
		kind: "comment",
		selected: `
		select c.id::text, coalesce(i.project_key, a.project_key), c.issue_key, c.author::text,
		       coalesce(c.edited_at, c.created_at), 'comment', c.id::text,
		       '', '',
		       search_text(c.body),
		       coalesce(c.search, ''::tsvector)::text
		  from comments c
		  left join issues i on i.key = c.issue_key
		  left join artifacts a on a.id = c.artifact_id`,
		key: "c.id", keyType: "uuid",
	},
	{
		kind: "ask",
		selected: `
		select k.id::text, coalesce(i.project_key, a.project_key), k.issue_key, k.author::text,
		       coalesce(k.edited_at, k.created_at), 'ask', k.id::text,
		       '', '',
		       search_text(k.question || ' ' || ask_search_suffix(k.options, k.answer)),
		       coalesce(k.search, ''::tsvector)::text
		  from asks k
		  left join issues i on i.key = k.issue_key
		  left join artifacts a on a.id = coalesce(k.artifact_id, k.block_artifact_id)`,
		key: "k.id", keyType: "uuid",
	},
	{
		kind: "message",
		selected: `
		select m.id::text, i.project_key, m.issue_key, m.author::text,
		       coalesce(m.edited_at, m.created_at), 'message', m.id::text,
		       '', '',
		       search_text(m.body),
		       coalesce(m.search, ''::tsvector)::text
		  from messages m
		  join issues i on i.key = m.issue_key`,
		key: "m.id", keyType: "uuid",
	},
})

// where joins the kind's own filter to predicate.
func (source searchItemSource) where(predicate string) string {
	if source.filter == "" {
		return predicate
	}
	return source.filter + " and " + predicate
}

// withSearchItemStatements sets each source's three statements from its parts and answers the
// sources.
func withSearchItemStatements(sources []searchItemSource) []searchItemSource {
	for at := range sources {
		source := &sources[at]
		source.byIDsQuery = source.selected + `
		 where ` + source.where(source.key+` = any($1::`+source.keyType+`[])`)
		first := source.selected
		if source.filter != "" {
			first += `
		 where ` + source.filter
		}
		source.firstQuery = first + `
		 order by ` + source.key + `
		 limit $1`
		source.afterQuery = source.selected + `
		 where ` + source.where(source.key+` > $1::`+source.keyType) + `
		 order by ` + source.key + `
		 limit $2`
	}
	return sources
}

// searchItemSourceOf is the source of kind and its place in searchItemSources; the empty kind,
// a fill no batch has moved yet, is the first.
func searchItemSourceOf(kind string) (searchItemSource, int, error) {
	if kind == "" {
		return searchItemSources[0], 0, nil
	}
	at := slices.IndexFunc(searchItemSources, func(source searchItemSource) bool { return source.kind == kind })
	if at < 0 {
		return searchItemSource{}, 0, fmt.Errorf("the search items fill's cursor names kind %q, which no source reads", kind)
	}
	return searchItemSources[at], at, nil
}

// searchItem is one row of search_items as a source read it.
type searchItem struct {
	kind, id                     string
	projectKey, issueKey, author *string
	writtenAt                    time.Time
	nodeKind, nodeID, name, text string
	search                       string
}

// readSearchItems runs one of source's statements and answers its rows, each of source's kind and
// with its name made.
func readSearchItems(ctx context.Context, tx pgx.Tx, source searchItemSource, query string, args ...any) ([]searchItem, error) {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read the %s items: %w", source.kind, err)
	}
	defer rows.Close()
	var items []searchItem
	for rows.Next() {
		item := searchItem{kind: source.kind}
		var first, second string
		if err := rows.Scan(&item.id, &item.projectKey, &item.issueKey, &item.author, &item.writtenAt,
			&item.nodeKind, &item.nodeID, &first, &second, &item.text, &item.search); err != nil {
			return nil, fmt.Errorf("read a %s item: %w", source.kind, err)
		}
		if source.nameParts != nil {
			item.name = source.nameParts(first, second)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the %s items: %w", source.kind, err)
	}
	return items, nil
}

// upsertSearchItemsQuery writes a batch of items, one array a column, as one statement. An item
// whose row holds every value already writes nothing - the `where` refuses the update - so a
// worker that reads an item again after a write that changed none of its values (an edit
// that left the text as it was, an artifact's write of a column the row does not hold) and a
// fill that passes an item the worker already wrote leave the row's tuple as it is: every
// rewrite of a row will cost an entry in the bm25 index a later release builds on the table.
const upsertSearchItemsQuery = `
	insert into search_items (kind, id, project_key, issue_key, author, written_at, node_kind, node_id, name, text, search)
	select u.kind, u.id, u.project_key, u.issue_key, u.author::jsonb, u.written_at, u.node_kind, u.node_id, u.name, u.text,
	       u.search::tsvector
	  from unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::timestamptz[], $7::text[], $8::text[],
	              $9::text[], $10::text[], $11::text[])
	       as u (kind, id, project_key, issue_key, author, written_at, node_kind, node_id, name, text, search)
	on conflict (kind, id) do update
	   set project_key = excluded.project_key, issue_key = excluded.issue_key, author = excluded.author,
	       written_at = excluded.written_at, node_kind = excluded.node_kind, node_id = excluded.node_id,
	       name = excluded.name, text = excluded.text, search = excluded.search
	 where (search_items.project_key, search_items.issue_key, search_items.author, search_items.written_at,
	        search_items.node_kind, search_items.node_id, search_items.name, search_items.text, search_items.search)
	       is distinct from
	       (excluded.project_key, excluded.issue_key, excluded.author, excluded.written_at,
	        excluded.node_kind, excluded.node_id, excluded.name, excluded.text, excluded.search)`

// upsertSearchItems writes items and answers how many rows it inserted or changed.
func upsertSearchItems(ctx context.Context, tx pgx.Tx, items []searchItem) (int64, error) {
	if len(items) == 0 {
		return 0, nil
	}
	kinds := make([]string, len(items))
	ids := make([]string, len(items))
	projectKeys := make([]*string, len(items))
	issueKeys := make([]*string, len(items))
	authors := make([]*string, len(items))
	writtenAts := make([]time.Time, len(items))
	nodeKinds := make([]string, len(items))
	nodeIDs := make([]string, len(items))
	names := make([]string, len(items))
	texts := make([]string, len(items))
	searches := make([]string, len(items))
	for i, item := range items {
		kinds[i], ids[i] = item.kind, item.id
		projectKeys[i], issueKeys[i], authors[i] = item.projectKey, item.issueKey, item.author
		writtenAts[i], nodeKinds[i], nodeIDs[i] = item.writtenAt, item.nodeKind, item.nodeID
		names[i], texts[i], searches[i] = item.name, item.text, item.search
	}
	tag, err := tx.Exec(ctx, upsertSearchItemsQuery,
		kinds, ids, projectKeys, issueKeys, authors, writtenAts, nodeKinds, nodeIDs, names, texts, searches)
	if err != nil {
		return 0, fmt.Errorf("write %d search items: %w", len(items), err)
	}
	return tag.RowsAffected(), nil
}

// lockSearchItemsQuery is the one lock every writer of search_items takes first, held to its
// transaction's commit: the worker's batch (DrainSearchItemsQueue) and the fill's batch
// (fillSearchItemsBatch) alike, blocking, as a two-int key the way api/issue_parent.go and
// access/store.go key theirs.
//
// Why. Both writers write a row from a read of the live tables, and a row written from an older
// read must never land over one written from a newer read. Without the lock it could: a fill
// batch reads an item, a person changes the item and commits, the worker reads the new state and
// writes it, and the fill batch then writes the old state it read over it - and the queue row that
// change made is gone, taken by the worker, so nothing would write the item again. Under the lock
// the two batches run one after the other, and each one reads only after it holds the lock. A
// transaction is READ COMMITTED, so each of its statements sees every commit made before that
// statement began: the batch that runs second reads after the first committed, and so reads a
// state at least as new as the one the first wrote. A person's write that commits after a
// batch's read queues its own row (20261201082432), which a later worker batch takes and reads
// again, so the newest state of every item is the last one written.
//
// A person's write never takes this lock: the trigger in its transaction writes at most one queue
// row and waits on nothing of the table's.
const lockSearchItemsQuery = `select pg_advisory_xact_lock(hashtext('dispatch-search-items'), 0)`

// SearchItemsQueueBatch is how many queue rows one batch of DrainSearchItemsQueue takes.
//
// The worker drains every second and drains again at once while a batch comes back full, so the
// size bounds one batch and not the rate: a burst of writes drains in batches of this size within
// the same tick. Each item of a batch is one probe of its table's primary key and of the joins
// its arm makes, and the batch two statements more, the upsert and the delete of what is gone,
// so 500 keeps one batch's transaction short, and with it the time a fill batch waits behind it
// on the shared lock. It is a bound and not a measured optimum. It also bounds what a batch holds
// in memory: each item's text and vector, which for a document is its whole markdown.
const SearchItemsQueueBatch = 500

// drainSearchItemsQueueQuery takes the oldest $1 queue rows and answers the item each names.
// The shared lock is already held, so no other worker batch takes the same rows.
const drainSearchItemsQueueQuery = `
	delete from search_items_queue
	 where id in (select id from search_items_queue order by id limit $1)
	returning kind, item_id`

// deleteSearchItemsQuery deletes the rows of the items a batch claimed and no source read:
// items deleted, and items no longer searched (a document turned image, a message whose issue
// went).
const deleteSearchItemsQuery = `
	delete from search_items s
	 using unnest($1::text[], $2::text[]) as gone (kind, id)
	 where s.kind = gone.kind and s.id = gone.id`

// searchItemKey is an item as search_items keys it.
type searchItemKey struct{ kind, id string }

// DrainSearchItemsQueue runs one batch of the worker in a transaction of its own: it takes the
// shared lock (lockSearchItemsQuery), takes the oldest SearchItemsQueueBatch queue rows, reads the
// current row of each distinct item they name from its kind's source, writes the items a source
// read and deletes the rows of the ones none did, and commits. It answers how many queue rows it
// took, so the loop that calls it drains again at once while a batch comes back full
// (SearchItemsQueueBatch).
//
// The queue rows are taken before the items are read, in the same transaction: a write that
// commits after the take queues a row the take did not see, which the next batch takes and reads
// again, and a write whose row was taken committed before the read, which sees it. The rows go
// with the commit, so a batch that fails leaves them for the next one.
func (s *Store) DrainSearchItemsQueue(ctx context.Context) (int, error) {
	ctx = WithTransactionTracking(ctx)
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin a search items worker batch: %w", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, lockSearchItemsQuery); err != nil {
		return 0, fmt.Errorf("take the search items lock: %w", err)
	}
	rows, err := tx.Query(ctx, drainSearchItemsQueueQuery, SearchItemsQueueBatch)
	if err != nil {
		return 0, fmt.Errorf("take the search items queue: %w", err)
	}
	claimed := map[string][]string{}
	seen := map[searchItemKey]bool{}
	taken := 0
	for rows.Next() {
		var key searchItemKey
		if err := rows.Scan(&key.kind, &key.id); err != nil {
			rows.Close()
			return 0, fmt.Errorf("read a search items queue row: %w", err)
		}
		taken++
		if seen[key] {
			continue
		}
		seen[key] = true
		claimed[key.kind] = append(claimed[key.kind], key.id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("take the search items queue: %w", err)
	}
	if taken == 0 {
		return 0, nil
	}
	var items []searchItem
	for _, source := range searchItemSources {
		ids := claimed[source.kind]
		if len(ids) == 0 {
			continue
		}
		read, err := readSearchItems(ctx, tx, source, source.byIDsQuery, ids)
		if err != nil {
			return 0, err
		}
		items = append(items, read...)
	}
	for _, item := range items {
		delete(seen, searchItemKey{item.kind, item.id})
	}
	// What is left of seen is the claimed items no source read.
	var goneKinds, goneIDs []string
	for key := range seen {
		goneKinds = append(goneKinds, key.kind)
		goneIDs = append(goneIDs, key.id)
	}
	if _, err := upsertSearchItems(ctx, tx, items); err != nil {
		return 0, err
	}
	if len(goneIDs) > 0 {
		if _, err := tx.Exec(ctx, deleteSearchItemsQuery, goneKinds, goneIDs); err != nil {
			return 0, fmt.Errorf("delete %d search items that are gone: %w", len(goneIDs), err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit a search items worker batch: %w", err)
	}
	return taken, nil
}

// ErrSearchItemsFillGone is the row 20261201082431 creates for the fill to record its place in
// not being there to read: the row absent from search_items_fill, or the table absent from the
// database. Every read of that row below answers it wrapped around Postgres's own error, as
// ErrEmbeddingProjectKeyProgressGone is answered for its fill, so the loop that keeps taking the
// fill's lease until it is done reads one sentinel rather than a SQLSTATE of its own. Nothing in
// this release deletes either, so a database missing one was repaired by hand or restored from a
// dump taken before 20261201082431, and waiting brings neither back.
var ErrSearchItemsFillGone = errors.New("the search items fill has no progress row to read")

// SearchItemsFillBatch is the most items one transaction of FillSearchItems reads and writes. A
// pass starts at one item, and each kind at one item again, and climbs to it while its batches
// run short of SearchItemsFillBatchTarget (nextSearchItemsFillBatch).
//
// What a batch costs a person is nothing: it reads the live tables and takes no lock of theirs,
// and the rows it writes are search_items' alone, which no person's write touches. What it costs
// is the worker's latency, which SearchItemsFillBatchTarget bounds. 200 is the batch
// EmbeddingProjectKeyBatch settled on for a pass of the same shape, small enough that the worker
// waits for one batch rather than for a stretch of the pass, while each batch's fixed costs - its
// commit, the `for update` of the cursor, one descent of the kind's primary key - are paid once
// for 200 items. It is a bound and not a measured optimum for this table.
const SearchItemsFillBatch = 200

// SearchItemsFillBatchTarget is how long one batch of the fill may hold the search items lock
// before the next batch reads fewer items (nextSearchItemsFillBatch).
//
// Why a time and not a count. The worker and the fill take one lock (lockSearchItemsQuery), so a
// worker batch that comes while a fill batch holds it waits for that batch's commit: the fill
// batch's length is added to the way to the table of every write whose queue row that worker
// batch takes. That way, from a person's commit to the item's row, is bounded at two seconds at
// p95, and the worker's one-second tick takes up to half of it before any batch runs. How long a
// batch holds the lock is set by the size of its items, not by their count - a document's text is
// its whole markdown, read and normalized again - and a count that is short for issues and
// comments is long for documents of hundreds of KB: on a seeded database whose documents run to
// that size, a fill that read 200 items in every batch put the writes' p95 at 1.949 s while it
// ran. 250 ms, an eighth of the two seconds, leaves the tick, the worker's own batch and the one
// fill batch it can wait behind well inside them, and is still long beside the fixed costs each
// batch pays, which a shorter target would pay for fewer items.
const SearchItemsFillBatchTarget = 250 * time.Millisecond

// nextSearchItemsFillBatch is how many items the fill's next batch reads, after a batch that
// read up to size items held the lock for held, and moved the cursor to the next kind where
// newKind says so, in a pass whose batches read at most most: one item where the batch moved to
// the next kind; where the batch held the lock past SearchItemsFillBatchTarget, size scaled down
// by the target over held, and never fewer than one; where it held it for under half of that
// target, twice size, and never more than most; and size again in between. FillSearchItems starts
// every pass at one item, a pass that resumes too, and the size is the running pass's own: it
// stores none.
//
// Why a pass starts at one item and a long batch is corrected at once. A batch's time is set by
// the size of its items, which the pass does not know before it reads them, and a worker batch
// that comes meanwhile waits for the whole of it. Measured on a live envoy-dispatch over a
// database dispatch-seed --scale 0.1 wrote (57,001 items, issue specs and documents of hundreds
// of KB), with a pass that started at SearchItemsFillBatch and halved the size after a long
// batch: the first batch, of 200 issues, held the lock about 8 s, and halving took five long
// batches to get under the target, so the writes made in the first 9 s of the fill waited 2.2 to
// 6.4 s for their rows. Of the 400 writes made while the fill ran, p50 was 903 ms, p95 1,796 ms
// and the slowest 6,366 ms, and the 11 slowest were all in those 9 s.
// Under this rule the first batch costs the worker one item's time; a size doubles only after a
// batch under half the target, so the doubled batch stays under the target unless its items are
// larger than the ones before; and a batch past the target sets the next to the size that would
// have held the lock for the target at that batch's time per item, so a batch of 200 that held
// it 8 s is followed by one of 6, not by a run of long batches. The band between half the target
// and the target keeps a size whose batches run near it from swinging at every batch.
//
// Why each kind starts at one item again. A batch's time per item is that of the kind it read -
// an issue's text is its title and its spec, a document's its whole markdown, a comment's its
// body - so the size one kind's batches reached says nothing of the next kind's items. And the
// batch that ends a kind reads its short end, which is fast and would double the size, so the
// next kind's first batch, documents after issues, would read up to most items of a cost the pass
// has not seen. One item is the first read of each kind, as it is of the pass.
func nextSearchItemsFillBatch(size, most int, held time.Duration, newKind bool) int {
	switch {
	case newKind:
		return 1
	case held > SearchItemsFillBatchTarget:
		return max(int(time.Duration(size)*SearchItemsFillBatchTarget/held), 1)
	case held < SearchItemsFillBatchTarget/2:
		return min(size*2, most)
	}
	return size
}

// searchItemsFillProgressEvery is how often a running fill says where it has got to: often
// enough that a reader of a rolling deploy's log sees the rows climbing, and far short of a line
// for every batch.
const searchItemsFillProgressEvery = 30 * time.Second

// The lines a fill writes, distinct sentences so that a reader of a stopped deployment's log
// tells a fill still running from one that finished.
const (
	searchItemsFillBeganLine    = "dispatch: the search items fill began"
	searchItemsFillWritingLine  = "dispatch: the search items fill is writing"
	searchItemsFillFinishedLine = "dispatch: the search items fill finished"
	searchItemsFillNothingLine  = "dispatch: the search items fill has nothing to do: every searchable item has its row"
)

// SearchItemsFillDone answers whether the fill has recorded itself finished: the one column of
// the cursor row a reader outside the pass needs, the loop that keeps trying for the fill's lease
// among them. It reads one row by its only key and takes no lock.
func (s *Store) SearchItemsFillDone(ctx context.Context) (bool, error) {
	var done bool
	if err := s.Pool.QueryRow(ctx, "select done from search_items_fill").Scan(&done); err != nil {
		return false, fmt.Errorf("read whether the search items fill is finished: %w", progressRowGone(ErrSearchItemsFillGone, err))
	}
	return done, nil
}

// FillSearchItems writes the row of every item stored before 20261201082432's triggers went
// live, and answers how many rows it inserted or changed. The server runs it in the background
// under a lease, so one process of a roll fills and the server serves while it runs; nothing in
// this release reads the table, and the release that builds its indexes reads done first.
//
// A pass already finished costs one row: the record 20261201082431 creates says so, and this
// reads nothing else. Otherwise it loops, each iteration one short transaction
// (fillSearchItemsBatch), so the worker waits for one batch at most. Each batch reads up to the
// size the last one's time left (nextSearchItemsFillBatch), from one item at the pass's start and
// at each kind's, and at most SearchItemsFillBatch. A process that stops mid-pass leaves the
// cursor at its last committed batch, and the next pass resumes from it, at one item again.
//
// What it logs, in the shape FillEmbeddingProjectKeys logs: one line that it began and the cursor
// it begins from, one every searchItemsFillProgressEvery while it runs with the rows and batches
// so far and the size of the next batch, and one that it finished with the rows, the batches and
// how long it took; a pass with nothing to do says so in the one line it costs.
func (s *Store) FillSearchItems(ctx context.Context) (int64, error) {
	var fromKind, fromID string
	var done bool
	if err := s.Pool.QueryRow(ctx, "select kind, id, done from search_items_fill").
		Scan(&fromKind, &fromID, &done); err != nil {
		return 0, fmt.Errorf("read the search items fill's progress: %w", progressRowGone(ErrSearchItemsFillGone, err))
	}
	if done {
		slog.Info(searchItemsFillNothingLine)
		return 0, nil
	}
	// One item, not most: the pass cannot tell what its first batch's items cost until it has
	// read some, and a worker batch waits behind the whole of it (nextSearchItemsFillBatch).
	size := 1
	started := time.Now()
	slog.Info(searchItemsFillBeganLine, "from_kind", fromKind, "from_id", fromID, "batch", size)
	var written, batches int64
	said := started
	for {
		batch, err := s.fillSearchItemsBatch(ctx, size)
		if err != nil {
			return written, err
		}
		written += batch.written
		batches++
		if batch.finished {
			slog.Info(searchItemsFillFinishedLine, "rows", written, "batches", batches, "duration", time.Since(started))
			return written, nil
		}
		size = nextSearchItemsFillBatch(size, SearchItemsFillBatch, batch.held, batch.newKind)
		if now := time.Now(); now.Sub(said) >= searchItemsFillProgressEvery {
			said = now
			slog.Info(searchItemsFillWritingLine, "rows", written, "batches", batches, "batch", size, "elapsed", now.Sub(started))
		}
	}
}

// fillSearchItemsCursorQuery reads the cursor the next batch starts from, locked to the batch's
// commit, so the batch and the cursor it moves commit together or not at all.
const fillSearchItemsCursorQuery = `select kind, id, done from search_items_fill for update`

// moveSearchItemsFillQuery moves the cursor, and records the pass finished where $3 says so.
const moveSearchItemsFillQuery = `
	update search_items_fill
	   set kind = $1, id = $2, done = $3, completed_at = case when $3 then now() end`

// searchItemsFillBatchResult is what one batch of the fill answers (fillSearchItemsBatch).
type searchItemsFillBatchResult struct {
	// written is the rows the batch inserted or changed.
	written int64
	// finished is the pass recorded done, and newKind the cursor moved to the start of the next
	// kind, whose items no batch of the pass has read.
	finished, newKind bool
	// held is how long the batch held the shared lock on the store's clock (clk), from the moment
	// it had it to its commit: the time a worker batch that came meanwhile waited behind it.
	held time.Duration
}

// fillSearchItemsBatch runs one batch of the fill in a transaction of its own and commits it,
// answering the rows it inserted or changed, whether the pass is finished, whether it moved the
// cursor to the next kind, and how long it held the shared lock on the store's clock (clk), from
// the moment it had it to its commit: the time a worker batch that came meanwhile waited behind
// it. The last two size the next batch (nextSearchItemsFillBatch).
//
// It takes the shared lock (lockSearchItemsQuery) before it reads anything, then the cursor,
// then up to limit items of the cursor's kind past the cursor's id, in key order, from the kind's
// source: the very read the worker makes, by keyset rather than by id. It writes them and moves
// the cursor to the last id it read. A batch that read fewer than limit has read the kind to its
// end, and moves the cursor to the next kind, at its start; after the message kind, the last, it
// records the pass done and when.
func (s *Store) fillSearchItemsBatch(ctx context.Context, limit int) (searchItemsFillBatchResult, error) {
	ctx = WithTransactionTracking(ctx)
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return searchItemsFillBatchResult{}, fmt.Errorf("begin a search items fill batch: %w", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, lockSearchItemsQuery); err != nil {
		return searchItemsFillBatchResult{}, fmt.Errorf("take the search items lock: %w", err)
	}
	locked := s.clk().Now()
	var kind, id string
	var done bool
	if err := tx.QueryRow(ctx, fillSearchItemsCursorQuery).Scan(&kind, &id, &done); err != nil {
		return searchItemsFillBatchResult{}, fmt.Errorf("take the search items fill's cursor: %w", progressRowGone(ErrSearchItemsFillGone, err))
	}
	if done {
		return searchItemsFillBatchResult{finished: true, held: s.clk().Now().Sub(locked)}, nil
	}
	source, at, err := searchItemSourceOf(kind)
	if err != nil {
		return searchItemsFillBatchResult{}, err
	}
	var items []searchItem
	if id == "" {
		items, err = readSearchItems(ctx, tx, source, source.firstQuery, limit)
	} else {
		items, err = readSearchItems(ctx, tx, source, source.afterQuery, id, limit)
	}
	if err != nil {
		return searchItemsFillBatchResult{}, err
	}
	written, err := upsertSearchItems(ctx, tx, items)
	if err != nil {
		return searchItemsFillBatchResult{}, err
	}
	nextKind, nextID := source.kind, id
	if len(items) > 0 {
		nextID = items[len(items)-1].id
	}
	finished, newKind := false, false
	if len(items) < limit {
		if at+1 < len(searchItemSources) {
			nextKind, nextID, newKind = searchItemSources[at+1].kind, "", true
		} else {
			finished = true
		}
	}
	if _, err := tx.Exec(ctx, moveSearchItemsFillQuery, nextKind, nextID, finished); err != nil {
		return searchItemsFillBatchResult{}, fmt.Errorf("move the search items fill's cursor: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return searchItemsFillBatchResult{}, fmt.Errorf("commit a search items fill batch: %w", err)
	}
	return searchItemsFillBatchResult{written: written, finished: finished, newKind: newKind, held: s.clk().Now().Sub(locked)}, nil
}
