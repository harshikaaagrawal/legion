package refs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/itemblocks"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/text"
)

const (
	AskQuestionPart = "question"
	AskOptionPart   = "option"
	AskAnswerPart   = "answer"
)

const (
	askOptionJoin = " — "
	askAnswerJoin = " - "
)

// AskParts is the parts of the ask in order: its question, then each option in the ask's row
// order, then its current answer, which it has only while the ask holds one. A part's text is the
// ask row's own text: the question, an option as "<label> — <description>" or its label alone,
// and the answer as askAnswerText renders it.
//
// A part's identity hash, which the ids align on (itemblocks.Align), is salted with the part's
// type: itemblocks.matchKey matches on the hash alone, so an option whose text is the question's
// would otherwise take the question's id. An answer part's hash is salted with the answerer as
// well, since its maker is part of what it is: the same answer from another person is another
// answer, which takes a part of its own (askAnswerPart).
//
// A part is a text of its own, not a span of one body, since an ask has no body to take offsets
// into: every part's From and To are zero, a range no offset falls in (innermostBlocks), and
// nothing reads them. A part's mentions are read from the part's own text and paired to it
// (askPartPairs), where a comment's are placed by their offsets into its body.
func AskParts(ask model.Ask) []itemblocks.Block {
	parts := make([]itemblocks.Block, 0, len(ask.Options)+2)
	parts = append(parts, askPart(AskQuestionPart, ask.Question))
	for _, option := range ask.Options {
		parts = append(parts, askPart(AskOptionPart, askOptionText(option)))
	}
	if ask.Answer != nil {
		parts = append(parts, askAnswerPart(*ask.Answer))
	}
	return parts
}

// AskPartsAt is the time a write that did not change the ask's question or options records its
// parts at: the answer's own time when the ask holds one, since the answer is the part that
// write added, and now otherwise. It is what a transition and a restoration of a retracted ask
// index at, where a create and an edit index at the time their own write of the row carries.
func AskPartsAt(ask model.Ask) time.Time {
	if ask.Answer != nil {
		return ask.Answer.At
	}
	return time.Now().UTC()
}

func askPart(partType, partText string) itemblocks.Block {
	return itemblocks.Block{Type: partType, Text: partText, Hash: itemblocks.Hash(partType + "\n" + partText)}
}

// askAnswerPart is the ask's answer part: its text is the answer alone (askAnswerText), where its
// identity hash is salted with the answerer too, so an answer another person gives is a part of
// its own and no part records a maker who did not make it. The maker the part row keeps is
// askPartMakers'.
func askAnswerPart(answer model.AskAnswer) itemblocks.Block {
	part := askPart(AskAnswerPart, askAnswerText(answer))
	part.Hash = itemblocks.Hash(AskAnswerPart + "\n" + answer.User + "\n" + part.Text)
	return part
}

func askOptionText(option model.AskOption) string {
	if option.Description == "" {
		return option.Label
	}
	return option.Label + askOptionJoin + option.Description
}

// askAnswerText is an answer's part text, the one line an ask.answered event's summary renders it
// as (outbox.askAnswerText): the labels it selected, ", " between them, then " - " and the text
// it was given, with either half alone when the other is empty.
func askAnswerText(answer model.AskAnswer) string {
	selected := strings.Join(answer.Selected, ", ")
	written := ""
	if answer.Text != nil {
		written = *answer.Text
	}
	switch {
	case written == "":
		return selected
	case selected == "":
		return written
	default:
		return selected + askAnswerJoin + written
	}
}

// askPartMakers is the maker each part records in ask_blocks.made_by, in AskParts' order: null
// for the question and every option, which the ask's author made, and the answerer for the answer
// part, who is not the ask's author (askAnswerer). A part keeps the maker it was written with
// while its text stands, as it keeps its text.
func askPartMakers(ask model.Ask, parts []itemblocks.Block) ([]*string, error) {
	if ask.Answer == nil || len(parts) == 0 {
		return nil, nil
	}
	encoded, err := json.Marshal(askAnswerer(*ask.Answer))
	if err != nil {
		return nil, fmt.Errorf("encode the answerer of ask %s: %w", ask.ID, err)
	}
	maker := string(encoded)
	makers := make([]*string, len(parts))
	makers[len(parts)-1] = &maker
	return makers, nil
}

// askAnswerer is who wrote answer, the person its row names: the maker its answer part records
// (askPartMakers), and the writer that part's short ids resolve for (askPartPairs).
func askAnswerer(answer model.AskAnswer) model.Actor {
	return model.Actor{Kind: "user", ID: answer.User}
}

// askPartsSum is the ask's ask_block_state.body_sha256: an ask has no body to hash, so the state
// records the hash of its parts' identity hashes, in order. Each is a fixed-length hex of the
// part's type and text, so no two readings of different parts give one sum.
func askPartsSum(parts []itemblocks.Block) string {
	hashes := make([]string, len(parts))
	for index, part := range parts {
		hashes[index] = part.Hash
	}
	return itemblocks.BodySHA256(strings.Join(hashes, "\n"))
}

// askPartPairs is each distinct link the parts hold, from the part that holds it. A part is its
// own text, so each part's mentions are read from that text alone and paired to it, with no
// offset arithmetic into one body (blockPairs over the one part). An ask's text is prose, never
// a typed block, so a part holds no block pointer and the pairs are its mentions alone. Every
// part is read through the Reader the ask's write built, r, which acts for the ask's author, who
// wrote the question and the options; the answer part, which its answerer wrote, is read through
// answered, that same reader for the answerer (Reader.writtenBy), so its short ids resolve among
// the nodes the answerer may see. Both share what does not depend on the writer, so the question
// and the parts resolve a bare key and a `#id` alike and the database answers once per kind for
// those.
func askPartPairs(parts []itemblocks.Block, ids []string, r, answered *Reader) []blockPair {
	var pairs []blockPair
	for index, part := range parts {
		reader := r
		if part.Type == AskAnswerPart {
			reader = answered
		}
		located := reader.Mentions(part.Text)
		if len(located) == 0 {
			continue
		}
		node := []model.ArtifactBlock{{ID: ids[index], From: 0, To: len(part.Text)}}
		pairs = append(pairs, blockPairs(node, located, nil)...)
	}
	return pairs
}

// PlanAskParts plans the parts the ask holds, written at `at` (the created_at of the insert, the
// edited_at of an edit, the time of the answer), against index, what the ask's part index holds
// (ReadItemIndex): each part's id (itemblocks.Align, where an answer is replaced rather than
// reworded), the part rows and their texts at the new revision, the links the parts hold and the
// targets they move. It reads nothing and writes nothing, as PlanItemIndex does for a comment's
// blocks, so a transaction that decides before it writes plans here in its read phase and queues
// the index in its write phase (ItemIndexing.Queue), after the insert of the ask row its part
// rows reference. It bumps the revision only when the parts changed.
//
// The parts are read through r, the Reader of the write that holds the ask's text, which the
// write that reconciled the ask's own question through it passes on (PlanReplace, ReindexOwed),
// so one write asks the database once per kind for the question and its parts together. Each
// part's stored excerpt is cut around the dashboard URLs of r's deployment (BlockExcerpt).
//
// The parts are the rest of the ask's text beside its question, so the write that queues them
// is where it settles what the forms queue holds for the ask (RefsFormsOwed), after the parts'
// own delete from ask_block_refs, which owes that queue the ask (migration 20261117025910), and
// after the question's delete from refs (20261117025906). A write that queued the question's
// reconciliation before the parts settles it in the statement that ends the parts' index
// (ItemIndexing.SettlingForms); one that writes the parts alone - an answer, a resolution, a
// restoration, the block index of an owed ask - reconciles the question's own references after
// them, dated `at`, and settles it there (Replacement.SettlingForms). Either way the ask is left
// owing nothing once this build has indexed its whole text, and no write of it leaves the
// question's references to a build that read the ask with another grammar.
//
// An ask whose row carries an edited_at is planned as edited (ItemIndex.Edited), which is read
// from the row rather than from the index: an edit's own update of edited_at is queued and has
// not run when it plans, so the index it planned against shows the ask unedited. It matters at a
// first indexing alone, where it is the difference between parts made at the time of the edit and
// parts that record no making time, which is what an ask edited before the index first reached it
// has.
func PlanAskParts(index ItemIndex, r *Reader, ask model.Ask, at time.Time) (ItemIndexing, error) {
	if ask.EditedAt != nil {
		index = index.Edited()
	}
	parts := AskParts(ask)
	return planAskParts(index, ask, parts, askPartsSum(parts), r, at)
}

// planAskParts is PlanAskParts over parts the caller has already read and summed, against index
// as the caller holds it: a repair of an owed index plans the parts it summed to find the index
// owed, and reads the ask's row without its edited_at.
func planAskParts(
	index ItemIndex,
	ask model.Ask,
	parts []itemblocks.Block,
	sum string,
	r *Reader,
	at time.Time,
) (ItemIndexing, error) {
	source, err := askPartsSource(ask, parts, sum, r)
	if err != nil {
		return ItemIndexing{}, err
	}
	indexing, err := planItemBlocks(index, ItemAsk, ask.ID, at, source)
	if err != nil {
		return ItemIndexing{}, fmt.Errorf("index the parts of ask %s: %w", ask.ID, err)
	}
	return indexing, nil
}

// askPartsSource is the ask's parts as the core every item kind's blocks go through reads them
// (planItemBlocks): the parts in order, the sum its state row records for them, the maker each
// part records, the alignment that replaces an answer rather than rewording it, and the links
// each part's own text holds, read through r for the question and the options and, for the
// answer, through r for the answerer (askPartPairs). It is the one reading of an ask's blocks:
// every plan of them takes it, the owed repair's (planAskIfOwed) and a write's own
// (PlanAskParts) alike.
func askPartsSource(ask model.Ask, parts []itemblocks.Block, sum string, r *Reader) (itemBlockSource, error) {
	makers, err := askPartMakers(ask, parts)
	if err != nil {
		return itemBlockSource{}, err
	}
	answered := r
	if ask.Answer != nil {
		answered = r.writtenBy(askAnswerer(*ask.Answer))
	}
	return itemBlockSource{
		blocks:  parts,
		bodySum: sum,
		origins: r.origins,
		madeBy:  makers,
		ids: func(stored []itemblocks.Stored, next []itemblocks.Block, _, counter int) ([]string, int, error) {
			ids, counter := itemblocks.Align(stored, next, counter, []string{AskAnswerPart})
			return ids, counter, nil
		},
		pairs: func(next []itemblocks.Block, ids []string) []blockPair {
			return askPartPairs(next, ids, r, answered)
		},
	}, nil
}

// askPartColumns selects the three columns an ask's parts are read from, aliased a, in the order
// scanAskForParts reads them, with the time the row was last written.
const askPartColumns = `a.question, coalesce(a.options, '[]'::jsonb), a.answer, coalesce(a.edited_at, a.created_at)`

func scanAskForParts(row pgx.Row, askID string, extra ...any) (model.Ask, time.Time, error) {
	ask := model.Ask{ID: askID}
	var options, answer []byte
	var writtenAt time.Time
	targets := append([]any{&ask.Question, &options, &answer, &writtenAt}, extra...)
	if err := row.Scan(targets...); err != nil {
		return model.Ask{}, time.Time{}, err
	}
	if err := json.Unmarshal(options, &ask.Options); err != nil {
		return model.Ask{}, time.Time{}, fmt.Errorf("decode the options of ask %s: %w", askID, err)
	}
	if len(answer) > 0 {
		var value model.AskAnswer
		if err := json.Unmarshal(answer, &value); err != nil {
			return model.Ask{}, time.Time{}, fmt.Errorf("decode the answer of ask %s: %w", askID, err)
		}
		ask.Answer = &value
	}
	return ask, writtenAt, nil
}

func askForParts(ctx context.Context, q Queryer, askID string) (model.Ask, time.Time, bool, error) {
	ask, writtenAt, err := scanAskForParts(q.QueryRow(ctx, `
		select `+askPartColumns+` from asks a where a.id = $1::uuid
	`, askID), askID)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return model.Ask{}, time.Time{}, false, nil
	case err != nil:
		return model.Ask{}, time.Time{}, false, fmt.Errorf("read the parts of ask %s: %w", askID, err)
	}
	return ask, writtenAt, true, nil
}

// planAskIfOwed is PlanItemIfOwed for an ask: it plans the index of the ask's parts when they
// are owed, which is when its state row is missing (a build older than the part index wrote the
// ask), owed (owed_at set by such a build's write, or by rebuild-refs), or indexed from other
// parts than the ask holds now, and the reconciliation of the question's own references with
// them, dated the time the ask was last written, which the repair queues after the parts
// (ItemRepair.Queue): so it settles the ask's row of the forms queue after the ask's whole text
// (Replacement.SettlingForms). The question's and the options' short ids resolve for the ask's
// author, whom its row records (NewReader), and the answer's for its answerer (askPartPairs).
// The caller holds the ask's owner.
func planAskIfOwed(ctx context.Context, q Queryer, askID string, origins text.Origins) (ItemRepair, error) {
	var stated, owed bool
	var sum *string
	var author []byte
	ask, writtenAt, err := scanAskForParts(q.QueryRow(ctx, `
		select `+askPartColumns+`, s.ask_id is not null, s.owed_at is not null, s.body_sha256, a.author
		from asks a left join ask_block_state s on s.ask_id = a.id
		where a.id = $1::uuid
	`, askID), askID, &stated, &owed, &sum, &author)
	if err != nil {
		return ItemRepair{}, fmt.Errorf("read the block state of ask %s: %w", askID, err)
	}
	parts := AskParts(ask)
	partsSum := askPartsSum(parts)
	if stated && !owed && sum != nil && *sum == partsSum {
		return ItemRepair{kind: ItemAsk, itemID: askID}, nil
	}
	repair := ItemRepair{kind: ItemAsk, itemID: askID, owed: true}
	index, err := ReadItemIndex(ctx, q, ItemAsk, askID)
	if err != nil {
		return ItemRepair{}, fmt.Errorf("index the parts of ask %s: %w", askID, err)
	}
	writer, err := writerOf(author)
	if err != nil {
		return ItemRepair{}, fmt.Errorf("read the author of ask %s: %w", askID, err)
	}
	resolve := NewReader(ctx, q, writer, string(ItemAsk), askID, origins)
	if repair.indexing, err = planAskParts(index, ask, parts, partsSum, resolve, writtenAt); err != nil {
		return ItemRepair{}, err
	}
	// The question's edges were read beside the parts' links when the ask's index was read
	// (ItemIndex.HeldRefs), so its reconciliation is planned against them with no read of its own.
	found := text.Refs(resolve.Mentions(ask.Question))
	if held, read := index.HeldRefs(); read {
		repair.refs = PlanReplaceFrom(held, string(ItemAsk), askID, found, &writtenAt)
	} else if repair.refs, err = PlanReplace(ctx, q, string(ItemAsk), askID, found, &writtenAt); err != nil {
		return ItemRepair{}, fmt.Errorf("index ask %s: %w", askID, err)
	}
	repair.refs, repair.mentions = repair.refs.SettlingForms(), true
	return repair, nil
}

// asksCitingTheDocument lists, as the ask itself, every ask holding a current part that cites
// the document whose ref_key is the numbered parameter param, or one of that document's current
// blocks: the arms a whole-document "in" read adds (readEdgeRows). Each ask is listed once per
// target it cites, at the latest time one of its parts took that link; the read's own dedupe
// (ReferencedBy) keeps it once overall, as it does for a comment citing the document from two
// blocks. The arm over the document's blocks reads their ids once and then ask_block_refs by its
// index of targets for each id, as keyedBlockArm reads every link table.
//
// seen names the acting credential, bound by the read these arms belong to: an ask the acting
// person may not see cites nothing here, and neither does a part that cites one of the
// document's blocks the acting person may not see. Each predicate is bound where the gate keeps
// it (gatedKind, authorOnlyGate): the block's is, and an ask's is not, since the store reserves
// no ask for its author, so every ask is one the acting person may see.
func asksCitingTheDocument(param, seen string) string {
	ask := `'` + string(ItemAsk) + `', r.ask_id::text, max(r.created_at), max(r.source_seq), `
	visibleAsk := gatedKind(string(ItemAsk), `r.ask_id::text`, seen)
	return `select r.kind, ` + ask + `null::text
		from ` + itemBlockLinks(ItemAsk) + `
		where ` + itemBlockCurrent + ` and ` + visibleAsk + ` and r.to_kind = 'artifact' and r.to_id = ` + param + `
		group by r.kind, r.ask_id
		union all
		select r.kind, ` + ask + `r.to_id
		from ` + documentBlockIDs(param) + ` k (node_id)
		cross join lateral (
			select r.kind, r.ask_id, r.created_at, r.source_seq, r.to_id
			from ` + itemBlockLinks(ItemAsk) + `
			where ` + itemBlockCurrent + ` and ` + visibleAsk + ` and r.to_kind = 'block' and r.to_id = k.node_id
		) r
		where ` + gatedKind("block", "k.node_id", seen) + `
		group by r.kind, r.ask_id, r.to_id`
}

// AskIDs is the part ids one read of an ask shows: the revision its parts have reached, the id
// of each of its options in the ask's order and the id of its answer. An option or an answer no
// current part stands for carries "", as every part of an ask the index has not reached does,
// whose revision is 0 as well.
type AskIDs struct {
	Revision int
	Options  []string
	Answer   string
}

// AskPartIDs is the part ids of each of asks, in the order they were given, read in one
// statement over the part rows PlanAskParts plans and ItemIndexing.Queue writes. A reader shows
// them beside each option and the answer, so a reference to either can be written:
// `dispatch://<key>/ask/<id>#b-<part id>`, pinned to the ask's revision with `@v<N>`. The same
// ask may be given twice - two event payloads of one ask - and each is matched on its own.
//
// A part is matched to the option or the answer it stands for by what identifies it: its type
// and the identity hash of its own text (AskParts, which salts an answer's with its answerer),
// never by its place among the parts. Each stored part stands for one of them, so an ask
// holding one option twice gives its two parts' ids in order, as the index gave them
// (itemblocks.Align). An option or an answer no stored part stands for - the index is behind the
// ask's row, or the options are an event payload's and the ask has moved past them - carries no
// id rather than another part's; the revision the ask's parts have reached is still its own. An
// ask with no state row, which no build with the part index has written, carries no id and
// revision 0, so a read of an ask never depends on the index being current.
//
// It is the sequential half of the one read: QueueAskPartIDs queues the same statement, reads it
// with the same scan and matches the parts the same way, for a caller that reads the ids beside
// its other reads (api.queueAskDetails, for the issue read's batch and every list of asks), so
// the two paths cannot drift.
func AskPartIDs(ctx context.Context, q Queryer, asks []*model.Ask) ([]AskIDs, error) {
	if len(asks) == 0 {
		return nil, nil
	}
	stored, err := askPartRows(ctx, q, askRowIDs(asks))
	if err != nil {
		return nil, err
	}
	ids := make([]AskIDs, len(asks))
	askPartIDsOf(asks, stored, ids)
	return ids, nil
}

// QueueAskPartIDs is the batched half: it queues AskPartIDs' statement in b and reads its rows
// into ids, one entry per ask in the order they were given, for a caller that reads the part ids
// beside its other reads instead of spending a round trip on it (api.queueAskDetails). ids holds
// one entry per ask and is filled once the batch is closed; no ask queues nothing and leaves ids
// as it is, so a caller need not ask whether it has any.
func QueueAskPartIDs(b *pgx.Batch, asks []*model.Ask, ids []AskIDs) {
	if len(asks) == 0 {
		return
	}
	b.Queue(askPartRowsStatement, askRowIDs(asks)).Query(func(rows pgx.Rows) error {
		stored, err := scanAskPartRows(rows, len(asks))
		if err != nil {
			return err
		}
		askPartIDsOf(asks, stored, ids)
		return nil
	})
}

// askRowIDs is the id of each ask, in the order the asks were given: the argument the part rows
// are read by, which lists the same ask twice when the caller did - two event payloads of one
// ask - since the statement matches each by id.
func askRowIDs(asks []*model.Ask) []string {
	askIDs := make([]string, 0, len(asks))
	for _, ask := range asks {
		askIDs = append(askIDs, ask.ID)
	}
	return askIDs
}

// askPartIDsOf fills ids with the part ids of each ask from the parts stored for it, matching
// them as AskPartIDs describes: an ask with no stored parts carries no id and revision 0, and
// every ask carries one entry per option whatever the index holds.
func askPartIDsOf(asks []*model.Ask, stored map[string]storedAskParts, ids []AskIDs) {
	for index, ask := range asks {
		ids[index] = AskIDs{Options: make([]string, len(ask.Options))}
		indexed, found := stored[ask.ID]
		if !found {
			continue
		}
		parts := indexed.idsOf(AskParts(*ask))
		ids[index].Revision = indexed.revision
		copy(ids[index].Options, parts[1:])
		if ask.Answer != nil {
			ids[index].Answer = parts[len(parts)-1]
		}
	}
}

// storedAskParts is one ask's indexed parts as askPartRows reads them: the revision its parts
// have reached, and the id, the type and the identity hash of the text of each current part, in
// position order (AskParts' order: the question, then the options, then the answer the ask holds
// now).
type storedAskParts struct {
	revision         int
	ids, types, sums []string
}

// idsOf is the stored id of each of parts, "" where no stored part stands for one: a part is
// matched by its type and the identity hash of its text, and each stored part stands for one
// part, so an ask holding one option twice gives its two parts' ids in order, as the index gave
// them (itemblocks.Align).
func (stored storedAskParts) idsOf(parts []itemblocks.Block) []string {
	untaken := make(map[[2]string][]string, len(stored.ids))
	for index, id := range stored.ids {
		key := [2]string{stored.types[index], stored.sums[index]}
		untaken[key] = append(untaken[key], id)
	}
	ids := make([]string, len(parts))
	for index, part := range parts {
		key := [2]string{part.Type, part.Hash}
		if matches := untaken[key]; len(matches) > 0 {
			ids[index], untaken[key] = matches[0], matches[1:]
		}
	}
	return ids
}

// askPartRowsStatement reads the indexed parts of each ask, one row per ask with a state row,
// with the parts of each as arrays in position order, as a comment's blocks are read; an ask
// whose state row holds no part yet reads as an empty list. One statement for the whole list,
// run by both halves of the read (AskPartIDs, QueueAskPartIDs).
const askPartRowsStatement = `
		select s.ask_id::text, s.revision,
		       coalesce(array_agg(b.block_id order by b.position) filter (where b.block_id is not null), '{}') as ids,
		       coalesce(array_agg(b.type order by b.position) filter (where b.block_id is not null), '{}') as types,
		       coalesce(array_agg(b.text_sha256 order by b.position) filter (where b.block_id is not null), '{}') as sums
		from ask_block_state s
		left join ask_blocks b on b.ask_id = s.ask_id and b.position is not null
		where s.ask_id = any($1::uuid[])
		group by s.ask_id, s.revision
	`

// askPartRows runs askPartRowsStatement on q, keyed by ask id; an ask with no state row, which
// no build with the part index has written, is absent.
func askPartRows(ctx context.Context, q Queryer, askIDs []string) (map[string]storedAskParts, error) {
	rows, err := q.Query(ctx, askPartRowsStatement, askIDs)
	if err != nil {
		return nil, fmt.Errorf("read ask parts: %w", err)
	}
	defer rows.Close()
	return scanAskPartRows(rows, len(askIDs))
}

// scanAskPartRows reads the rows askPartRowsStatement returns, keyed by ask id. A batch can hand
// it rows that already hold an error - one the sequential Query would have returned itself - and
// that error is wrapped here as askPartRows wraps its Query's.
func scanAskPartRows(rows pgx.Rows, expected int) (map[string]storedAskParts, error) {
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read ask parts: %w", err)
	}
	parts := make(map[string]storedAskParts, expected)
	for rows.Next() {
		var askID string
		var stored storedAskParts
		if err := rows.Scan(&askID, &stored.revision, &stored.ids, &stored.types, &stored.sums); err != nil {
			return nil, fmt.Errorf("scan ask parts: %w", err)
		}
		parts[askID] = stored
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read ask parts: %w", err)
	}
	return parts, nil
}
