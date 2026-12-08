package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/api"
	"github.com/sjawhar/envoy/internal/dispatch/asks"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/text"
)

// itemBodyBytes is roughly how much text a comment, a message or an ask carries. It is the size
// of the items the production tables hold, not a figure the spec gives: what the measurements
// read of an item is its tsvector and its first block, both of which this size exercises.
const itemBodyBytes = 600

// askQuestionBlock is the part id of an ask's question, the part a reply under an ask names. The
// question is the first part of every ask (refs.AskParts), and a part the index has not seen
// before takes the next id of the ask's state row, counted from one (itemblocks.Align), so b1 is
// the question of every ask the seed writes, as it is the first block of every comment and
// message it writes.
const askQuestionBlock = "b1"

// writeAsks writes the asks with their options, their followers, their mentions, the parts the
// ask is indexed into and the `ask.opened` event each one is read through.
//
// The parts - the question, each option and the answer the ask holds - are recorded with the
// server's own indexer (refs.PlanAskParts), in the ask's own transaction, as every route that
// writes an ask records them (api/references.go's queueAskParts). The insert owes that index
// (migration 20261101143212's asks_item_blocks_owed trigger), so an ask the seed left unindexed
// is work a started server would do for itself, rewriting rows a measurement is being read from.
// A mention the question carries is then a row of `refs`, the ask's own, and a row of
// `ask_block_refs`, held by the part the text is in.
//
// The opening event is written in the ask's own transaction, as the create route writes it
// (api/asks.go), because its payload carries the question the row was written with. Every read
// of an ask resolves that event and fails the whole request when the ask has none: a read of one
// ask in the ask's own row statement (events.AskOpenedEventIDSQL, through api's loadAsk), and a
// list of asks in one statement for all of them, queued in the list's batch
// (events.QueueOpenedEventIDs, the statement of events.OpenedEventIDs, through api's
// queueAskDetails). So an ask written without one answers 500 on every route that lists or
// reads it. It is also the cause of everything the ask's node states (askStoreWrite), as the
// create route's ask.opened is: the batch states the nodes before its rows and copies the events
// after them, which graph_tuples and graph_nodes allow, since neither names its source_event by a
// foreign key.
//
// Each asks row and each ask_followers row names its ask's node (node_kind and node_address), as
// the server's create and follow mark theirs (api's createAskFor, asks' queueFollow), and the node
// states what the row projects (askStoreWrite, writeFollowerNodes) before the row is written. A
// row that named no node is one the decisions step's first phase states and marks before a server
// serves (graphcensus.BackfillAsks, wherever graphcensus.AsksOwed answers true): over a seed at
// production's tenfold that boot did not end in 90 minutes. settleOwedWork refuses a data set that
// still owes it (checkNoAsksOwed).
func (r *seedRun) writeAsks(ctx context.Context) error {
	seqs := r.askEventSeqs()
	// An ask costs a part index as a comment costs a block index, so the asks go in the smaller
	// batches the indexed items are written in.
	return r.inBatches(ctx, "asks", len(r.plan.asks), batchItems, func(ctx context.Context, tx pgx.Tx, from, to int) error {
		// Every ask of the batch is drawn first, in plan order (drawAsk takes all of one ask's
		// draws, so every run at one scale draws the same values and writes the same rows): its
		// node states the answer or the resolution its row holds, and the node goes in before the
		// row.
		batch := make([]askRow, 0, to-from)
		owners := make([]store.Owner, 0, to-from)
		for index := from; index < to; index++ {
			row, err := r.drawAsk(index)
			if err != nil {
				return err
			}
			batch = append(batch, row)
			if owner := r.askOwner(row.plan); owner != nil {
				owners = append(owners, *owner)
			}
		}
		// Each ask's node and what it states go in before any row of the batch, in its project,
		// as the server's ask create writes them, under the ask's opening event, which the batch
		// copies after its rows (askStoreWrite). The owner lock of every ask of the batch comes
		// first, in owner key order, as the store's lock order has it: the window write below
		// takes each ask's owner lock (refs.WriteItemWindows), which a batch holding the asks'
		// nodes would otherwise take after them.
		if err := store.LockOwners(ctx, tx, owners...); err != nil {
			return fmt.Errorf("the asks' owners: %w", err)
		}
		nodes, tuples, marked, err := r.askStoreWrite(batch)
		if err != nil {
			return err
		}
		if err := graphstore.Write(ctx, tx, nodes, tuples); err != nil {
			return fmt.Errorf("the asks' nodes: %w", err)
		}
		mentions := newMentionRows("ask")
		followers := make([][]any, 0, len(batch))
		followerNodes := make([]graphstore.Node, 0, len(batch))
		followedBy := make([]graphstore.Tuple, 0, len(batch))
		followed := map[string]struct{}{}
		opened := make([][]any, 0, len(batch))
		for position, row := range batch {
			ask, index := row.plan, row.index
			var issueKey, blockID *string
			var artifactID, blockArtifact *string
			if ask.Issue >= 0 {
				issueKey = &r.plan.issues[ask.Issue].Key
			}
			if ask.Document >= 0 {
				artifactID = &r.plan.documents[ask.Document].ID
			}
			if ask.BlockDoc >= 0 {
				blockArtifact = &r.plan.documents[ask.BlockDoc].ID
				blockID = &r.plan.asks[index].BlockID
			}
			optionsJSON, err := json.Marshal(row.options)
			if err != nil {
				return fmt.Errorf("ask %s: encode its options: %w", ask.ID, err)
			}
			var answerJSON, resolutionJSON any
			if row.answer != nil {
				encoded, err := json.Marshal(row.answer)
				if err != nil {
					return fmt.Errorf("ask %s: encode its answer: %w", ask.ID, err)
				}
				answerJSON = string(encoded)
			}
			if row.resolution != nil {
				encoded, err := json.Marshal(row.resolution)
				if err != nil {
					return fmt.Errorf("ask %s: encode its resolution: %w", ask.ID, err)
				}
				resolutionJSON = string(encoded)
			}
			nodeKind, nodeAddress := graphstore.AskRowNode(ask.ID, marked[position])
			if _, err := tx.Exec(ctx, `
				insert into asks (id, issue_key, artifact_id, author, question, options, multiple, urgency,
				                  anchor, state, answer, resolution, created_at, kind, block_id, block_artifact_id,
				                  node_kind, node_address)
				values ($1, $2, $3, $4::jsonb, $5, $6::jsonb, false, 'med', $7::jsonb, $8, $9::jsonb, $10::jsonb, $11, 'question', $12, $13,
				        $14, $15)
			`, ask.ID, issueKey, artifactID, seedActor, row.question, string(optionsJSON), row.anchor, ask.State,
				answerJSON, resolutionJSON, ask.CreatedAt, blockID, blockArtifact, nodeKind, nodeAddress); err != nil {
				return fmt.Errorf("ask %s: %w", ask.ID, err)
			}
			mentions.add(ask.ID, text.Refs(text.ExtractAt(row.question, seedOrigins)), ask.CreatedAt)
			if index < r.sizes.AskFollowers {
				// The follower row names the ask's node, written above, and the node states the
				// relation the row projects, as a follow marks a new row of an ask whose node the
				// store holds (asks' queueFollow): followed_by to the session, dated at the row's
				// since and made by the seed's person, who adds every seeded follower.
				followers = append(followers, []any{ask.ID, ask.Follower, ask.CreatedAt, graphstore.KindAsk, ask.ID})
				followedBy = append(followedBy,
					asks.FollowedBy(ask.ID, ask.Follower, true, seedAuthor, ask.CreatedAt, graphstore.NoEvent))
				if _, written := followed[ask.Follower]; !written {
					followed[ask.Follower] = struct{}{}
					followerNodes = append(followerNodes,
						graphstore.SessionNode(ask.Follower, seedAuthor, ask.CreatedAt, graphstore.NoEvent))
				}
			}
			opening := model.Ask{
				ID:              ask.ID,
				IssueKey:        issueKey,
				ArtifactID:      artifactID,
				BlockID:         blockID,
				BlockArtifactID: blockArtifact,
				Author:          seedAuthor,
				Kind:            "question",
				Question:        row.question,
				Options:         row.options,
				Urgency:         "med",
				Anchor:          row.anchorValue,
				State:           "open",
				CreatedAt:       ask.CreatedAt,
			}
			// The ask's question map document, as an ask the routes write names it: its block's
			// document, else its anchor's, else its own, else its issue's spec (refs.AskScopeOf).
			spec := ""
			if ask.Issue >= 0 {
				if primary := r.plan.issues[ask.Issue].Primary; primary >= 0 && primary < len(r.plan.documents) {
					spec = r.plan.documents[primary].ID
				}
			}
			payload, err := askOpenedPayload(opening, refs.AskScopeOf(opening, spec))
			if err != nil {
				return err
			}
			// The parts are read from the ask as its row stands, answer and all, not from the ask
			// as it opened: the index records what a reader of the row finds now. The time is the
			// ask's own, which is the time its row was last written (coalesce(edited_at,
			// created_at)), so a re-index of it would date its parts as this one did.
			stored := opening
			stored.State, stored.Answer = ask.State, row.answer
			if err := indexAskParts(ctx, tx, stored, ask.CreatedAt); err != nil {
				return err
			}
			// The event is owned by the ask's own owner and dated at the ask, as one appended
			// with the ask is, and it is published (`notify` false, `published_at` set) like
			// every other event the seed writes. Its id is the one askStoreWrite stated the ask's
			// node and facts under.
			opened = append(opened, []any{
				r.askOpenedEventID(index), issueKey, artifactID, nil, seqs[index],
				"ask.opened", seedActor, payload, false, ask.CreatedAt, ask.CreatedAt,
			})
		}
		if err := writeFollowerNodes(ctx, tx, followerNodes, followedBy); err != nil {
			return err
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"ask_followers"},
			[]string{"ask_id", "session_id", "since", "node_kind", "node_address"}, pgx.CopyFromRows(followers)); err != nil {
			return fmt.Errorf("ask followers: %w", err)
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"events"}, eventColumns, pgx.CopyFromRows(opened)); err != nil {
			return fmt.Errorf("ask opening events: %w", err)
		}
		return mentions.write(ctx, tx)
	})
}

// askOpenedEventID is the id of the opening event (`ask.opened`) of the ask at index of the plan,
// which writeAsks copies at the end of the ask's batch: the opening events take the ids past the
// filler events (askEventIDBase), one for each ask in plan order.
func (r *seedRun) askOpenedEventID(index int) int64 {
	return r.askEventIDBase() + int64(index) + 1
}

// askRow is one ask of a batch as writeAsks draws it before the batch writes anything: the plan's
// ask and its index there, the text its row holds - its question, its options and its anchor, as
// the row stores it and as the model reads it back - and the answer state it holds, an answer for
// an answered ask and a resolution for a resolved one.
type askRow struct {
	plan        askPlan
	index       int
	question    string
	options     []model.AskOption
	anchor      *string
	anchorValue *model.Anchor
	answer      *model.AskAnswer
	resolution  *model.AskResolution
}

// drawAsk draws the ask at index of the plan: its question, its options, its anchor's words, and
// its answer or its resolution, in that order, from the run's random source.
//
// A resolved ask holds the resolution the resolve route records (api's recordResolution, through
// docs.WriteAskResolution), and an ask the plan withdrew (askPlan.Withdrawn) the one its issue's
// close records instead (api's planWithdrawal), each built by the server's builder of a close's
// resolution (docs.AskResolution). The withdrawal draws nothing from the run's source: the cycle
// of the plan's states left the ask open, and an open ask draws nothing here, so every later draw
// of the run falls where it did. The ask's node states the resolution either way (askStoreWrite),
// and every read of a marked ask's resolution reads it from there. A decline is a delivery's
// (transitionAsk).
func (r *seedRun) drawAsk(index int) (askRow, error) {
	ask := r.plan.asks[index]
	row := askRow{plan: ask, index: index}
	mention := ""
	if nth := share(index, len(r.plan.asks), r.sizes.AskMentions); nth > 0 {
		mention = r.plan.mentionText(index%len(mentionKinds), index)
	}
	row.question = r.plan.askQuestion(r.random, mention, itemBodyBytes)
	row.options = r.plan.askOptions(r.random, ask.Options)
	if ask.Anchored {
		document := r.plan.documents[ask.Document]
		block := firstParagraphBlock
		if ask.TableRow {
			block = r.tableRow
		}
		value := anchorJSON(document.ID, block, document.Versions, r.plan.vocabulary.phrase(r.random, 4))
		row.anchor = &value
		// The payload carries the anchor the row holds, read back with the server's own
		// reader of a stored anchor, so the two cannot describe different marks.
		row.anchorValue = &model.Anchor{}
		if err := model.DecodeAnchor([]byte(value), row.anchorValue); err != nil {
			return askRow{}, fmt.Errorf("ask %s: decode the anchor it is written with: %w", ask.ID, err)
		}
	}
	switch ask.State {
	case asks.StateAnswered:
		given := r.askAnswer(ask, row.options)
		row.answer = &given
	case asks.StateResolved:
		var resolution model.AskResolution
		if ask.Withdrawn {
			resolution = docs.AskResolution(model.AskResolutionWithdrawn, api.WithdrawnReason(r.plan.issues[ask.Issue].Key), seedAuthor, ask.CreatedAt)
		} else {
			resolution = docs.AskResolution("resolved", r.plan.vocabulary.phrase(r.random, 4), seedAuthor, ask.CreatedAt)
		}
		row.resolution = &resolution
	}
	return row, nil
}

// askStoreWrite is what the asks of batch are in the node and tuple store, and whether each ask's
// row names its node, as commentStoreWrite is for a batch of comments: all of it drawn from the
// plan and the batch's draws alone, so the batch states it before it writes a row.
//
// An ask is stated as the server's create states it (graphstore.AskFacts, which api's createAskFor
// writes before the row): its node - project-visible, live, in its owner's project, made by the
// seed's person at the row's own time - the documents it is anchored to, owned by and part of
// (askPlaces), and who asked it. AskFacts answers whether the row names the node: not where a
// document's address is past the store's bound, which no seeded address is. An ask the seed writes
// answered or resolved, and whose row names its node, is stated beside that as the one writer of
// an answer state states the answer state a marked row holds (asks.Settle), through the builder
// the boot step's backfill states a row's answer state with (asks.AnswerFacts): its answer state,
// the answer's words, selection and time and the person who gave it, or the resolution. That
// answer and that resolution are the seed's person's at the ask's own time (drawAsk, askAnswer),
// so each is stated by that person then.
//
// All of it is stated under the ask's opening event (askOpenedEventID), which the batch copies
// after its rows, as the server's own writers name the event that recorded what they state: the
// create states the ask's node and facts under its ask.opened (api's openAsk, through
// graphstore.QueueCaused), and the boot step's backfill states a row's create facts under its
// ask.opened and its answer state under the newest event that wrote it (graphcensus.BackfillAsks'
// writeAskBatch), which for a seeded ask is its opening: the seed writes no other event of an ask
// it writes answered or resolved. The decisions step's catch-up (docs.DecisionStep: caughtUpRead,
// applyCaughtUpEvent) settles an ask to the state each of its events records where no tuple of its
// node names that event as its source_event, unless the node's newest answer_state names a newer
// one. An ask.opened records the ask open, so facts at the sentinel would have a server's first
// tick reopen every ask the seed writes answered or resolved.
//
// The person who asked and the person who answered are one node, the seed's author's, which every
// batch writes again: it goes among the batch's nodes once, under the opening event of the first
// ask that names it, and it restates the person (graphstore.Node's Restates), as commentStoreWrite
// writes the comments' author and as the backfill's ask batch writes each person once.
func (r *seedRun) askStoreWrite(batch []askRow) ([]graphstore.Node, []graphstore.Tuple, []bool, error) {
	nodes := make([]graphstore.Node, 0, len(batch)+1)
	tuples := make([]graphstore.Tuple, 0, 4*len(batch))
	marked := make([]bool, len(batch))
	people := map[[2]string]struct{}{}
	addPeople := func(made []graphstore.Node) {
		for _, node := range made {
			key := [2]string{node.Kind, node.ID}
			if _, held := people[key]; held {
				continue
			}
			people[key] = struct{}{}
			node.Restates = true
			nodes = append(nodes, node)
		}
	}
	for position, row := range batch {
		ask := row.plan
		made, facts, fits := graphstore.AskFacts(ask.ID, r.itemProject(ask.Issue, ask.Document), nil, seedAuthor,
			ask.CreatedAt, r.askOpenedEventID(row.index), r.askPlaces(ask))
		nodes = append(nodes, made[0])
		addPeople(made[1:])
		tuples = append(tuples, facts...)
		marked[position] = fits
		if !fits || ask.State == asks.StateOpen {
			continue
		}
		answerers, answerFacts, err := asks.AnswerFacts(ask.ID, ask.State, row.answer, row.resolution, seedAuthor,
			ask.CreatedAt, r.askOpenedEventID(row.index))
		if err != nil {
			return nil, nil, nil, fmt.Errorf("ask %s: %w", ask.ID, err)
		}
		addPeople(answerers)
		tuples = append(tuples, answerFacts...)
	}
	return nodes, tuples, marked, nil
}

// askPlaces is the addresses of the documents ask relates to (graphstore.AskPlaces), drawn from
// the plan as its row's columns name those documents and as graphstore.ReadAskPlaces would read
// them off the row: its owner is the document an ask on no issue belongs to (artifact_id), its
// document the one holding its block (block_artifact_id), and its anchor the document holding its
// block, else the document its anchor quotes, which for a seeded ask is the document it belongs to
// (drawAsk's anchorJSON).
func (r *seedRun) askPlaces(ask askPlan) graphstore.AskPlaces {
	var places graphstore.AskPlaces
	if ask.Document >= 0 {
		places.Owner = r.plan.documents[ask.Document].RefKey
		if ask.Anchored {
			places.Anchor = places.Owner
		}
	}
	if ask.BlockDoc >= 0 {
		places.Document = r.plan.documents[ask.BlockDoc].RefKey
		places.Anchor = places.Document
	}
	return places
}

// itemProject is the project of an item of the plan: its issue's, or its document's where it
// belongs to no issue.
func (r *seedRun) itemProject(issue, document int) string {
	if issue >= 0 {
		return r.plan.projects[r.plan.issues[issue].Project].Key
	}
	if document >= 0 {
		return r.plan.projects[r.plan.documents[document].Project].Key
	}
	return ""
}

// askOwner is the owner of ask, whose lock every writer of the ask takes (store.OwnerOf): its
// issue, or the document that owns it where no issue does. The window write of the ask's parts
// takes the same lock, read from the ask's row (refs.WriteItemWindows, refs.LockItemOwner), so a
// batch that writes those windows takes this one first: writeAsks for the asks it writes, and
// writeDeliveries for the asks it answers or declines.
func (r *seedRun) askOwner(ask askPlan) *store.Owner {
	var issueKey, artifactID *string
	if ask.Issue >= 0 {
		issueKey = &r.plan.issues[ask.Issue].Key
	}
	if ask.Document >= 0 {
		artifactID = &r.plan.documents[ask.Document].ID
	}
	return store.OwnerOf(issueKey, artifactID)
}

// writeFollowerNodes writes the session nodes of the followers one ask batch copies, and relations,
// the followed_by of each follower row's ask to its session. A session that follows an ask is a
// node of the store from the write that adds it (asks.Follow), and the batch's copy of the
// follower rows reaches no asks.Follow: so the batch writes each follower's node and the relation
// its row projects before that copy, at the sentinel, as graphcensus' follower pass states a row
// it finds no event for (backfillAskFollowers): the seed writes no follower event, which is all
// the decisions step's catch-up reads of a follower (applyCaughtUpEvent). A follower an earlier
// batch wrote is written again, so each node restates its session (graphstore.Node's Restates):
// the seed owns no session's state or visibility, so a node written again keeps the ones the store
// holds, and a node the store does not hold yet is made as graphstore.SessionNode states it.
// Without it a seeded ask's followed_by edges would answer no node in any read, and the census
// would report every follower. The nodes and the relations go in one graphstore.Write, which takes
// the node rows in ascending (kind, id) and appends their base attributes and the relations after
// them. A follower row names its ask's node, which the batch wrote before its asks rows
// (askStoreWrite), and no session's, so where the copy falls beside this moves no lock of the
// store's order.
func writeFollowerNodes(ctx context.Context, tx pgx.Tx, nodes []graphstore.Node, relations []graphstore.Tuple) error {
	for index := range nodes {
		nodes[index].Restates = true
	}
	if err := graphstore.Write(ctx, tx, nodes, relations); err != nil {
		return fmt.Errorf("the ask followers' nodes: %w", err)
	}
	return nil
}

// indexAskParts records the parts of ask as its row stands - its question, each option and the
// answer it holds - at `at`, with the server's own indexer, in the caller's transaction. The
// seed's transaction joins no write phase of anyone's, so it reads the index the ask holds - none
// for an ask whose row was just inserted, the parts it was written with for an ask a delivery
// answers or declines (writeDeliveries) - plans the parts against it and runs the plan's
// statements at once, as a batch of their own, the way a writer that queues no write phase indexes
// an item it wrote (refs.IndexItem). The parts are read through a reader of the ask's own
// (refs.NewReader), as every other write of an ask reads them.
//
// A write of the parts alone reconciles the question's own references after them and settles the
// ask's row of the forms queue there (refs.Replacement.SettlingForms), as the server's write of an
// answer or a resolution does. It plans them with no read of its own (refs.PlanReplaceFrom),
// against the edges the read of the ask's index found (refs.ItemIndex.HeldRefs), and for each of
// its two callers those are every edge the ask holds. An ask whose row writeAsks has just inserted
// holds none: its mentions are written after its parts, at the end of the batch, and the read of
// an index the ask does not hold yet returns before it reads any reference, so it finds none. An
// ask that a delivery answers or declines (transitionAsk) is one writeAsks indexed, and the read
// of an indexed ask's index reads its references, with the predicate refs.HeldTargets reads them
// by, in the statement that reads its parts' links.
func indexAskParts(ctx context.Context, tx pgx.Tx, ask model.Ask, at time.Time) error {
	partIndex, err := refs.ReadItemIndex(ctx, tx, refs.ItemAsk, ask.ID)
	if err != nil {
		return fmt.Errorf("index the parts of ask %s: %w", ask.ID, err)
	}
	reader := refs.NewReader(ctx, tx, ask.Author, "ask", ask.ID, seedOrigins)
	parts, err := refs.PlanAskParts(partIndex, reader, ask, at)
	if err != nil {
		return err
	}
	found := text.Refs(reader.Mentions(ask.Question))
	held, _ := partIndex.HeldRefs()
	questionRefs := refs.PlanReplaceFrom(held, "ask", ask.ID, found, &at).SettlingForms()
	if err := store.RunWrite(ctx, tx, func(b *store.WriteBatch) error {
		parts.Queue(b)
		questionRefs.Queue(b)
		return nil
	}); err != nil {
		return fmt.Errorf("index the parts of ask %s: %w", ask.ID, err)
	}
	// The index records the parts and leaves their windows to the block-index tick's window arm
	// (refs.queueRecordIndexed), so the seed writes them here as that arm would: a seeded
	// database a server has to window is one it would rewrite.
	if _, err := refs.WriteItemWindows(ctx, tx, refs.ItemAsk, ask.ID); err != nil {
		return fmt.Errorf("write the windows of ask %s: %w", ask.ID, err)
	}
	return nil
}

// askAnswer is the answer an answered ask holds, in the shape the answer route writes
// (api/ask_transitions.go): the answerer, the option it chose when the ask offers any, the text
// it was given and its time. The part index reads the stored answer as a model.AskAnswer, takes
// it as a part of its own and records its answerer as that part's maker (refs.askPartMakers), so
// an answer of another shape would index as a part no answer of the server's ever is. Its time is
// the ask's own, the one time every row and event of a seeded ask carries.
func (r *seedRun) askAnswer(ask askPlan, options []model.AskOption) model.AskAnswer {
	selected := []string{}
	if len(options) > 0 {
		selected = []string{options[0].Label}
	}
	given := r.plan.vocabulary.phrase(r.random, 6)
	return model.AskAnswer{User: seedAuthor.ID, Selected: selected, Text: &given, At: ask.CreatedAt}
}

// writeComments writes the comments, indexes each one's blocks with the server's own indexer
// (refs.IndexItem) and writes the comment's own mentions. An edited comment is indexed twice, as
// its write and its edit indexed it: the blocks the edit dropped keep their rows with a null
// position.
//
// A reply names the block it answers in replies_to_block, as the create route writes it
// (api/reply_blocks.go): a block of the comment it replies to, or the part of the ask it answers,
// whose node id starts `ask/`. The view reads the two as edges to a comment_block and to an
// ask_block, telling them apart by that prefix.
//
// Who wrote a comment is written as the server's comment write writes it (api/comment_create.go).
// The row holds the author as the model encodes it, which is the value the comment's node holds
// as made_by, and the batch states what graphstore.QueueAuthored states of each comment
// (graphstore.AuthorFacts): the author's node, the comment's authored_by tuple to it and the
// aliases the server proved of the author (commentStoreWrite). The store census holds each
// comment row to its node and its authored_by, so a seeded comment answers it as a comment the
// server wrote does. seedActor's display name is a key no model.Actor carries, so a row holding
// seedActor would disagree with its own node.
func (r *seedRun) writeComments(ctx context.Context) error {
	hasAnswers, err := r.commentsCarryAnswers(ctx)
	if err != nil {
		return err
	}
	columns := "id, issue_key, artifact_id, author, body, anchor, reply_to, resolved, created_at, ask_id, replies_to_block, edited_at"
	parameters := "$1, $2, $3, $4::jsonb, $5, $6::jsonb, $7, $8, $9, $10, $11, $12"
	next := 13
	if hasAnswers {
		columns += ", answers"
		parameters += fmt.Sprintf(", $%d", next)
		next++
	}
	// The address of the comment's own node, which the batch writes before its first row.
	columns += ", node_kind, node_address"
	parameters += fmt.Sprintf(", $%d, $%d", next, next+1)
	insert := "insert into comments (" + columns + ") values (" + parameters + ")"
	author, err := json.Marshal(seedAuthor)
	if err != nil {
		return fmt.Errorf("encode the comments' author: %w", err)
	}
	// AuthorFacts states nothing of an author that names nobody, so a comment of such an author
	// would name an author on its row and hold no authored_by. The seed refuses that author once,
	// before its first batch, and commentStoreWrite relies on it.
	if _, _, ok := graphstore.AuthorOf(seedAuthor); !ok {
		return fmt.Errorf("the seed's author %s names nobody the store can name", seedAuthor.ID)
	}
	return r.inBatches(ctx, "comments", len(r.plan.comments), batchItems, func(ctx context.Context, tx pgx.Tx, from, to int) error {
		// The nodes the batch's rows project, their author's node, and what each of them
		// states, written before any row names one: the composite foreign key on
		// (node_kind, node_address) is checked inside the statement that writes the row, so a
		// node written after it would be too late. The seed appends no event of its own, so
		// all of it takes the sentinel.
		nodes, tuples := r.commentStoreWrite(from, to)
		if err := graphstore.Write(ctx, tx, nodes, tuples); err != nil {
			return fmt.Errorf("write the comment nodes of %d to %d: %w", from, to, err)
		}
		mentions := newMentionRows("comment")
		for index := from; index < to; index++ {
			comment := r.plan.comments[index]
			mention := ""
			if comment.MentionTo >= 0 {
				mention = r.plan.mentionText(comment.MentionTo, comment.MentionNth)
			}
			body := r.plan.itemBody(r.random, comment.Blocks, mention, itemBodyBytes)
			var issueKey, artifactID, anchor, repliesTo, askID *string
			var editedAt any
			if comment.Issue >= 0 {
				issueKey = &r.plan.issues[comment.Issue].Key
			}
			if comment.Document >= 0 {
				artifactID = &r.plan.documents[comment.Document].ID
			}
			if comment.Anchored {
				document := r.plan.documents[comment.Document]
				block := firstParagraphBlock
				if comment.TableRow {
					block = r.tableRow
				}
				value := anchorJSON(document.ID, block, document.Versions, r.plan.vocabulary.phrase(r.random, 4))
				anchor = &value
			}
			if comment.RepliesTo >= 0 {
				node := "comment/" + r.plan.comments[comment.RepliesTo].ID + "#b1"
				repliesTo = &node
			}
			if comment.Ask >= 0 {
				askID = &r.plan.asks[comment.Ask].ID
			}
			if comment.AskPart {
				node := "ask/" + r.plan.asks[comment.Ask].ID + "#" + askQuestionBlock
				repliesTo = &node
			}
			var replyTo *string
			if comment.ReplyTo >= 0 {
				replyTo = &r.plan.comments[comment.ReplyTo].ID
			}
			answers := replyTo
			if comment.RepliesTo >= 0 {
				answers = &r.plan.comments[comment.RepliesTo].ID
			}
			if comment.Edited {
				editedAt = comment.CreatedAt.Add(time.Hour)
			}
			arguments := []any{comment.ID, issueKey, artifactID, author, body, anchor, replyTo, index%5 == 0,
				comment.CreatedAt, askID, repliesTo, editedAt}
			if hasAnswers {
				arguments = append(arguments, answers)
			}
			arguments = append(arguments, graphstore.KindComment, comment.ID)
			if _, err := tx.Exec(ctx, insert, arguments...); err != nil {
				return fmt.Errorf("comment %s: %w", comment.ID, err)
			}
			if comment.Edited {
				// The body before the edit held one block more. Indexing it first and the
				// stored body second is the order the write and the edit ran in, and it leaves
				// the dropped block with a null position.
				longer := body + "\n\n" + r.plan.vocabulary.phrase(r.random, 12) + "."
				if _, err := refs.IndexItem(ctx, tx, refs.ItemComment, comment.ID, longer, seedOrigins,
					comment.CreatedAt, text.ExtractAt(longer, seedOrigins), nil); err != nil {
					return fmt.Errorf("index comment %s before its edit: %w", comment.ID, err)
				}
			}
			at := comment.CreatedAt
			if comment.Edited {
				at = comment.CreatedAt.Add(time.Hour)
			}
			located := text.ExtractAt(body, seedOrigins)
			if _, err := refs.IndexItem(ctx, tx, refs.ItemComment, comment.ID, body, seedOrigins, at,
				located, nil); err != nil {
				return fmt.Errorf("index comment %s: %w", comment.ID, err)
			}
			// The windows the index no longer writes, as the tick's window arm writes them
			// (refs.WriteItemWindows): one set, over the body the comment is left holding.
			if _, err := refs.WriteItemWindows(ctx, tx, refs.ItemComment, comment.ID); err != nil {
				return fmt.Errorf("write the windows of comment %s: %w", comment.ID, err)
			}
			mentions.add(comment.ID, text.Refs(located), comment.CreatedAt)
		}
		return mentions.write(ctx, tx)
	})
}

// commentsCarryAnswers reads whether the schema's comments table has the answers column
// (migration 20261105014808). A database migrated from a release before that column has none,
// and the seed fills it with --no-migrate, so every writer and reader of a comment row asks first.
func (r *seedRun) commentsCarryAnswers(ctx context.Context) (bool, error) {
	var hasAnswers bool
	if err := r.database.Pool.QueryRow(ctx, `select exists (
		select 1 from information_schema.columns
		where table_schema = current_schema() and table_name = 'comments' and column_name = 'answers'
	)`).Scan(&hasAnswers); err != nil {
		return false, fmt.Errorf("read whether comments carries answers: %w", err)
	}
	return hasAnswers, nil
}

// commentStoreWrite is what the comments from..to are in the node and tuple store: each
// comment's node - project-visible, live, made by the seed's author at the row's own time - and
// the artifact the comment is anchored to and the artifact that owns it, each stated only where
// the comment has one (graphstore.CommentFacts), and who wrote the comment. The node write states
// the two base attributes every node carries (graphstore.Write). All of it is drawn from the plan
// alone, so the batch can state it before it writes a row.
//
// Who wrote a comment is what graphstore.AuthorFacts states of it, which is what
// graphstore.QueueAuthored writes for a comment of the server's: the comment's authored_by tuple
// and the aliases the server proved of its author go among the comment's own tuples, and the
// author's node goes among the batch's nodes once, as AuthorFacts makes it for the batch's first
// comment. The batch's one graphstore.Write then takes every node row before it appends a tuple,
// which is the store's lock order. Every batch writes the author's node again, so it restates the
// author (graphstore.Node's Restates), as the backfill's comment write does: no comment owns its
// author's state or visibility, so a later batch keeps the ones the store holds, and only the
// first batch makes the author's node, at the time of the first comment the seed writes, as
// QueueAuthored makes it at the first comment that names it. writeComments refused an author that
// names nobody before its first batch, so every comment here names one.
func (r *seedRun) commentStoreWrite(from, to int) ([]graphstore.Node, []graphstore.Tuple) {
	nodes := make([]graphstore.Node, 0, to-from+1)
	tuples := make([]graphstore.Tuple, 0, 3*(to-from))
	var authors []graphstore.Node
	for index := from; index < to; index++ {
		comment := r.plan.comments[index]
		// A seeded comment is anchored only to the document it belongs to, which is the
		// document whose address its row's artifact_id names.
		anchor, owner := "", ""
		if comment.Document >= 0 {
			owner = r.plan.documents[comment.Document].RefKey
			if comment.Anchored {
				anchor = owner
			}
		}
		var node graphstore.Node
		node, tuples = graphstore.CommentFacts(tuples, comment.ID, seedAuthor, comment.CreatedAt, graphstore.NoEvent,
			anchor, owner, r.itemProject(comment.Issue, comment.Document), nil)
		nodes = append(nodes, node)
		made, facts, _ := graphstore.AuthorFacts(graphstore.KindComment, comment.ID, seedAuthor, comment.CreatedAt, graphstore.NoEvent)
		if index == from {
			authors = made
		}
		tuples = append(tuples, facts...)
	}
	for index := range authors {
		authors[index].Restates = true
	}
	nodes = append(nodes, authors...)
	return nodes, tuples
}

// writeMessages writes the issue threads and indexes each message's blocks. Every fiftieth
// message is indexed twice, the first time from a body one block longer: that is a reindex under
// a parser reading the same text as fewer blocks, which leaves a message block with a null
// position - the state the view's filter on message_blocks is written for.
func (r *seedRun) writeMessages(ctx context.Context) error {
	return r.inBatches(ctx, "messages", len(r.plan.messages), batchItems, func(ctx context.Context, tx pgx.Tx, from, to int) error {
		mentions := newMentionRows("message")
		// Each message's node goes in before any row of the batch, in its issue's project, as the
		// server's message create writes it; every seeded message is on an issue. The issues'
		// owner locks come first, as for the asks (writeAsks): the window write takes them.
		nodes := make([]graphstore.Node, 0, to-from)
		owners := make([]store.Owner, 0, to-from)
		for index := from; index < to; index++ {
			message := r.plan.messages[index]
			nodes = append(nodes, graphstore.MessageNode(message.ID, r.itemProject(message.Issue, -1), nil, seedAuthor, message.CreatedAt))
			owners = append(owners, store.IssueOwner(r.plan.issues[message.Issue].Key))
		}
		if err := store.LockOwners(ctx, tx, owners...); err != nil {
			return fmt.Errorf("the messages' owners: %w", err)
		}
		if err := graphstore.Write(ctx, tx, nodes, nil); err != nil {
			return fmt.Errorf("the messages' nodes: %w", err)
		}
		for index := from; index < to; index++ {
			message := r.plan.messages[index]
			mention := ""
			if message.MentionTo >= 0 {
				mention = r.plan.mentionText(message.MentionTo, message.MentionNth)
			}
			body := r.plan.itemBody(r.random, message.Blocks, mention, itemBodyBytes)
			var inReplyTo, repliesTo *string
			if message.InReplyTo >= 0 {
				inReplyTo = &r.plan.messages[message.InReplyTo].ID
			}
			if message.RepliesTo >= 0 {
				node := "message/" + r.plan.messages[message.RepliesTo].ID + "#b1"
				repliesTo = &node
			}
			if _, err := tx.Exec(ctx, `
				insert into messages (id, issue_key, author, body, created_at, in_reply_to, replies_to_block)
				values ($1, $2, $3::jsonb, $4, $5, $6, $7)
			`, message.ID, r.plan.issues[message.Issue].Key, seedActor, body, message.CreatedAt,
				inReplyTo, repliesTo); err != nil {
				return fmt.Errorf("message %s: %w", message.ID, err)
			}
			if message.Reindexed {
				longer := body + "\n\n" + r.plan.vocabulary.phrase(r.random, 12) + "."
				if _, err := refs.IndexItem(ctx, tx, refs.ItemMessage, message.ID, longer, seedOrigins,
					message.CreatedAt, text.ExtractAt(longer, seedOrigins), nil); err != nil {
					return fmt.Errorf("index message %s under the older parser: %w", message.ID, err)
				}
			}
			located := text.ExtractAt(body, seedOrigins)
			if _, err := refs.IndexItem(ctx, tx, refs.ItemMessage, message.ID, body, seedOrigins,
				message.CreatedAt, located, nil); err != nil {
				return fmt.Errorf("index message %s: %w", message.ID, err)
			}
			if _, err := refs.WriteItemWindows(ctx, tx, refs.ItemMessage, message.ID); err != nil {
				return fmt.Errorf("write the windows of message %s: %w", message.ID, err)
			}
			mentions.add(message.ID, text.Refs(located), message.CreatedAt)
		}
		if err := mentions.write(ctx, tx); err != nil {
			return err
		}
		return r.writeSessionMention(ctx, tx, from, to)
	})
}

// writeSessionMention writes the one mention whose target is a session. `session` is a node kind
// refs/graph.go's nodeRegistry resolves, but text/refs.go's grammar names no session, so no body
// can write this row: a build that addressed sessions would write it, and the backlink count
// reads `refs` for every kind the registry resolves, so the data set holds one.
func (r *seedRun) writeSessionMention(ctx context.Context, tx pgx.Tx, from, to int) error {
	if from > 0 || to == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, `
		insert into refs (from_kind, from_id, to_kind, to_id, created_at)
		values ('message', $1, 'session', $2, $3)
		on conflict do nothing
	`, r.plan.messages[0].ID, r.plan.sessions[0], r.plan.messages[0].CreatedAt)
	return err
}

// mentionRows collects the `refs` rows one batch of items writes. The targets are read out of
// each body by text.ExtractAt and refs.TargetOf, the same reading the server's own indexer makes,
// so the rows are the rows a write of that body would leave.
type mentionRows struct {
	kind                string
	ids, kinds, targets []string
	times               []time.Time
	seen                map[[3]string]struct{}
}

func newMentionRows(kind string) *mentionRows {
	return &mentionRows{kind: kind, seen: map[[3]string]struct{}{}}
}

// add collects the rows mentioned leaves for the item id, which is text.ExtractAt's reading of
// the item's body read as references: the caller already made that reading for the indexer, so
// the body is scanned once.
func (m *mentionRows) add(id string, mentioned []text.Ref, at time.Time) {
	for _, ref := range mentioned {
		target, ok := refs.TargetOf(ref)
		if !ok {
			continue
		}
		key := [3]string{id, target.Kind, target.ID}
		if _, held := m.seen[key]; held {
			continue
		}
		m.seen[key] = struct{}{}
		m.ids = append(m.ids, id)
		m.kinds = append(m.kinds, target.Kind)
		m.targets = append(m.targets, target.ID)
		m.times = append(m.times, at)
	}
}

func (m *mentionRows) write(ctx context.Context, tx pgx.Tx) error {
	if len(m.ids) == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, `
		insert into refs (from_kind, from_id, to_kind, to_id, created_at)
		select $1, r.id, r.kind, r.target, r.at
		from unnest($2::text[], $3::text[], $4::text[], $5::timestamptz[]) as r (id, kind, target, at)
		on conflict (from_kind, from_id, to_kind, to_id) do nothing
	`, m.kind, m.ids, m.kinds, m.targets, m.times)
	if err != nil {
		return fmt.Errorf("write %s mentions: %w", m.kind, err)
	}
	return nil
}
