package main

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/api"
	"github.com/sjawhar/envoy/internal/dispatch/asks"
	"github.com/sjawhar/envoy/internal/dispatch/graphcensus"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// assertAsksNameTheirNodes holds the seeded asks and their followers to the nodes their rows name.
// graphcensus.AsksOwed, the probe on which a server's boot runs the asks backfill before it serves
// (docs' DecisionStep.Boot), answers false. Every asks row names its own node (node_kind ask,
// node_address its id), which graph_nodes holds, and that node states the answer state the row
// holds - open where it states none, as every read of a marked ask lays the node over the row
// (api's askNodeStateOf) - the words of an answered ask's answer, and a resolved ask's resolution.
// Every ask_followers row names its ask's node too, which graph_nodes holds, and each ask's node
// holds a current followed_by to each session its follower rows name, and to no other. The data
// set must hold asks open, answered, resolved, withdrawn and declined - the seed writes the first
// three, withdraws the asks its cycle leaves open on a closed issue (planAsks), and its deliveries
// answer some more and decline others - and followers, or the check reads nothing of one of them,
// and fails.
func assertAsksNameTheirNodes(t *testing.T, database *store.Store) {
	t.Helper()
	ctx := context.Background()
	// kept for one release: decisions-step
	owed, err := graphcensus.AsksOwed(ctx, database)
	if err != nil {
		t.Fatalf("ask graphcensus.AsksOwed over the seeded database: %v", err)
	}
	if owed {
		t.Error("graphcensus.AsksOwed answers true over the seeded database, so a server's boot runs the asks backfill before it serves")
	}

	var followerRows, followersUnnamed int
	if err := database.Pool.QueryRow(ctx, `
		select count(*), count(*) filter (
			where f.node_kind is distinct from $1 or f.node_address is distinct from f.ask_id::text
			   or not exists (select 1 from graph_nodes n where n.kind = f.node_kind and n.id = f.node_address))
		from ask_followers f
	`, graphstore.KindAsk).Scan(&followerRows, &followersUnnamed); err != nil {
		t.Fatalf("read the ask followers' node columns: %v", err)
	}
	if followerRows == 0 {
		t.Error("the seed wrote no ask follower, so this check proves nothing of them")
	}
	if followersUnnamed != 0 {
		t.Errorf("%d of %d ask_followers rows name no node of their ask that graph_nodes holds", followersUnnamed, followerRows)
	}

	type askRead struct {
		id, state, nodeKind, nodeAddress string
		nodeHeld                         bool
		answer                           *model.AskAnswer
		resolution                       *model.AskResolution
		followers                        []string
	}
	rows, err := database.Pool.Query(ctx, `
		select k.id::text, k.state, coalesce(k.node_kind, ''), coalesce(k.node_address, ''),
		       exists (select 1 from graph_nodes n where n.kind = k.node_kind and n.id = k.node_address),
		       k.answer, k.resolution,
		       coalesce((select array_agg(f.session_id order by f.session_id)
		                 from ask_followers f where f.ask_id = k.id), '{}')
		from asks k
		order by k.id`)
	if err != nil {
		t.Fatalf("read the asks: %v", err)
	}
	read, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (askRead, error) {
		var ask askRead
		err := row.Scan(&ask.id, &ask.state, &ask.nodeKind, &ask.nodeAddress, &ask.nodeHeld,
			&ask.answer, &ask.resolution, &ask.followers)
		return ask, err
	})
	if err != nil {
		t.Fatalf("read the asks: %v", err)
	}
	seen := map[string]int{}
	var wrong []string
	for _, ask := range read {
		shape := ask.state
		if ask.resolution != nil {
			shape += " " + ask.resolution.Kind
		}
		seen[shape]++
		if ask.nodeKind != graphstore.KindAsk || ask.nodeAddress != ask.id || !ask.nodeHeld {
			wrong = append(wrong, fmt.Sprintf("ask %s names node %q/%q (held %t), not its own", ask.id,
				ask.nodeKind, ask.nodeAddress, ask.nodeHeld))
			continue
		}
		state, held, err := graphstore.CurrentValue(ctx, database.Pool, graphstore.KindAsk, ask.id, graphstore.TupleAnswerState)
		if err != nil {
			t.Fatalf("read the answer state of ask %s: %v", ask.id, err)
		}
		if !held {
			state = asks.StateOpen
		}
		if state != ask.state {
			wrong = append(wrong, fmt.Sprintf("ask %s is %s on its row and %s on its node", ask.id, ask.state, state))
		}
		if ask.state == asks.StateAnswered && ask.answer != nil && ask.answer.Text != nil {
			words, _, err := graphstore.CurrentValue(ctx, database.Pool, graphstore.KindAsk, ask.id, graphstore.TupleAnswer)
			if err != nil {
				t.Fatalf("read the answer of ask %s: %v", ask.id, err)
			}
			if words != *ask.answer.Text {
				wrong = append(wrong, fmt.Sprintf("ask %s's node holds the answer %q, its row %q", ask.id, words, *ask.answer.Text))
			}
		}
		if ask.state == asks.StateResolved && ask.resolution != nil {
			stated, _, err := graphstore.CurrentValue(ctx, database.Pool, graphstore.KindAsk, ask.id, graphstore.TupleResolution)
			if err != nil {
				t.Fatalf("read the resolution of ask %s: %v", ask.id, err)
			}
			node := "unreadable " + stated
			var decoded model.AskResolution
			if json.Unmarshal([]byte(stated), &decoded) == nil {
				node = resolutionText(t, decoded)
			}
			if row := resolutionText(t, *ask.resolution); node != row {
				wrong = append(wrong, fmt.Sprintf("ask %s's node holds the resolution %s, its row %s", ask.id, node, row))
			}
		}
		followedBy, err := graphstore.CurrentOut(ctx, database.Pool, graphstore.KindAsk, ask.id,
			[]string{graphstore.TupleFollowedBy})
		if err != nil {
			t.Fatalf("read who follows ask %s: %v", ask.id, err)
		}
		sessions := make([]string, 0, len(followedBy))
		for _, tuple := range followedBy {
			sessions = append(sessions, tuple.ToID)
		}
		slices.Sort(sessions)
		if !slices.Equal(sessions, ask.followers) {
			wrong = append(wrong, fmt.Sprintf("ask %s's node is followed by %v, its follower rows name %v",
				ask.id, sessions, ask.followers))
		}
	}
	if len(wrong) > 0 {
		t.Errorf("%d of %d seeded asks disagree with their nodes, the first few: %v",
			len(wrong), len(read), wrong[:min(5, len(wrong))])
	}
	for _, shape := range []string{
		asks.StateOpen, asks.StateAnswered, asks.StateResolved + " resolved",
		asks.StateResolved + " " + model.AskResolutionWithdrawn,
		asks.StateResolved + " " + model.AskResolutionDeclined,
	} {
		if seen[shape] == 0 {
			t.Errorf("the seed wrote no ask %s, so this check proves nothing of it; it wrote %v", shape, seen)
		}
	}
}

// resolutionText is resolution as the one writer of an ask's answer state states it on the ask's
// node (asks.ResolutionValue), so the node's value, decoded, and the row's jsonb, which keeps its
// keys in its own order, read as one text where they hold one resolution.
func resolutionText(t *testing.T, resolution model.AskResolution) string {
	t.Helper()
	encoded, err := asks.ResolutionValue(resolution)
	if err != nil {
		t.Fatalf("encode a resolution: %v", err)
	}
	return encoded
}

// assertNoClosedIssueHoldsAnOpenAsk holds the seeded asks of the issues to what a close and a
// reopen leave them. The repair's own probe (api.IssueAsksOwed), which counts the issues whose asks
// api.RepairIssueAsks would withdraw or restore, counts none of either kind: no closed issue holds
// an open ask, and no open issue a withdrawn one. The asks of the closed issues hold every state a
// close leaves - answered, resolved and withdrawn - so the plan placed asks of each state on them
// and this reads something of each. And every withdrawn ask is on a closed issue and holds the
// reason that issue's close records (api.WithdrawnReason). That each ask's node states what its
// row holds is assertAsksNameTheirNodes's to hold.
func assertNoClosedIssueHoldsAnOpenAsk(t *testing.T, database *store.Store) {
	t.Helper()
	ctx := context.Background()
	closedWithOpen, openWithWithdrawn, err := api.IssueAsksOwed(ctx, database)
	if err != nil {
		t.Fatalf("ask api.IssueAsksOwed over the seeded database: %v", err)
	}
	if closedWithOpen != 0 || openWithWithdrawn != 0 {
		t.Errorf("api.IssueAsksOwed counts %d closed issues holding an open ask and %d open issues holding a withdrawn ask over the seeded database, so a server's boot runs api.RepairIssueAsks over them",
			closedWithOpen, openWithWithdrawn)
	}

	rows, err := database.Pool.Query(ctx, `
		select a.state || coalesce(' ' || (a.resolution->>'kind'), ''), count(*)
		from asks a join issues i on i.key = a.issue_key
		where i.closed_at is not null
		group by 1`)
	if err != nil {
		t.Fatalf("read the asks of the closed issues: %v", err)
	}
	seen := map[string]int{}
	var shape string
	var count int
	if _, err := pgx.ForEachRow(rows, []any{&shape, &count}, func() error {
		seen[shape] = count
		return nil
	}); err != nil {
		t.Fatalf("read the asks of the closed issues: %v", err)
	}
	for _, shape := range []string{
		asks.StateAnswered, asks.StateResolved + " resolved",
		asks.StateResolved + " " + model.AskResolutionWithdrawn,
	} {
		if seen[shape] == 0 {
			t.Errorf("the seed wrote no ask %s on a closed issue, so this check proves nothing of it; the closed issues hold %v", shape, seen)
		}
	}

	withdrawn, err := database.Pool.Query(ctx, `
		select a.id::text, coalesce(a.issue_key, ''), coalesce(i.closed_at is not null, false),
		       coalesce(a.resolution->>'reason', '')
		from asks a left join issues i on i.key = a.issue_key
		where a.state = $1 and a.resolution->>'kind' = $2
		order by a.id`, asks.StateResolved, model.AskResolutionWithdrawn)
	if err != nil {
		t.Fatalf("read the withdrawn asks: %v", err)
	}
	var id, issueKey, reason string
	var closed bool
	var wrong []string
	if _, err := pgx.ForEachRow(withdrawn, []any{&id, &issueKey, &closed, &reason}, func() error {
		switch {
		case !closed:
			wrong = append(wrong, fmt.Sprintf("ask %s is withdrawn on %q, which is no closed issue", id, issueKey))
		case reason != api.WithdrawnReason(issueKey):
			wrong = append(wrong, fmt.Sprintf("ask %s is withdrawn by the close of %s with the reason %q, not %q",
				id, issueKey, reason, api.WithdrawnReason(issueKey)))
		}
		return nil
	}); err != nil {
		t.Fatalf("read the withdrawn asks: %v", err)
	}
	if len(wrong) > 0 {
		t.Errorf("%d seeded asks are withdrawn as no close withdraws one, the first few: %v",
			len(wrong), wrong[:min(5, len(wrong))])
	}
}

// assertSettleRefusesAnUnmarkedAsk holds the seed's settle step (settleOwedWork) to refusing a data
// set on which a server's boot would run the asks backfill. It runs the step once on run's database
// as the seed left it, where it passes, then clears the node columns of one ask, as a writer of the
// seed that left an ask without its node would leave it, runs it again and puts the columns back:
// the step must have refused, and named the probe it asked (graphcensus.AsksOwed). The database is
// run's own, which the seed's own run of the step settled, so the step's other writes find nothing
// left to write: the document_search fill reads its record done (store.FillDocumentSearch), and
// the search table's drain finds its queue empty, since 20261201082432's trigger on asks names no
// node column.
//
// kept for one release: decisions-step
func assertSettleRefusesAnUnmarkedAsk(t *testing.T, run *seedRun) {
	t.Helper()
	ctx := context.Background()
	if err := run.settleOwedWork(ctx); err != nil {
		t.Fatalf("the settle step refuses the data set the seed left: %v", err)
	}
	var cleared string
	if err := run.database.Pool.QueryRow(ctx, `
		update asks set node_kind = null, node_address = null
		where id = (select id from asks order by id limit 1)
		returning id::text
	`).Scan(&cleared); err != nil {
		t.Fatalf("clear the node columns of one ask: %v", err)
	}
	err := run.settleOwedWork(ctx)
	if _, restored := run.database.Pool.Exec(ctx, `update asks set node_kind = $2, node_address = id::text where id = $1::uuid`,
		cleared, graphstore.KindAsk); restored != nil {
		t.Fatalf("put back the node columns of ask %s: %v", cleared, restored)
	}
	if err == nil {
		t.Fatalf("the settle step passed a data set whose ask %s names no node", cleared)
	}
	if !strings.Contains(err.Error(), "graphcensus.AsksOwed") {
		t.Errorf("the settle step refused the data set whose ask %s names no node without naming graphcensus.AsksOwed: %v",
			cleared, err)
	}
}

// assertSettleRefusesAnAskTheRepairOwes holds the seed's settle step (settleOwedWork) to refusing a
// data set holding an issue whose asks a server's repair would withdraw or restore
// (api.RepairIssueAsks). It runs the step once on run's database as the seed left it, where it
// passes, and then makes one issue of each such kind in turn: it sets a withdrawn ask of a closed
// issue open, and opens a closed issue holding a withdrawn ask. After each change it runs the step
// and puts the row back as it was, and the step must have refused, naming the probe it asked
// (api.IssueAsksOwed). A change writes only the columns that probe reads - an ask's state and
// resolution, an issue's closed_at - on which no trigger owes an index, a grammar pass or a search
// table row, so no check the step makes before that probe refuses first. The database is run's
// own, which the seed's own run of the step settled, as assertSettleRefusesAnUnmarkedAsk's is.
func assertSettleRefusesAnAskTheRepairOwes(t *testing.T, run *seedRun) {
	t.Helper()
	ctx := context.Background()
	pool := run.database.Pool
	if err := run.settleOwedWork(ctx); err != nil {
		t.Fatalf("the settle step refuses the data set the seed left: %v", err)
	}
	refuses := func(made string, restore func() error) {
		t.Helper()
		err := run.settleOwedWork(ctx)
		if restored := restore(); restored != nil {
			t.Fatalf("put back the row changed to make %s: %v", made, restored)
		}
		if err == nil {
			t.Errorf("the settle step passed a data set holding %s", made)
			return
		}
		if !strings.Contains(err.Error(), "api.IssueAsksOwed") {
			t.Errorf("the settle step refused the data set holding %s without naming api.IssueAsksOwed: %v", made, err)
		}
	}

	var askID, resolution string
	if err := pool.QueryRow(ctx, `
		with withdrawn as (
			select id, resolution from asks
			where state = $1 and resolution->>'kind' = $2
			order by id limit 1
		)
		update asks a set state = $3, resolution = null
		from withdrawn where a.id = withdrawn.id
		returning a.id::text, withdrawn.resolution::text
	`, asks.StateResolved, model.AskResolutionWithdrawn, asks.StateOpen).Scan(&askID, &resolution); err != nil {
		t.Fatalf("set a withdrawn ask of a closed issue open: %v", err)
	}
	refuses(fmt.Sprintf("a closed issue whose ask %s is open", askID), func() error {
		_, err := pool.Exec(ctx, `update asks set state = $2, resolution = $3::jsonb where id = $1::uuid`,
			askID, asks.StateResolved, resolution)
		return err
	})

	var issueKey string
	var closedAt time.Time
	if err := pool.QueryRow(ctx, `
		with closed as (
			select key, closed_at from issues
			where key = (
				select a.issue_key from asks a
				where a.state = $1 and a.resolution->>'kind' = $2
				order by a.id limit 1
			)
		)
		update issues i set closed_at = null
		from closed where i.key = closed.key
		returning i.key, closed.closed_at
	`, asks.StateResolved, model.AskResolutionWithdrawn).Scan(&issueKey, &closedAt); err != nil {
		t.Fatalf("open a closed issue holding a withdrawn ask: %v", err)
	}
	refuses(fmt.Sprintf("an open issue, %s, holding a withdrawn ask", issueKey), func() error {
		_, err := pool.Exec(ctx, `update issues set closed_at = $2 where key = $1`, issueKey, closedAt)
		return err
	})
}
