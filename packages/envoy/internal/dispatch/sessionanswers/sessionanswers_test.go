package sessionanswers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/explaintest"
)

// TestMain runs the package's tests storetest.DefaultParallel at a time (SetDefaultParallel), under
// storetest.MainEager, which makes the answers fixture's template (answersTemplate) before the
// tests, so the tests that clone it pay for none of its writes.
func TestMain(m *testing.M) {
	storetest.SetDefaultParallel()
	os.Exit(storetest.MainEager(m, answersTemplate))
}

// A message the listener stored for a session that is not running (state 'queued') is a person's
// words the session owes an answer for exactly as a sent one is: it reaches that session when it
// runs again, so both delivery arms read the two states alike (INFRA-626). An attempt that
// failed, and one still pending, reach nobody and are left out.
func TestAQueuedDeliveryIsListedAsASentOneIs(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	for state, want := range map[string]int{"sent": 1, "queued": 1, "failed": 0, "pending": 0} {
		t.Run(state, func(t *testing.T) {
			var messageID string
			if err := database.Pool.QueryRow(ctx, `
				insert into messages (author, body, target)
				values ('{"kind":"user","id":"alice"}', $1, 'session:reader-' || $2::text)
				returning id::text
			`, "A person wrote this ("+state+").", state).Scan(&messageID); err != nil {
				t.Fatalf("seed the message: %v", err)
			}
			if _, err := database.Pool.Exec(ctx, `
				insert into message_deliveries (message_id, attempt, delivery, session_id, state)
				values ($1::uuid, 1, 'steer', 'reader-' || $2::text, $2)
			`, messageID, state); err != nil {
				t.Fatalf("seed the %s delivery: %v", state, err)
			}
			items, err := List(ctx, database.Pool, "reader-"+state, time.Now().Add(-time.Hour), false)
			if err != nil {
				t.Fatalf("list what reached the session: %v", err)
			}
			if len(items) != want {
				t.Fatalf("a %s delivery listed %d items, want %d: %#v", state, len(items), want, items)
			}
			if want == 1 && (items[0].Kind != "message" || items[0].ID != messageID) {
				t.Fatalf("a %s delivery listed %#v, want message %s", state, items[0], messageID)
			}
		})
	}
}

func TestCommandAnswersUseRecordedAttemptOutcomes(t *testing.T) {
	t.Parallel()
	f := newCommandAnswersFixture(t)
	at := f.now.Add(-time.Hour)
	target := "session:" + answersReader
	f.exec(`insert into projects (key, name, default_assignee) values ('AN', 'Answers', 'alice')`)
	f.issue("AN-1", 1, "Not a direct Send", &target, nil)
	broadcast := f.message(fixtureMessage{author: alice, body: "/cost", target: &target, at: at})
	f.exec(`
		with delivery_group as (
			insert into broadcasts (author, body, delivery) values ($1, '/cost', 'steer') returning id
		)
		update messages set broadcast_id = (select id from delivery_group) where id = $2
	`, f.encode(alice), broadcast.ID)
	f.commandDelivery(broadcast, 1, commandAttempt{mode: "steer", state: "sent", receiptAt: at})
	// These are literal examples of what the hosts store, not output produced by the reader.
	const hardStop = "The message was not sent: this session closed before the command ran."
	const waiting = "/cost is still running: it waits for the turn this session is in, or for an answer at the session's own terminal. Its output follows in another reply."
	const tokenlessRefusal = "This message was not run: the mod could not command.run: claude-envoy: $.command.run takes { command, args? } (the command's name without the slash)"
	cases := []struct {
		name, line, reply string
		mode, failure     string
		unaccepted        bool
		otherReplyAuthor  bool
		scope             string
		retry             string
		followUp          string
		afterFollowUp     string
		notListed         bool
		want              model.SessionAnswerCommandOutcome
		id                string
	}{
		{name: "Oh My Pi model pick wins over an unaccepted retry", line: "/model test/dummy",
			reply: "Model set to test/dummy.", retry: "aside", want: "ran"},
		{name: "an accepted Aside cannot become a Send on retry", line: "/effort high", mode: "aside",
			reply: "Thinking set to high.", retry: "steer", want: "ran"},
		{name: "an Aside shell ran", line: "!true", mode: "aside",
			reply: "!true\n\nThe command printed nothing.", want: "ran"},
		{name: "an Aside slash was refused", line: "/new", mode: "aside",
			reply: "/new runs only in the session's own terminal; nothing was sent.", want: "refused"},
		{name: "an Aside failed before handoff", line: "/cost", mode: "aside", failure: hardStop, want: "not_sent"},
		{name: "an Aside has no reported outcome", line: "!printf hi", mode: "aside", want: "not_known"},
		{name: "an Aside waiting notice is not a completed run", line: "/cost", mode: "aside",
			reply: waiting, want: "not_known"},
		{name: "an Aside completion follows a waiting notice", line: "/cost", mode: "aside", reply: waiting,
			followUp: "/cost ran in this session and printed nothing.", want: "ran"},
		{name: "an Aside replacement reply is not this session's outcome", line: "/cost", mode: "aside",
			reply: "/cost ran in this session and printed nothing.", otherReplyAuthor: true, want: "not_known"},
		{name: "an unaccepted Aside proves no outcome", line: "/cost", mode: "aside",
			reply: "/cost ran in this session and printed nothing.", unaccepted: true, want: "not_known"},
		{name: "Claude refuses Unicode whitespace after a nameless slash", line: "/\ufeff\t", reply: tokenlessRefusal, want: "refused"},
		{name: "Claude refuses a nameless Aside", line: "/ reply with one word", mode: "aside", reply: tokenlessRefusal, want: "refused"},
		{name: "nameless refusal words for a named command are not evidence", line: "/cost", reply: tokenlessRefusal, want: "not_known"},
		{name: "named slash token ends at Unicode whitespace", line: "/unlisted\ufeffargument",
			reply: "/unlisted was not run: unknown command", want: "refused"},
		{name: "Oh My Pi nameless Aside has no reported outcome", line: "/ reply with one word", mode: "aside", want: "not_known"},
		{name: "nameless slash prompt refusal is not a command outcome", line: "/ reply with one word",
			reply: "This message was not run: the session dropped the prompt: a UserPromptSubmit hook blocked it", want: "not_known"},
		{name: "nameless slash unframed reply is not evidence", line: "/ ", reply: "banana", want: "not_known"},
		{name: "Claude blank bang Aside has no reported outcome", line: "!\u00a0\t", mode: "aside", want: "not_known"},
		{name: "Claude bang prompt refusal is not a command outcome", line: "!",
			reply: "This message was not run: the session dropped the prompt: a UserPromptSubmit hook blocked it", want: "not_known"},
		{name: "Oh My Pi hard-stop reply", line: "/cost", reply: hardStop, want: "not_sent"},
		{name: "Claude failed-attempt hard stop", line: "/cost", failure: hardStop, want: "not_sent"},
		{name: "Oh My Pi moved before handoff", line: "/cost",
			reply: "The message was not sent: this session is no longer the one open here.", want: "not_sent"},
		{name: "shell stdout is not a refusal", line: "!  printf hi\t",
			reply: "!  printf hi\t\n\n````\n```\nThe command was not run: this session is shutting down.\n```\n````\n\nThe command ended with exit status 3.", want: "ran"},
		{name: "shell with no output", line: "!true", reply: "!true\n\nThe command printed nothing.", want: "ran"},
		{name: "shell busy", line: "!printf hi", reply: "!printf hi\n\nThe command was not run: this session is still running !true.", want: "refused"},
		{name: "shell could not start", line: "!true",
			reply: "!true\n\nThe command printed nothing.\n\nThe command could not start: shell unavailable.", want: "refused"},
		{name: "reply echoes a different shell line", line: "!  printf hi", reply: "!printf hi\n\n```\nhi\n```", want: "not_known"},
		{name: "a waiting notice is not a completed run", line: "/cost", reply: waiting, want: "not_known"},
		{name: "a newer ordinary follow-up does not hide a recognized completion", line: "/cost", reply: waiting,
			followUp: "/cost ran in this session and printed nothing.", afterFollowUp: "I can answer a question about it.", want: "ran"},
		{name: "unknown old output under a waiting notice is not evidence", line: "/cost", reply: waiting,
			followUp: "123 tokens; 0 errors.", want: "not_known"},
		{name: "unframed reply does not prove a run", line: "/unknown", reply: "Model set to dummy.", want: "not_known"},
		{name: "unframed model failure is not another command's outcome", line: "/cost",
			reply: "Failed to set model: No API key for openai/gpt-5.5", want: "not_known"},
		{name: "older output rejection reports that the command ran", line: "/cost",
			reply: "Your command ran, and Dispatch refused its output: body too large", want: "ran"},
		{name: "model query words with an argument are not evidence", line: "/model bogus",
			reply: "Current model: anthropic/claude-haiku-4-5", want: "not_known"},
		{name: "colon model query words with an argument are not evidence", line: "/models:bogus",
			reply: "Current model: anthropic/claude-haiku-4-5", want: "not_known"},
		{name: "thinking query words with an argument are not evidence", line: "/effort low",
			reply: "Thinking: off\nAvailable: off, auto, minimal, low, medium, high, xhigh", want: "not_known"},
		{name: "model query trims every JavaScript whitespace character",
			line:  "/models:\t\n\v\f\r \u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000\ufeff",
			reply: "Current model: anthropic/claude-haiku-4-5", want: "ran"},
		{name: "thinking query trims every JavaScript whitespace character",
			line:  "/effort:\t\n\v\f\r \u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000\ufeff",
			reply: "Thinking: off\nAvailable: off, auto, minimal, low, medium, high, xhigh", want: "ran"},
		{name: "model query does not trim non-JavaScript whitespace", line: "/model:\u0085",
			reply: "Current model: anthropic/claude-haiku-4-5", want: "not_known"},
		{name: "thinking query does not trim non-JavaScript whitespace", line: "/effort:\u0085",
			reply: "Thinking: off\nAvailable: off, auto, minimal, low, medium, high, xhigh", want: "not_known"},
		{name: "Claude effort refusal words are not another command's outcome", line: "/cost",
			reply: "Invalid argument: bogus. Valid options are: low, medium, high, xhigh, max, auto", want: "not_known"},
		{name: "Claude effort refusal words do not classify a colon command", line: "/effort:bogus",
			reply: "Invalid argument: bogus. Valid options are: low, medium, high, xhigh, max, auto", want: "not_known"},
		{name: "a refusal names a different slash command", line: "/cost", reply: "/other was not run: unknown command", want: "not_known"},
		{name: "reply by a replacement is not this session's outcome", line: "/cost",
			reply: "/cost ran in this session and printed nothing.", otherReplyAuthor: true, want: "not_known"},
		{name: "unaccepted Send does not take credit for a reply", line: "/cost",
			reply: "/cost ran in this session and printed nothing.", unaccepted: true, want: "not_known"},
		{name: "an unaccepted delivery failure stays out", line: "/cost", failure: hardStop, unaccepted: true, notListed: true},
		{name: "generic failure stays out", line: "/cost", failure: "listener unreachable", notListed: true},
		{name: "a failed ordinary Send stays out even with the same failure text", line: "Please wait.", failure: hardStop, notListed: true},
		{name: "ordinary Send text is unmarked", line: "Please run /model later.", reply: hardStop},
		{name: "nameless slash stopped before handoff", line: "/\u00a0not a command", reply: hardStop, want: "not_sent"},
		{name: "blank bang stopped before handoff", line: "!\u00a0\t", reply: hardStop, want: "not_sent"},
		{name: "indented command-like text", line: " /model", reply: hardStop},
		{name: "BTW stays unmarked", line: "/cost", reply: hardStop, mode: "btw", unaccepted: true},
		{name: "issue message stays unmarked", line: "/cost", scope: "issue", unaccepted: true},
		{name: "broadcast thread reply stays unmarked", line: "/cost", scope: "broadcast", unaccepted: true},
		{name: "message written by an agent for a person stays unmarked", line: "/cost", scope: "act", unaccepted: true},
		{name: "delivery to a session other than the target stays unmarked", line: "/cost", scope: "target", unaccepted: true},
		{name: "another person's retry is a command with no known outcome", line: "/cost", scope: "requester", unaccepted: true, want: "not_known"},
	}
	for i := range cases {
		tc := &cases[i]
		message := fixtureMessage{author: alice, body: tc.line, target: &target, at: at}
		switch tc.scope {
		case "issue":
			message.issue = "AN-1"
		case "broadcast":
			message.inReplyTo = broadcast
		case "act":
			message.author.Act = &model.ActorAct{Session: answersAsker}
		case "target":
			message.target = new("session:" + answersAsker)
		}
		m := f.message(message)
		tc.id = m.ID
		a := commandAttempt{mode: tc.mode, state: "sent", failure: tc.failure, receiptAt: at}
		if a.mode == "" {
			a.mode = "steer"
		}
		if !tc.unaccepted {
			a.acceptedAt = new(at.Add(time.Second))
		}
		if tc.failure != "" {
			a.state, a.receiptAt = "failed", at.Add(2*time.Second)
		}
		if tc.reply != "" {
			author := reader
			if tc.otherReplyAuthor {
				author = asker
			}
			a.reply = f.message(fixtureMessage{author: author, body: tc.reply, target: &target, inReplyTo: m, at: at.Add(2 * time.Second)})
		}
		f.commandDelivery(m, 1, a)
		if tc.followUp != "" {
			f.message(fixtureMessage{author: reader, body: tc.followUp, target: &target, inReplyTo: a.reply, at: at.Add(3 * time.Second)})
		}
		if tc.afterFollowUp != "" {
			f.message(fixtureMessage{author: reader, body: tc.afterFollowUp, target: &target, inReplyTo: a.reply, at: at.Add(4 * time.Second)})
		}
		if tc.scope == "requester" {
			f.exec(`update message_deliveries set requested_by = $2 where message_id = $1`, m.ID, f.encode(bob))
		}
		if tc.retry != "" {
			// A later delivery exists but does not run the command; its reply is not evidence.
			retry := f.message(fixtureMessage{author: reader, body: hardStop, target: &target, inReplyTo: m, at: at.Add(3 * time.Second)})
			f.commandDelivery(m, 2, commandAttempt{mode: tc.retry, state: "sent", reply: retry, receiptAt: retry.CreatedAt})
		}
	}
	f.send()
	items, err := List(t.Context(), f.database.Pool, answersReader, f.now.Add(-72*time.Hour), true)
	if err != nil {
		t.Fatal(err)
	}
	byID := make(map[string]model.SessionAnswer, len(items))
	for _, item := range items {
		byID[item.ID] = item
	}
	if item, listed := byID[broadcast.ID]; !listed || item.CommandOutcome != "" {
		t.Fatalf("broadcast should be listed without a command outcome: %+v", item)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			item, listed := byID[tc.id]
			if tc.notListed {
				if listed {
					t.Fatalf("undelivered item was listed: %+v", item)
				}
				return
			}
			if !listed || item.Text != tc.line || item.CommandOutcome != tc.want {
				t.Fatalf("listed = %t, text = %q, outcome = %q; want %q, %q", listed, item.Text, item.CommandOutcome, tc.line, tc.want)
			}
			wire, err := json.Marshal(item)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(wire), `"command_outcome"`) != (tc.want != "") {
				t.Fatalf("unexpected command_outcome presence in %s", wire)
			}
		})
	}
}

//ci:reads packages/contracts/fixtures/command-reply-outcomes.json TestCommandReplyOutcomesMatchHostFixture os.ReadFile (../../../../contracts/fixtures): the SQL classifier agrees with actual host replies
func TestCommandReplyOutcomesMatchHostFixture(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("../../../../contracts/fixtures/command-reply-outcomes.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name    string                            `json:"name"`
		Line    string                            `json:"line"`
		Reply   string                            `json:"reply"`
		Outcome model.SessionAnswerCommandOutcome `json:"outcome"`
		id      string
	}
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("the shared command reply fixture is empty")
	}
	f := newCommandAnswersFixture(t)
	at := f.now.Add(-time.Hour)
	target := "session:" + answersReader
	for i := range cases {
		tc := &cases[i]
		m := f.message(fixtureMessage{author: alice, body: tc.Line, target: &target, at: at})
		tc.id = m.ID
		var reply *writtenMessage
		if tc.Reply != "" {
			reply = f.message(fixtureMessage{author: reader, body: tc.Reply, target: &target, inReplyTo: m, at: at.Add(2 * time.Second)})
		}
		f.commandDelivery(m, 1, commandAttempt{
			mode: "steer", state: "sent", acceptedAt: new(at.Add(time.Second)),
			reply: reply, receiptAt: at.Add(2 * time.Second),
		})
	}
	f.send()
	items, err := List(t.Context(), f.database.Pool, answersReader, f.now.Add(-72*time.Hour), true)
	if err != nil {
		t.Fatal(err)
	}
	byID := make(map[string]model.SessionAnswer, len(items))
	for _, item := range items {
		byID[item.ID] = item
	}
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			got, listed := byID[tc.id]
			if !listed || got.Text != tc.Line || got.CommandOutcome != tc.Outcome {
				t.Fatalf("%q replied %q: listed %t, got %+v, want outcome %q", tc.Line, tc.Reply, listed, got, tc.Outcome)
			}
		})
	}
}

func TestCommandAnswersRespectTheCut(t *testing.T) {
	t.Parallel()
	f := newCommandAnswersFixture(t)
	at := f.now.Add(-time.Hour)
	acceptedAt, outcomeAt := at.Add(time.Second), at.Add(3*time.Second)
	target := "session:" + answersReader
	run := f.message(fixtureMessage{author: alice, body: "/effort high", target: &target, at: at})
	reply := f.message(fixtureMessage{author: reader, body: "Thinking set to high.", target: &target, inReplyTo: run, at: outcomeAt})
	f.commandDelivery(run, 1, commandAttempt{mode: "steer", state: "sent", acceptedAt: &acceptedAt, reply: reply, receiptAt: at})

	stopped := f.message(fixtureMessage{author: alice, body: "/cost", target: &target, at: at})
	f.event(stopped.owner, "message.delivery", alice, model.MessageDeliveryEventPayload{
		MessageID: stopped.ID, Attempt: 1, Delivery: "steer", SessionID: answersReader, State: "sent",
	}, at)
	f.commandDelivery(stopped, 1, commandAttempt{mode: "steer", state: "failed", acceptedAt: &acceptedAt,
		failure: "The message was not sent: this session closed before the command ran.", receiptAt: outcomeAt})
	f.send()

	for _, tc := range []struct {
		name string
		at   time.Time
		want [2]model.SessionAnswerCommandOutcome
	}{
		{"before acceptance", at, [2]model.SessionAnswerCommandOutcome{"not_known", "not_known"}},
		{"after acceptance but before the outcomes", at.Add(2 * time.Second), [2]model.SessionAnswerCommandOutcome{"not_known", "not_known"}},
		{"once both outcomes are recorded", outcomeAt, [2]model.SessionAnswerCommandOutcome{"ran", "not_sent"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			items, err := List(asof.WithCut(t.Context(), asof.CutAt(tc.at)), f.database.Pool, answersReader, tc.at.Add(-72*time.Hour), true)
			if err != nil {
				t.Fatal(err)
			}
			got := map[string]model.SessionAnswerCommandOutcome{}
			for _, item := range items {
				got[item.ID] = item.CommandOutcome
			}
			if len(items) != 2 || got[run.ID] != tc.want[0] || got[stopped.ID] != tc.want[1] {
				t.Fatalf("outcomes at the cut: %v; want run = %q, stopped = %q", got, tc.want[0], tc.want[1])
			}
		})
	}
}

// Each statement of the read at a cut can use the same destination index as the present read, but
// with both bounds of the window: the read of the publication evidence (cutPublicationQuery) and
// the read of the items (cutQuery). The evidence reads events alone, so where it leaves the items
// unknown, List answers ErrPublicationAtCutUnknown with no item lookups, even when the log is busy.
func TestTheCutAnswersReadBoundsPublicationEvidenceByTopicAndWindow(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := t.Context()
	const session = "session-reader"
	topic := contracts.LegacyAgentSubject(session)
	cut := asof.CutAt(time.Date(2026, 11, 7, 12, 0, 0, 0, time.UTC))
	since := cut.Time().Add(-72 * time.Hour)
	// The target topic has rows just outside both bounds. The window itself contains many
	// other sessions' events. Only one unconfirmed event matches both index keys.
	if _, err := database.Pool.Exec(ctx, `
		insert into events (type, actor, payload, notify, created_at, published_destinations, seq)
		select 'message.created', '{"kind":"user","id":"alice"}', '{}', false,
		       case when n < 3000 then $1::timestamptz - interval '1 microsecond'
		            when n < 6000 then $2::timestamptz + interval '1 microsecond'
		            else $1::timestamptz end,
		       array[case when n < 6000 or n = 6000 then $3::text else $3 || '-other-' || n % 80 end], 0
		from generate_series(0, 17999) n
	`, since, cut.Time(), topic); err != nil {
		t.Fatalf("seed the window and surrounding events: %v", err)
	}
	if _, err := database.Pool.Exec(ctx, `analyze events`); err != nil {
		t.Fatalf("analyze events: %v", err)
	}
	const index = "events_person_words_destinations"
	for _, statement := range []struct {
		name, sql string
		args      []any
		// evidence is whether the statement is the read of the publication evidence, which
		// reads no relation but events.
		evidence bool
	}{
		{"cutPublicationQuery", cutPublicationQuery, []any{since, topic, cut.Time()}, true},
		{"cutQuery", cutQuery, []any{session, since, topic, cut.Time()}, false},
	} {
		bound, err := asof.Bind(statement.sql, cut)
		if err != nil {
			t.Fatal(err)
		}
		plan, _ := explaintest.AnalyzedPlan(t, ctx, database.Pool, bound, statement.args...)
		scans := 0
		for _, node := range explaintest.Nodes(t, plan) {
			if node.Index == index && node.Loops > 0 {
				scans++
				if node.Loops != 1 || node.Rows != 1 ||
					!strings.Contains(node.IndexCond, "published_destinations @>") ||
					!strings.Contains(node.IndexCond, "created_at >=") ||
					!strings.Contains(node.IndexCond, "created_at <=") {
					t.Errorf("%s did not read one matching row under both bounds: %+v", statement.name, node)
				}
			}
			if statement.evidence && node.Relation != "" && node.Relation != "events" {
				t.Errorf("the publication evidence read %s (%g loops)", node.Relation, node.Loops)
			}
		}
		if scans != 1 {
			t.Fatalf("%s should scan %s once, got %d:\n%s",
				statement.name, index, scans, explaintest.Outline(t, plan))
		}
	}
	items, err := List(asof.WithCut(ctx, cut), database.Pool, session, since, true)
	if !errors.Is(err, ErrPublicationAtCutUnknown) || items != nil {
		t.Fatalf("the unconfirmed event should leave the items unknown, got %#v, %v", items, err)
	}

	// A resolution that is not a decline is not S1 evidence, even on the exact topic.
	if _, err := database.Pool.Exec(ctx, `
		update events set type = 'ask.resolved', payload = '{"resolution":{"kind":"retracted"}}'
		where created_at = $1 and published_destinations @> array[$2::text]
	`, since, topic); err != nil {
		t.Fatalf("replace the one qualifying event with a retraction: %v", err)
	}
	items, err = List(asof.WithCut(ctx, cut), database.Pool, session, since, true)
	if err != nil || items == nil || len(items) != 0 {
		t.Fatalf("the retraction and out-of-window events should give an empty list, got %#v, %v", items, err)
	}
}

// The read of a session's message deliveries (S2) is an index-only scan of
// message_deliveries_session_taken (20261114081435) over the window's range, the session's entries
// created since an hour before the window's start, never a read of every delivery the session ever
// received: through message_deliveries_session (0051), or through the window's own index by the
// session alone. It is explained twice: as the custom plan a statement's first runs get, and as
// the generic plan Postgres caches for it afterwards, which knows neither the session nor the
// window's start.
func TestTheReadOfASessionsMessageDeliveriesReadsItsWindowsRange(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	var messageID string
	if err := database.Pool.QueryRow(ctx, `
		insert into messages (author, body, target) values ('{"kind":"user","id":"alice"}', 'Broadcast.', 'session:session-0')
		returning id
	`).Scan(&messageID); err != nil {
		t.Fatalf("seed message: %v", err)
	}
	// 4,000 deliveries over 20 sessions, one an hour back from now, as long-lived sessions'
	// histories of broadcast copies, on pages every one of which is all-visible, as autovacuum
	// keeps a production table's: Postgres costs an index-only scan by that share, and with none it
	// reads the same index through a bitmap heap scan. A VACUUM after a plain insert marks a page
	// only once every snapshot in the database sees the insert committed and its commit is flushed,
	// so a server with synchronous_commit off (the seed's commit not yet flushed when VACUUM reaches
	// its pages), or a snapshot older than the seed in this database, such as an autovacuum
	// worker's, leaves none marked. So the seed is written frozen: COPY FREEZE, which writes only
	// into a table its own transaction created or truncated, marks each page all-visible as it
	// fills it, whatever any snapshot or the WAL flush says. The VACUUM then truncates the empty
	// pages COPY's bulk extension leaves past the last row, as many as the server's buffer settings
	// make it, and ANALYZE gathers the statistics.
	seed, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the seed: %v", err)
	}
	defer seed.Rollback(ctx)
	if _, err := seed.Exec(ctx, `truncate message_deliveries`); err != nil {
		t.Fatalf("truncate deliveries for the frozen copy: %v", err)
	}
	var now time.Time
	if err := seed.QueryRow(ctx, `select now()`).Scan(&now); err != nil {
		t.Fatalf("read the seed's now: %v", err)
	}
	var rows strings.Builder
	for n := 1; n <= 4000; n++ {
		fmt.Fprintf(&rows, "%s\t%d\tbtw\tsession-%d\tsent\t%s\n",
			messageID, n, n%20, now.Add(-time.Duration(n)*time.Hour).Format(time.RFC3339Nano))
	}
	if _, err := seed.Conn().PgConn().CopyFrom(ctx, strings.NewReader(rows.String()), `
		copy message_deliveries (message_id, attempt, delivery, session_id, state, created_at)
		from stdin (freeze)
	`); err != nil {
		t.Fatalf("seed deliveries: %v", err)
	}
	if err := seed.Commit(ctx); err != nil {
		t.Fatalf("commit the seed: %v", err)
	}
	if _, err := database.Pool.Exec(ctx, `vacuum analyze message_deliveries`); err != nil {
		t.Fatalf("vacuum deliveries: %v", err)
	}
	var pages, visible int
	if err := database.Pool.QueryRow(ctx, `
		select relpages, relallvisible from pg_class where oid = 'message_deliveries'::regclass
	`).Scan(&pages, &visible); err != nil {
		t.Fatalf("read the deliveries' visibility: %v", err)
	}
	if pages == 0 || visible != pages {
		t.Fatalf("the seed left %d of message_deliveries' %d pages all-visible, want every one", visible, pages)
	}

	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin explain transaction: %v", err)
	}
	defer tx.Rollback(ctx)
	explain := func(statement string, args ...any) json.RawMessage {
		t.Helper()
		var raw []byte
		if err := tx.QueryRow(ctx, "explain (format json) "+statement, args...).Scan(&raw); err != nil {
			t.Fatalf("explain %s: %v", statement, err)
		}
		return explaintest.OnePlan(t, raw)
	}

	since := time.Now().Add(-72 * time.Hour)
	const session, topic = "session-1", "notifications.agent.session-1"
	requireMessageDeliveryPlan(t, explain(query, session, since, topic), "custom plan")
	requireMessageDeliveryPlan(t, explain(commandQuery, session, since, topic), "capable custom plan")
	// Move the message test outside the ordered subquery: the result is the same, but
	// every command reads the recipient's window again before checking message IDs.
	control := strings.NewReplacer(
		"select attempt, delivery, session_id, state, created_at",
		"select message_id, attempt, delivery, session_id, state, created_at",
		"where message_id = m.id and accepted.session_id is null and cmd.head is not null",
		"where accepted.session_id is null and cmd.head is not null"+
			" and session_id = $1 and state in "+model.DeliveryTakenStatesSQL+" and created_at >= $2 - interval '1 hour'",
		"where d.session_id = $1 and d.state in",
		"where d.message_id = m.id and d.session_id = $1 and d.state in",
	).Replace(query)
	broad := explain(control, session, since, topic)
	explaintest.RequireControlFails(t, "custom plan", "window scan on each command", "a window scan from a message-keyed probe",
		broad, func(t testing.TB) { requireMessageDeliveryPlan(t, broad, "window scan on each command") })
	if _, err := tx.Exec(ctx, "prepare session_answers (text, timestamptz, text) as "+query); err != nil {
		t.Fatalf("prepare the read: %v", err)
	}
	if _, err := tx.Exec(ctx, "set local plan_cache_mode = force_generic_plan"); err != nil {
		t.Fatalf("force generic plans: %v", err)
	}
	requireMessageDeliveryPlan(t, explain(`execute session_answers('session-1', now() - interval '72 hours', 'notifications.agent.session-1')`),
		"generic plan")
	if _, err := tx.Exec(ctx, "prepare command_session_answers (text, timestamptz, text) as "+commandQuery); err != nil {
		t.Fatalf("prepare the capable read: %v", err)
	}
	requireMessageDeliveryPlan(t, explain(`execute command_session_answers('session-1', now() - interval '72 hours', 'notifications.agent.session-1')`),
		"capable generic plan")
}

// requireMessageDeliveryPlan permits only the source's one index-only scan of the window
// and the two command probes keyed by message ID, not a window scan for each command.
func requireMessageDeliveryPlan(t testing.TB, plan json.RawMessage, subject string) {
	t.Helper()
	var windows, probes int
	for _, node := range explaintest.Nodes(t, plan) {
		if node.Relation != "message_deliveries" {
			continue
		}
		switch {
		case node.Alias == "md" && node.Type == "Index Only Scan" && node.Index == "message_deliveries_session_taken" &&
			strings.Contains(node.IndexCond, "(session_id = ") && strings.Contains(node.IndexCond, "(created_at >= "):
			windows++
		case node.Alias != "md" && strings.Contains(node.IndexCond, "(message_id = "):
			probes++
		default:
			t.Errorf("%s: %s (alias %s) reads deliveries on %q, want a bounded source or a message ID probe:\n%s",
				subject, node, node.Alias, node.IndexCond, plan)
		}
	}
	if windows != 1 || probes != 2 {
		t.Errorf("%s: %d window scans, %d message ID probes; want 1 and 2:\n%s", subject, windows, probes, plan)
	}
}
