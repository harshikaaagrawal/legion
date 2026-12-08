package delivery

// The merge-group cancel's intake (recordMergeGroupCancel): which merge group events the intake
// records for the cancel and under which key, that it records each before it acknowledges the
// message, and that a record it could not write is handed back.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/githubtest"
)

// cancelTestEntries is the merge-group cancel's one entry these tests run with.
var cancelTestEntries = []cancel.Entry{{Repo: "acme/widgets", Workflow: "ci.yaml"}}

// mergeGroupFields is a merge group payload of repo as the listener writes it (contracts'
// githubPayload, `case "merge_group"`), for a group of the merge queue's whose commit is head; the
// caller adds a reason or changes a field.
func mergeGroupFields(repo, action, head string) map[string]string {
	return map[string]string{
		"kind": "merge_group", "action": action, "repo": repo, "head_sha": head,
		"head_ref": cancel.QueueRefPrefix + "main/pr-7-" + head, "base_sha": "base-" + head, "base_ref": "refs/heads/main",
	}
}

// mergeGroupEnvelope is the envelope the listener publishes of a merge group webhook whose delivery
// GUID is guid: guid as its source_event_id and in its dedupe key, and an event id of its own,
// which each publish generates anew, as a GitHub redelivery's does.
func mergeGroupEnvelope(t *testing.T, guid string, fields map[string]string) *contracts.Envelope {
	t.Helper()
	payload, err := json.Marshal(fields)
	if err != nil {
		t.Fatalf("encode the merge group payload: %v", err)
	}
	owner, name, _ := strings.Cut(strings.ToLower(fields["repo"]), "/")
	return &contracts.Envelope{
		EventID: fmt.Sprintf("event-%s-%d", guid, time.Now().UnixNano()), Source: "github", SourceEventID: guid,
		DedupeKey: "github." + guid, Topic: contracts.GithubSubject(owner, name, "merge_group"), Payload: string(payload),
		PayloadSummary: "merge_group " + fields["action"], TraceID: "trace-" + guid, IssuedAt: time.Now().UnixMilli(),
	}
}

// noGitHubRequests is an App client whose GitHub fails the test on any request at all.
func noGitHubRequests(t *testing.T) *githubapp.Client {
	t.Helper()
	return newAppClient(t, githubtest.Spec{Handle: func(w http.ResponseWriter, r *http.Request) { githubtest.Unexpected(t, w, r) }})
}

// cancelEventRow is one row of merge_group_cancel_events as the intake writes it.
type cancelEventRow struct {
	key, guid, repo, workflow, action, headRef, headSHA, baseRef, baseSHA string
	reason, outcome                                                       *string
	issued, received, due                                                 time.Time
	decided                                                               *time.Time
}

// cancelEvents reads every row of merge_group_cancel_events, in the order they were inserted.
func cancelEvents(t *testing.T, ctx context.Context, pool *store.Pool) []cancelEventRow {
	t.Helper()
	rows, err := pool.Query(ctx, `select delivery_key, source_guid, repo, workflow, action, head_ref, head_sha,
		base_ref, base_sha, reason, outcome, issued_at, received_at, next_due_at, decided_at
		from merge_group_cancel_events order by id`)
	if err != nil {
		t.Fatalf("read the merge group cancel's events: %v", err)
	}
	defer rows.Close()
	var events []cancelEventRow
	for rows.Next() {
		var e cancelEventRow
		if err := rows.Scan(&e.key, &e.guid, &e.repo, &e.workflow, &e.action, &e.headRef, &e.headSHA, &e.baseRef,
			&e.baseSHA, &e.reason, &e.outcome, &e.issued, &e.received, &e.due, &e.decided); err != nil {
			t.Fatalf("read the merge group cancel's events: %v", err)
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the merge group cancel's events: %v", err)
	}
	return events
}

// The merge-group cancel's intake records a merge group event of a repository of its entries
// (DISPATCH_MERGE_GROUP_CANCELS), with the merge window's list empty, for each action it acts on
// and only for a merge queue's ref, under the envelope's dedupe key and delivery GUID, and makes no
// GitHub request. Each row is written before the message is acknowledged; a record it could not
// write is handed back to NATS and written at a later delivery. A repeated delivery of the same
// webhook, under the same dedupe key and an event id of its own, adds no second event: it opens
// again an event decided failed and leaves an open event and one decided cancelled as they stand.
// Negative control: keyed by the envelope's event id, the repeated delivery records a second event
// and its row fails.
func TestMergeGroupCancelIntake(t *testing.T) {
	t.Parallel()

	t.Run("each event it acts on is recorded before its acknowledgement, with the merge window off", func(t *testing.T) {
		t.Parallel()
		pool, ctx := deliveryTestPool(t)
		logs := captureIntakeLogs(t)
		natsClient := intakeTestClient(t)
		intake := newIntake(tuningFor(t), natsClient, pool, deliveryTestLeases(t, pool), noGitHubRequests(t), events.NewBroker(),
			loadedSettingsCache(t, ctx, pool), unrenamed())
		intake.cancels = cancelTestEntries
		startIntake(t, intake)
		awaitBoundDurable(t, natsClient)

		destroyed := mergeGroupFields("acme/widgets", "destroyed", "h2")
		destroyed["reason"] = "invalidated"
		mainRef := mergeGroupFields("acme/widgets", "checks_requested", "h4")
		mainRef["head_ref"] = "refs/heads/main"
		recorded := []*contracts.Envelope{
			// The payload names the repository in GitHub's spelling; the entry's is recorded.
			mergeGroupEnvelope(t, "guid-asked", mergeGroupFields("Acme/Widgets", "checks_requested", "h1")),
			mergeGroupEnvelope(t, "guid-destroyed", destroyed),
			// An older listener's destroyed payload carries no reason.
			mergeGroupEnvelope(t, "guid-older", mergeGroupFields("acme/widgets", "destroyed", "h3")),
		}
		ignored := []*contracts.Envelope{
			mergeGroupEnvelope(t, "guid-main", mainRef),
			mergeGroupEnvelope(t, "guid-action", mergeGroupFields("acme/widgets", "requeued", "h5")),
		}
		unlisted := mergeGroupEnvelope(t, "guid-unlisted", mergeGroupFields("acme/gadgets", "checks_requested", "h6"))
		before := time.Now().Truncate(time.Microsecond)
		for _, envelope := range append(append(append([]*contracts.Envelope{}, recorded...), ignored...), unlisted) {
			if err := natsClient.Publish(*envelope); err != nil {
				t.Fatalf("publish %s: %v", envelope.SourceEventID, err)
			}
		}
		awaitAcknowledged(t, natsClient)
		after := time.Now()

		rows := cancelEvents(t, ctx, pool)
		if len(rows) != len(recorded) {
			t.Fatalf("the cancel's events once every message was acknowledged = %+v, want one for each of %d envelopes", rows, len(recorded))
		}
		for i, envelope := range recorded {
			var fields map[string]string
			if err := json.Unmarshal([]byte(envelope.Payload), &fields); err != nil {
				t.Fatal(err)
			}
			row := rows[i]
			wantReason := fields["reason"]
			if row.key != envelope.DedupeKey || row.guid != envelope.SourceEventID ||
				row.repo != "acme/widgets" || row.workflow != "ci.yaml" || row.action != fields["action"] ||
				row.headRef != fields["head_ref"] || row.headSHA != fields["head_sha"] || row.baseRef != fields["base_ref"] ||
				row.baseSHA != fields["base_sha"] || (row.reason == nil) != (wantReason == "") || (row.reason != nil && *row.reason != wantReason) ||
				row.outcome != nil || row.decided != nil {
				t.Errorf("the event of %s = %+v, want its envelope's dedupe key, delivery GUID and fields, the entry's repository and workflow, reason %q, and open",
					envelope.SourceEventID, row, wantReason)
			}
			if !row.issued.Equal(time.UnixMilli(envelope.IssuedAt)) || row.received.Before(before) || row.received.After(after) || !row.due.Equal(row.received) {
				t.Errorf("the event of %s was issued %s, received %s and due %s; want issued at the envelope's %s, received between %s and %s, and due then",
					envelope.SourceEventID, row.issued, row.received, row.due, time.UnixMilli(envelope.IssuedAt), before, after)
			}
		}
		var ignoredGUIDs []string
		for _, record := range logs() {
			switch record["msg"] {
			case "dispatch delivery: the merge-group cancel ignores a merge group event of an action or a ref it does not act on":
				ignoredGUIDs = append(ignoredGUIDs, fmt.Sprint(record["delivery_guid"]))
			case "dispatch delivery: process event", "dispatch delivery: a merge group event was not recorded for the merge-group cancel; handing the envelope back":
				t.Errorf("the intake logged %v", record)
			}
		}
		if strings.Join(ignoredGUIDs, " ") != "guid-main guid-action" {
			t.Errorf("the intake logged ignoring %q, want one line each for guid-main (a ref outside the merge queue) and guid-action (an action the cancel does not act on)", ignoredGUIDs)
		}
	})

	t.Run("a repeated delivery adds no event and opens only a failed one again", func(t *testing.T) {
		t.Parallel()
		pool, ctx := deliveryTestPool(t)
		in := &Intake{pool: pool, attributor: unrenamed(), cancels: cancelTestEntries, heldDurable: heldDurable{tuning: tuningFor(t)}}
		fields := mergeGroupFields("acme/widgets", "checks_requested", "h1")
		deliver := func(step string) cancelEventRow {
			t.Helper()
			// Each delivery of the webhook is published anew, with an event id of its own.
			if handled, err := in.route(ctx, nil, mergeGroupEnvelope(t, "guid-repeated", fields)); handled || err != nil {
				t.Fatalf("%s: route = %t, %v; want not handled and no error", step, handled, err)
			}
			rows := cancelEvents(t, ctx, pool)
			if len(rows) != 1 {
				t.Fatalf("%s: the cancel's events = %+v, want the one event of the delivery's dedupe key", step, rows)
			}
			return rows[0]
		}
		decide := func(outcome cancel.Outcome) {
			t.Helper()
			now := time.Now()
			claimed, ok, err := cancel.Claim(ctx, pool, "intake-test", now, now.Add(time.Minute), now.Add(time.Minute))
			if err != nil || !ok {
				t.Fatalf("claim the event: %v, %v", ok, err)
			}
			if err := cancel.Decide(ctx, pool, claimed.ID, claimed.Owner, now, outcome); err != nil {
				t.Fatalf("decide the event %s: %v", outcome, err)
			}
		}

		first := deliver("the first delivery")
		if again := deliver("a delivery while the event is open"); !again.received.Equal(first.received) || again.decided != nil {
			t.Fatalf("an open event delivered again = %+v, want it left as it was: %+v", again, first)
		}
		decide(cancel.OutcomeFailed)
		if reopened := deliver("a delivery after a failed call"); reopened.decided != nil || reopened.outcome != nil || !reopened.received.After(first.received) {
			t.Fatalf("a failed event delivered again = %+v, want it open again, received anew", reopened)
		}
		decide(cancel.OutcomeCancelled)
		if kept := deliver("a delivery after the calls succeeded"); kept.outcome == nil || *kept.outcome != string(cancel.OutcomeCancelled) {
			t.Fatalf("an event whose calls succeeded, delivered again = %+v, want it left decided cancelled", kept)
		}
	})

	t.Run("either list alone takes a repository's merge groups, and each records only its own", func(t *testing.T) {
		t.Parallel()
		pool, ctx := deliveryTestPool(t)
		group := mergeGroupEnvelope(t, "guid-key", mergeGroupFields("acme/widgets", "checks_requested", "h1"))
		data, err := json.Marshal(group)
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range []struct {
			name    string
			subject string
			window  []string
			want    string
		}{
			{name: "a merge group of the cancel's repository with the window off", subject: group.Topic, want: "merge_group acme/widgets"},
			{name: "a merge group of the window's repository", subject: group.Topic, window: []string{"acme/widgets"}, want: "merge_group acme/widgets"},
			{name: "a merge group of a repository neither list names", subject: contracts.GithubSubject("acme", "gadgets", "merge_group")},
			{name: "a review of the cancel's repository", subject: contracts.GithubSubject("acme", "widgets", "pr.7.review")},
		} {
			cancels := cancelTestEntries
			if row.window != nil {
				cancels = nil
			}
			if key, _, wanted := intakeKey(&natsgo.Msg{Subject: row.subject, Data: data}, row.window, cancels); key != row.want || wanted != (row.want != "") {
				t.Errorf("%s: intakeKey = %q, wanted %t; want %q", row.name, key, wanted, row.want)
			}
		}

		in := &Intake{pool: pool, attributor: unrenamed(), windowRepos: []string{"acme/window"}, cancels: cancelTestEntries,
			heldDurable: heldDurable{tuning: tuningFor(t)}}
		if _, err := in.route(ctx, nil, mergeGroupEnvelope(t, "guid-window", mergeGroupFields("acme/window", "checks_requested", "hw"))); err != nil {
			t.Fatalf("route the window's merge group: %v", err)
		}
		if rows := cancelEvents(t, ctx, pool); len(rows) != 0 {
			t.Fatalf("the cancel recorded %+v of a merge group of the window's repository alone", rows)
		}
		windowOnly := windowRows(t, ctx, pool)
		if !strings.Contains(windowOnly, "group hw ") {
			t.Fatalf("the window's rows = %q, want its merge group hw", windowOnly)
		}
		if _, err := in.route(ctx, nil, group); err != nil {
			t.Fatalf("route the cancel's merge group: %v", err)
		}
		if rows := cancelEvents(t, ctx, pool); len(rows) != 1 || rows[0].guid != "guid-key" {
			t.Fatalf("the cancel's events = %+v, want the cancel's merge group alone", rows)
		}
		if after := windowRows(t, ctx, pool); after != windowOnly {
			t.Fatalf("the cancel's merge group changed the window's rows:\n%s\nwant\n%s", after, windowOnly)
		}
	})

	t.Run("a record that could not be written is handed back and written at a later delivery", func(t *testing.T) {
		t.Parallel()
		pool, ctx := deliveryTestPool(t)
		logs := captureIntakeLogs(t)
		if _, err := pool.Exec(ctx, `alter table merge_group_cancel_events rename to merge_group_cancel_events_away`); err != nil {
			t.Fatalf("take the events table away: %v", err)
		}
		natsClient := intakeTestClient(t)
		intake := newIntake(tuningFor(t), natsClient, pool, deliveryTestLeases(t, pool), noGitHubRequests(t), events.NewBroker(),
			loadedSettingsCache(t, ctx, pool), unrenamed())
		intake.cancels = cancelTestEntries
		startIntake(t, intake)
		awaitBoundDurable(t, natsClient)
		before := deliveryConsumerInfo(t, natsClient).Delivered.Consumer

		envelope := mergeGroupEnvelope(t, "guid-handed-back", mergeGroupFields("acme/widgets", "checks_requested", "h1"))
		if err := natsClient.Publish(*envelope); err != nil {
			t.Fatalf("publish the merge group: %v", err)
		}
		var info *natsgo.ConsumerInfo
		waitFor(t, func() bool {
			info = deliveryConsumerInfo(t, natsClient)
			return info.Delivered.Consumer-before >= 2
		}, func() string {
			return fmt.Sprintf("the envelope was delivered %d time(s) and never handed back, though its event was not recorded: %+v",
				info.Delivered.Consumer-before, info)
		})
		handedBack := 0
		for _, record := range logs() {
			if record["msg"] == "dispatch delivery: a merge group event was not recorded for the merge-group cancel; handing the envelope back" &&
				record["level"] == "WARN" && record["delivery_guid"] == envelope.SourceEventID {
				handedBack++
			}
		}
		if handedBack == 0 {
			t.Fatalf("the intake logged no hand-back naming delivery %s: %v", envelope.SourceEventID, logs())
		}

		if _, err := pool.Exec(ctx, `alter table merge_group_cancel_events_away rename to merge_group_cancel_events`); err != nil {
			t.Fatalf("put the events table back: %v", err)
		}
		stream, err := natsClient.JS().StreamInfo(bus.Stream)
		if err != nil {
			t.Fatalf("read the stream: %v", err)
		}
		waitFor(t, func() bool {
			info = deliveryConsumerInfo(t, natsClient)
			return info.AckFloor.Stream >= stream.State.LastSeq && info.NumAckPending == 0
		}, func() string {
			return fmt.Sprintf("the envelope handed back was never acknowledged once its table was back: %+v", info)
		})
		if rows := cancelEvents(t, ctx, pool); len(rows) != 1 || rows[0].key != envelope.DedupeKey || rows[0].guid != envelope.SourceEventID {
			t.Fatalf("the cancel's events once the envelope was acknowledged = %+v, want its one event", rows)
		}
	})
}
