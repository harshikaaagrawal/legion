package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sjawhar/envoy/roleholder"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/notify"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/testwait"
	"github.com/sjawhar/legion/daemon/internal/treelifecycle"
)

// A planner whose launches run out holds its issue, and the hold is its architect's alone: the
// architect's role topic takes the held and worker-died notices once each, the held one carrying
// the failure that held the issue, and the controller's role topic takes neither, because the
// controller's skill does nothing for a hold its architect has not escalated
// (#4065).
//
// A tree architect whose own launches run out is the case the controller still hears, from an
// outbox row of its own that workflow's claimFailed writes beside the architect's row, once the
// registered controller session holds the controller's role live. Here the listener refuses the
// controller's role topic twice first, as a stream outage answers: only the controller's row
// retries, so the architect's topic is sent the worker-died once however long the controller's
// topic keeps failing, and every try carries the one key the controller's subscriber dedupes on.
// The controller's copy carries the failure record in place of the architect's reason, without
// the row's routing.
func TestARunOutHoldReachesTheArchitectAloneAndAControllerCopysRetriesNeverResendTheArchitects(t *testing.T) {
	t.Parallel()
	listener := newNoticeListener()
	server := httptest.NewServer(listener)
	t.Cleanup(server.Close)
	cfg := workflowConfigOn(t, workflowNATS(t), runOutDispatch)
	cfg.EnvoyURL = server.URL
	cfg.LaunchFailureLimit = 1
	// No controller tick runs: the first is an hour after the runtime starts (controllerFirstWake,
	// below) and the next an hour after that. A tick is an admission pass, and no pass may run
	// once failed's tree is written (the wait before that write says why).
	cfg.ControllerWakeInterval = time.Hour
	rt := fake.NewRuntime()
	rt.ScriptSpawn(fake.SpawnResult{Err: errors.New("pane launch failed")}, fake.SpawnResult{Err: errors.New("pane launch failed")})
	o := fakeRuntime(rt, &built{})
	o.workflowTokens = &workflowTokenRecorder{}
	o.controllerFirstWake = time.Hour
	d := startDaemon(t, cfg, o)

	token, err := claim.ProjectToken(cfg.Project)
	if err != nil {
		t.Fatal(err)
	}
	controllerTopic := notify.RoleTopicPrefix + string(claim.ControllerToken(token))
	registerProjectControllerAs(t, cfg.PostgresDSN, token, "ses-controller")
	listener.holds(string(claim.ControllerToken(token)), "ses-controller")
	// The registered controller is told the project's own wakes too (a tick, a free slot), so the
	// refusals and the reads of its topic below are of the notices they name alone.
	named := func(published []listenerPublish, messages ...string) []listenerPublish {
		var matched []listenerPublish
		for _, p := range published {
			if slices.Contains(messages, p.Message) {
				matched = append(matched, p)
			}
		}
		return matched
	}
	architectTopic := func(issue string) string {
		t.Helper()
		architect, err := claim.NewToken(token, issue, claim.RoleArchitect)
		if err != nil {
			t.Fatal(err)
		}
		return notify.RoleTopicPrefix + string(architect)
	}
	raw, err := pgxpool.New(context.Background(), cfg.PostgresDSN)
	if err != nil {
		t.Fatalf("open the daemon's database: %v", err)
	}
	pool := store.NewPool(raw)
	t.Cleanup(pool.Close)
	// Each issue's tree is admitted: its record, the slot its work holds and its open lifecycle are
	// written in one transaction, as promotion writes them. The lifecycle is what says the tree
	// runs now that a slot counts one issue at work, so a pass that saw the slot without it would
	// take the tree out of the workflow and its architect would be told nothing. A tree whose
	// architect the operator starts here holds its lifecycle under the operator's authority, which
	// that start asks for; every other tree holds it under the workflow's. Slot indexes are unique
	// across the shared database, so each tree takes the next free one.
	runningTree := func(issue string, authority treelifecycle.Authority) {
		t.Helper()
		if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
			records := record.NewStore()
			if err := records.PutIssue(context.Background(), tx, record.Issue{
				Key: issue, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: issue, Project: cfg.Project, Title: "held", Phase: phase.Planning, Generation: 1, Status: "in_progress", Rank: "U",
			}); err != nil {
				return err
			}
			taken, err := records.Slots(context.Background(), tx)
			if err != nil {
				return err
			}
			index := 0
			for _, slot := range taken {
				index = max(index, slot.Index+1)
			}
			if err := records.PutSlot(context.Background(), tx, record.Slot{Issue: issue, Index: index, AdmittedAt: time.Now()}); err != nil {
				return err
			}
			_, err = records.OpenTreeLifecycle(context.Background(), tx, token, issue, authority)
			return err
		}); err != nil {
			t.Fatalf("record the running tree %s: %v", issue, err)
		}
		hostWorkspace(t, cfg.StateDir, "acme/widgets", issue)
	}
	rowsOf := func(issue string) int {
		t.Helper()
		var rows int
		if err := pool.QueryRow(context.Background(), "select count(*) from outbox where issue = $1", issue).Scan(&rows); err != nil {
			t.Fatalf("count the outbox rows of %s: %v", issue, err)
		}
		return rows
	}

	// The planner's one launch the limit allows fails, and the operator is answered with it; the
	// claim is failed, and the workflow holds the issue.
	held := cfg.Project + "-1"
	runningTree(held, treelifecycle.AuthorityWorkflow)
	if status, body := d.request(http.MethodPost, "/legion/v1/operator/claims", api.SpawnRequest{Tree: held, Issue: held, Role: claim.RolePlanner, Prompt: "Plan it."}, true); status != http.StatusInternalServerError || !strings.Contains(string(body), "pane launch failed") {
		t.Fatalf("spawn the planner = %d %s, want its one launch refused", status, body)
	}
	testwait.Eventually(t, "every notice row of the hold finished and its architect told twice", func() bool {
		return rowsOf(held) == 0 && len(listener.acceptedOn(architectTopic(held))) == 2
	})
	onArchitect := listener.acceptedOn(architectTopic(held))
	if onArchitect[0].Message != "held on "+held || onArchitect[1].Message != "worker-died on "+held {
		t.Fatalf("the architect's role topic took %+v, want held then worker-died, once each", onArchitect)
	}
	heldNotices := []string{"held on " + held, "worker-died on " + held}
	if told, tried := named(listener.acceptedOn(controllerTopic), heldNotices...), named(listener.refusedOn(controllerTopic), heldNotices...); len(told) != 0 || len(tried) != 0 {
		t.Fatalf("the controller's role topic took %+v and refused %+v, want nothing of %s published to it: a hold its architect has not escalated is the architect's", told, tried, held)
	}
	// The held notice the architect reads carries the failure that held the issue: the one word for
	// what failed the claim, the sentence beside it and each count against the limit it ran out at
	// (workflow's claimFailed).
	var payload record.Notice
	if err := json.Unmarshal([]byte(onArchitect[0].Payload), &payload); err != nil {
		t.Fatalf("decode the architect's payload %q: %v", onArchitect[0].Payload, err)
	}
	limit := supervise.Limits{LaunchFailures: cfg.LaunchFailureLimit,
		PromptFailures: cfg.PromptFailureLimit, PromptRetires: cfg.PromptRetireLimit}
	want := record.Notice{Kind: "held", Role: claim.RolePlanner, Phase: phase.Planning, Failure: &record.NoticeFailure{
		Cause:          string(supervise.CauseLaunchRefused),
		Detail:         "launch failures ran out: pane launch failed",
		LaunchFailures: record.FailureBudget{Count: limit.LaunchFailures, Limit: limit.LaunchFailures},
		Deaths:         record.FailureBudget{Limit: limit.LaunchFailures},
		PromptFailures: record.FailureBudget{Limit: limit.PromptFailures},
		PromptRetires:  record.FailureBudget{Limit: limit.PromptRetires},
		// The two causes the claim recorded, which the architect reading this line has no other
		// way to learn (dispatch://INFRA-714 R6).
		StartFailure: "pane launch failed",
	}}
	if !reflect.DeepEqual(payload, want) {
		t.Fatalf("the architect's payload = %+v with failure %+v, want %+v with failure %+v beside its reason",
			payload, payload.Failure, want, want.Failure)
	}

	// A tree architect's own launch runs out on another tree, whose root is not done: the
	// controller is told from a row of its own, and its topic refuses the first two tries.
	failed := cfg.Project + "-2"
	// No admission pass may run from the moment failed's tree is written. The operator opens that
	// tree, and a tree open under the operator is not live to admission (record's treeLive), so a
	// pass would take failed out of the workflow as a slot holder it does not run and queue the
	// release of its claim; one that came before the architect's failure would also park the root,
	// whose failure then writes no controller copy (workflow's claimFailed). The steps below run no
	// pass and no controller tick runs (above), which leaves the rank reader: its answer to a read
	// that a pass of the held tree asked for is a pass of its own (admit's passFact). So the test
	// first waits until no read is out, which the state shows as a rank with no unread reason.
	//
	// A pass asks for a read only where it finds the line's rank not current (admit's needRank,
	// from promoteHolds), and needRank writes the unread reason into the stored rank state in the
	// pass's own transaction before the ask is published on its commit (askRank). Only the
	// reader's answer clears the reason (applyRankRead), and its commit ends the read and drops
	// every ask published before it; the pass that answer runs writes the reason again where it
	// asks once more. The state's unread is that stored reason, or one of its own where the stored
	// decision does not cover the line and the slot holders as they stand (blockers'
	// admissionRank). No unread therefore says that every read asked has been answered and its
	// fact applied, and that a pass over the records as they stand asks for none. The board's
	// decision has no hidden inputs (testrank.Decision), so no expiry, itself a pass, follows it.
	settled(t, d, "answer every delivery rank read it asked for", func(s api.State) bool {
		return s.Admission.Rank != nil && s.Admission.Rank.Unread == nil
	})
	runningTree(failed, treelifecycle.AuthorityOperator)
	died := "worker-died on " + failed
	listener.refuseFirstOf(controllerTopic, died, 2)
	if status, body := d.request(http.MethodPost, "/legion/v1/operator/claims", api.SpawnRequest{Tree: failed, Issue: failed, Role: claim.RoleArchitect, Prompt: "Reply ready and wait."}, true); status != http.StatusInternalServerError || !strings.Contains(string(body), "pane launch failed") {
		t.Fatalf("spawn the architect = %d %s, want its one launch refused", status, body)
	}
	testwait.Eventually(t, "every notice row of the failed architect finished and the controller's copy taken", func() bool {
		return rowsOf(failed) == 0 && len(named(listener.acceptedOn(controllerTopic), died)) == 1
	})
	if onArchitect := listener.acceptedOn(architectTopic(failed)); len(onArchitect) != 1 || onArchitect[0].Message != "worker-died on "+failed {
		t.Fatalf("the architect's role topic took %+v, want the worker-died once however often the controller's topic refused", onArchitect)
	}
	refused, taken := named(listener.refusedOn(controllerTopic), died), named(listener.acceptedOn(controllerTopic), died)[0]
	if len(refused) != 2 {
		t.Fatalf("the controller's topic refused %d publishes, want the 2 it was set to refuse", len(refused))
	}
	for _, try := range refused {
		if try.DedupeKey != taken.DedupeKey {
			t.Fatalf("a refused try carried key %q and the taken one %q, want one key across the row's tries", try.DedupeKey, taken.DedupeKey)
		}
	}
	if taken.Message != "worker-died on "+failed {
		t.Fatalf("the controller took %+v, want worker-died on %s", taken, failed)
	}
	payload = record.Notice{}
	if err := json.Unmarshal([]byte(taken.Payload), &payload); err != nil {
		t.Fatalf("decode the controller's payload %q: %v", taken.Payload, err)
	}
	// The controller's copy of the tree architect's own worker-died carries the failure record, as
	// the planner's hold above carries it to its architect, so its reason leaves out the sentence
	// the record's detail holds (workflow's deathReason); the launch recorded no pod end, so the
	// reason is empty.
	wantController := record.Notice{Kind: "worker-died", Role: claim.RoleArchitect, Phase: phase.Planning, Failure: want.Failure}
	if !reflect.DeepEqual(payload, wantController) {
		t.Fatalf("the controller's payload = %+v with failure %+v, want %+v with failure %+v",
			payload, payload.Failure, wantController, wantController.Failure)
	}
}

// runOutDispatch is workflowDispatch's board with one read more, for the run-out test alone: the
// row of the issue whose tree architect that test fails (<project>-2, its failed), GET
// /api/v2/issues/<key>?exclude=artifacts, which it answers as Dispatch's row of an issue no claim
// names, in the shape dispatch.Client.IssueRow decodes (dispatch's issueResponse). The test runs
// no admission pass over that tree, but a release of its claim that a pass queued anyway reads
// this row first (the outbox's releaseClaim) and finds no claim to release (judgeClaim), so the
// row ends. workflowDispatch's answer to the read has no body, which the client cannot decode, a
// failure that is not permanent, so the row would retry until the test's wait for the tree's
// rows ran out. Every other call of the daemon's fails the test, as workflowDispatch's do.
func runOutDispatch(t *testing.T, project string) string {
	t.Helper()
	failed := project + "-2"
	return dispatchBoard(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case servedBootCall(t, w, r, project):
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/issues":
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode([]any{}); err != nil {
				t.Errorf("write Dispatch issues: %v", err)
			}
		case r.Method == http.MethodGet && r.URL.Path == "/api/v2/issues/"+failed && r.URL.RawQuery == "exclude=artifacts":
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(map[string]any{
				"key": failed, "project": project, "title": "held", "status": "in_progress", "rank": "U",
				"last_seq": 1, "resolved_repo": "acme/widgets", "claim": nil,
			}); err != nil {
				t.Errorf("write Dispatch issue %s: %v", failed, err)
			}
		default:
			t.Errorf("Dispatch request = %s %s", r.Method, r.URL.Path)
		}
	})
}

// noticeListener is the Envoy listener's publish route as the outbox uses it: it takes every
// publish, but for the first refusals of one message on a topic (refuseFirstOf), which it answers
// 500 as a stream outage does
// (packages/envoy/cmd/listener/api.go publishHandler). A publish it takes on the role topic
// (notify.RoleTopicPrefix) of a role a test gave a live holder (holds) names that session as the
// holder it stored the message for, as the listener's 200 does (listenerwire.PublishResponse's
// holder, which notify.Publisher.Publish answers); every other publish it takes names none. Its
// role lookup (GET /v1/roles/<role>) names the live holder a test gave a role (holds), and answers
// every other role as one no claim names, as the listener's 404 does (writeRoleHolderError).
//
// refuseUnheld, which refuseUnheldRoles sets, is the real listener's answer to a publish that asks
// it to keep nothing (keep: false, as notify.Publisher.Publish sends) on the role topic of a role
// no live session holds: 404 unclaimed (writeRoleHolderError), which the outbox reads as
// notify.ErrNoHolder. A held message waits on it (the daemon's deliverHeld); a role message
// (roleMessage) and a notice to an architect whose claim ended (noticeAnswered) end undelivered.
// Each such publish is recorded among the refused (refusedOn), so a test sees what the daemon
// tried to send to a role nobody holds. It is off by default, and such a publish is then taken as
// one delivered to nobody: the rigs that leave it off do not mark the holder of every session they
// register, so the refusal would hold back messages they wait for.
type noticeListener struct {
	mu      sync.Mutex
	refuse  map[string]int
	holders map[string]string
	// refuseOnly is the message the refusals of a topic are kept for (refuseFirstOf): a publish
	// to the topic with another message is taken.
	refuseOnly   map[string]string
	refuseUnheld bool
	accepted     []listenerPublish
	refused      []listenerPublish
}

type listenerPublish struct {
	Topic     string `json:"topic"`
	Message   string `json:"message"`
	Payload   string `json:"payload"`
	DedupeKey string `json:"dedupe_key"`
}

func newNoticeListener() *noticeListener {
	return &noticeListener{refuse: map[string]int{}, holders: map[string]string{}, refuseOnly: map[string]string{}}
}

// holds makes session the live holder the listener names for role.
func (l *noticeListener) holds(role, session string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.holders[role] = session
}

// refuseUnheldRoles makes the listener refuse a publish that asks it to keep nothing on the role
// topic of a role no live session holds, as the real listener does (refuseUnheld).
func (l *noticeListener) refuseUnheldRoles() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refuseUnheld = true
}

func (l *noticeListener) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	l.mu.Lock()
	defer l.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if role, ok := strings.CutPrefix(r.URL.Path, "/v1/roles/"); ok && r.Method == http.MethodGet {
		holder, held := l.holders[role]
		if !held {
			writeUnclaimed(w, "role "+role+" is unclaimed")
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"role": role, "holder": holder, "holder_state": notify.StateLive,
			"last_seen": time.Now().UnixMilli(), "capabilities": []string{}})
		return
	}
	if r.Method != http.MethodPost || r.URL.Path != "/v1/messages/publish" {
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "not found"})
		return
	}
	var request struct {
		listenerPublish
		Keep *bool `json:"keep"`
	}
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	published := request.listenerPublish
	if l.refuse[published.Topic] > 0 && l.refuseOnly[published.Topic] == published.Message {
		l.refuse[published.Topic]--
		l.refused = append(l.refused, published)
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "nats: no response from stream"})
		return
	}
	role, onRole := strings.CutPrefix(published.Topic, notify.RoleTopicPrefix)
	holder, held := l.holders[role]
	if onRole && !held && l.refuseUnheld && request.Keep != nil && !*request.Keep {
		l.refused = append(l.refused, published)
		writeUnclaimed(w, "no holder for role "+role)
		return
	}
	l.accepted = append(l.accepted, published)
	if onRole && held {
		_ = json.NewEncoder(w).Encode(map[string]string{"holder": holder, "holder_state": notify.StateLive})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]string{})
}

// writeUnclaimed is the listener's 404 for a role no live session holds, as its role lookup and
// its publish route both answer it (writeRoleHolderError): message names the role, and the reason
// is roleholder.Unclaimed, which notify reads as notify.ErrNoHolder.
func writeUnclaimed(w http.ResponseWriter, message string) {
	w.WriteHeader(http.StatusNotFound)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": message, "reason": roleholder.Unclaimed})
}

// refuseFirstOf makes the listener refuse the next n publishes to topic that carry message.
func (l *noticeListener) refuseFirstOf(topic, message string, n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refuse[topic], l.refuseOnly[topic] = n, message
}

func (l *noticeListener) acceptedOn(topic string) []listenerPublish {
	l.mu.Lock()
	defer l.mu.Unlock()
	return onTopic(l.accepted, topic)
}

func (l *noticeListener) refusedOn(topic string) []listenerPublish {
	l.mu.Lock()
	defer l.mu.Unlock()
	return onTopic(l.refused, topic)
}

func onTopic(published []listenerPublish, topic string) []listenerPublish {
	var matched []listenerPublish
	for _, p := range published {
		if p.Topic == topic {
			matched = append(matched, p)
		}
	}
	return matched
}
