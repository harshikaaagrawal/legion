package api

import (
	"encoding/json"
	"log/slog"
	"slices"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/delivery/measures"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/pglisten"
)

// intake moves g's change-log cursor and applies the relay's events, until g ends.
//
// ready closes once the change log's cursor is read. The relay subscription the events arrive on
// waits for a safe horizon (firstRelayCursor), which an event write of Dispatch's own database
// holds back for as long as it stays open, and neither the worker's answers nor the change log
// depend on it, so it is taken on a goroutine of its own (seedEvents) and handed to
// this one (applyFeed). Until it is, the hub acts on no event; the subscription's head, read
// before the open P0 issues it arrives with, is what leaves no gap: every event at or below the
// head was committed and is final before the reads that follow it (those P0 issues, each view's
// recompute) run, and every event above it arrives on the feed. The listener's connection
// (onConnected) catches the change log up after its LISTEN for the same reason, marks every
// Legion view, which a notification lost before that LISTEN would otherwise leave stale until
// the next one came, with no bound (dirtyLegionViews), and reads the freshness row again, which a
// freshness notification lost then would leave older on every open page (readFreshness).
func (h *deliveryHub) intake(g *hubGeneration) {
	var feed relaySubscription
	var held, open bool
	defer func() {
		if held {
			feed.cancel()
		}
	}()
	for attempt := 1; !h.readChangeCursor(g); attempt++ {
		if !waitFor(g.ctx, pglisten.RedialBackoff(attempt)) {
			return
		}
	}
	close(g.ready)
	for {
		var events <-chan relayedEvent
		if open {
			events = feed.events
		}
		select {
		case <-g.ctx.Done():
			return
		case taken := <-g.feeds:
			// The overflowed or ended subscription is cancelled only once the new one stands, so
			// the relay's generation runs on between the two.
			if held {
				feed.cancel()
			}
			feed, held, open = taken.feed, true, true
			h.applyFeed(g, taken)
		case <-g.wakeChanges:
			h.catchUp(g)
		case <-g.connected:
			h.catchUp(g)
			h.dirtyLegionViews(g)
			h.readFreshness(g)
			h.note(deliveryHubNote{what: "connected"})
		case <-g.wakeFreshness:
			h.readFreshness(g)
		case done := <-g.barrier:
			h.catchUp(g)
			close(done)
		case relayed, more := <-events:
			if !more {
				// The feed fell its buffer behind, or the relay's generation ended (a reset of the
				// event log): events may have gone by unapplied. Subscribe again, then read the
				// open P0 issues afresh and recompute every view, which reads what the missed
				// events changed (applyFeed).
				open = false
				h.note(deliveryHubNote{what: "feed closed"})
				h.seedEvents(g)
				continue
			}
			h.receive(g, relayed.Event)
		}
	}
}

// hubEventFeed is a relay subscription seedEvents took for the intake, with the open P0 issues as
// they stood once it had.
type hubEventFeed struct {
	feed relaySubscription
	p0   map[string]struct{}
}

// seedEvents subscribes g to the relay's feed on a goroutine of its own, run on g's context, and
// hands it to the intake on g.feeds; until the intake takes it the hub acts on no event. It is
// the generation's first subscription and the one after a feed closed.
//
// The subscribe waits for the relay's first cursor when it starts a generation, which an open
// event write of this database can hold back, which is why it does not run on the intake's
// goroutine: the hub's ready, its delivery changes and its views' answers do not wait for the
// event horizon. The open P0 issues are read after the subscription stands, so they hold every
// event at or below its head, none of which arrives on the feed.
//
// A subscribe or a read that fails is tried again after the listener's redial backoff. The hand
// over waits for the intake to take the feed (g.feeds has no slot) and gives up when g ends,
// cancelling the feed, so a feed the intake will never take leaves no goroutine behind for running
// to wait on, and no subscription the relay would keep its generation running for. The "feed
// ready" note is made as the hand-over begins.
func (h *deliveryHub) seedEvents(g *hubGeneration) {
	h.running.Add(1)
	go func() {
		defer h.running.Done()
		for attempt := 1; ; attempt++ {
			feed, err := h.server.eventRelay.subscribe(g.readContext(), deliveryHubFeedBuffer)
			var p0 map[string]struct{}
			if err == nil {
				if p0, err = delivery.OpenP0Keys(g.readContext(), h.server.deps.Store.Pool); err != nil {
					feed.cancel()
				}
			}
			if err == nil {
				h.note(deliveryHubNote{what: "feed ready", eventID: feed.head})
				select {
				case g.feeds <- hubEventFeed{feed: feed, p0: p0}:
				case <-g.ctx.Done():
					feed.cancel()
				}
				return
			}
			if g.ctx.Err() != nil {
				return
			}
			slog.Warn("dispatch: delivery live hub could not take the live event stream's feed; retrying", "error", err)
			if !waitFor(g.ctx, pglisten.RedialBackoff(attempt)) {
				return
			}
		}
	}()
}

// applyFeed takes the feed seedEvents stood up, with the open P0 issues read with it, and marks
// every view dirty: a view computed before it read the database at a moment the hub cannot place
// against the feed's head, so it may have missed an event at or below it, which no feed will carry.
// For the same reason it drops the P0 state recorded for a recompute's read under way (p0Heard),
// so that recompute installs nothing over the set read here: its read may have missed an event of
// the gap between the two feeds, which neither carried, and the mark recomputes it again anyway.
func (h *deliveryHub) applyFeed(g *hubGeneration, taken hubEventFeed) {
	now := h.clock.Now()
	h.mu.Lock()
	g.p0, g.p0Heard = taken.p0, nil
	h.dirtyAllLocked(g, now, deliveryMarkFeed)
	h.mu.Unlock()
	h.note(deliveryHubNote{what: "events seeded", eventID: taken.feed.head})
}

// readChangeCursor moves the cursor to the head of the delivery change log, a read of the log to
// its end, whose ReadAt is the hub's clock as it stood before the read.
func (h *deliveryHub) readChangeCursor(g *hubGeneration) bool {
	checked := h.clock.Now()
	head, err := delivery.ChangesHead(g.readContext(), h.server.deps.Store.Pool)
	if err != nil {
		if g.ctx.Err() == nil {
			slog.Warn("dispatch: delivery live hub could not read where the change log stands; retrying", "error", err)
		}
		return false
	}
	head.ReadAt = checked
	h.mu.Lock()
	defer h.mu.Unlock()
	g.change = head
	return true
}

// catchUp catches the change log up; a read that fails is tried again a second later.
func (h *deliveryHub) catchUp(g *hubGeneration) {
	if err := h.catchUpChanges(g); err != nil && g.ctx.Err() == nil {
		slog.Warn("dispatch: delivery live hub could not read the delivery changes; retrying", "error", err)
		time.AfterFunc(time.Second, func() { signal(g.wakeChanges) })
	}
}

// catchUpChanges reads every delivery change after the cursor, marking the views each can touch.
// It first moves the change log's pending rows into the log (delivery.DrainPending): a Legion
// facts or filings write's change rows wait there until a drain moves them, their notification wakes this
// hub at the write's commit, and the write's own drain may not have run, its process killed
// between the two. Before each read it checks for a lost cursor by the log's one rule
// (delivery.CursorLost), on the hub's own clock; a lost cursor moves to the newest row and marks
// every view dirty.
//
// The clock is read once before each page, for the check and for the cursor's ReadAt: a page
// shorter than its limit and a move to the newest row read the log to its end and take that
// reading, and a full page moves the cursor and leaves its ReadAt where it stood
// (delivery.ChangeCursor and its Through).
func (h *deliveryHub) catchUpChanges(g *hubGeneration) error {
	ctx, pool := g.readContext(), h.server.deps.Store.Pool
	if _, err := delivery.DrainPending(ctx, pool); err != nil {
		return err
	}
	for {
		h.mu.Lock()
		cursor := g.change
		h.mu.Unlock()
		checked := h.clock.Now()
		lost, err := delivery.CursorLost(ctx, pool, cursor, checked)
		if err != nil {
			return err
		}
		if lost {
			head, err := delivery.ChangesHead(ctx, pool)
			if err != nil {
				return err
			}
			head.ReadAt = checked
			now := h.clock.Now()
			h.mu.Lock()
			defer h.mu.Unlock()
			g.change = head
			g.epoch++
			h.dirtyAllLocked(g, now, deliveryMarkCursorLost)
			return nil
		}
		changes, err := delivery.ChangesSince(ctx, pool, cursor.Seq, deliveryLivePage)
		if err != nil {
			return err
		}
		now := h.clock.Now()
		h.mu.Lock()
		h.markChangesLocked(g, changes, now)
		g.change = g.change.Through(changes, deliveryLivePage, checked)
		h.mu.Unlock()
		if len(changes) < deliveryLivePage {
			return nil
		}
	}
}

// receive applies one event of the relay's feed. The relay publishes every committed event once,
// in id order, so the hub keeps no cursor of the event log: a gap in what it receives is a feed
// that closed, which intake answers.
func (h *deliveryHub) receive(g *hubGeneration, event model.Event) {
	now := h.clock.Now()
	h.mu.Lock()
	h.applyEventLocked(g, event, now)
	h.mu.Unlock()
	h.note(deliveryHubNote{what: "event", eventID: event.ID})
}

// applyEventLocked marks the views one event can touch: an issue write or claim the views whose
// issues or their ancestors hold the issue, and every timeline and measures view when the issue is
// a P0 before or after it (the measures' unowned P0 list); an architecture import every view; and
// a session's titled write every view that shows the session under another title than the one it
// wrote under, while a write carrying no title takes no name away and marks nothing. Those are
// every writer of a field the Delivery page shows (Task 0 Step 18: route has one writer, PATCH
// /api/v1/issues/{key}, whose event is issue.updated or issue.closed). The event is the relay's,
// shared with every other subscriber, and is only read. Every issue event is applied, a quiet one
// (notify false) as surely as any other: a write that moves the priority other issues take from
// the issue it writes appends a quiet issue.updated on each of them, and that is all that tells
// the hub of their new priority (J3 of dispatch://INFRA-5793).
//
// A mark judges a view by the issues, ancestors and sessions its last answer names (none before
// its first), while a view whose read is under way (reading, set as that read took its change
// position) names its own only once the read lands: an event about an issue or a session only
// that read names marks nothing here. So an issue or session event also records on such a view
// what it touched, for recompute to check against the answer its read gives (recheckHeardLocked).
func (h *deliveryHub) applyEventLocked(g *hubGeneration, event model.Event, now time.Time) {
	var issueKey string
	if event.IssueKey != nil {
		issueKey = *event.IssueKey
	}
	switch event.Type {
	case "issue.created", "issue.updated", "issue.closed":
		var issue issueEventP0
		// An issue event's payload is the JSON the log holds (readEventRows).
		payload, _ := event.Payload.(json.RawMessage)
		key := issueKey
		if err := json.Unmarshal(payload, &issue); err == nil && issue.Key != "" {
			key = issue.Key
		}
		_, before := g.p0[key]
		after, decided := issue.openP0()
		if !decided {
			after = before
		}
		if after {
			g.p0[key] = struct{}{}
		} else {
			delete(g.p0, key)
		}
		if decided && g.p0Heard != nil {
			g.p0Heard[key] = after
		}
		h.dirtyIssueLocked(g, key, before || after, now)
	case "issue.claimed", "issue.released":
		// A claim carries no priority (IssueClaimEventPayload), so p0 answers for it.
		_, p0 := g.p0[issueKey]
		h.dirtyIssueLocked(g, issueKey, p0, now)
	case "architecture.synced":
		h.dirtyAllLocked(g, now, deliveryMarkEvent)
	}
	if event.Actor.Kind == "session" && event.Actor.ID != "" {
		origin := event.Actor.Origin
		if origin == nil || origin.SessionTitle == "" {
			// The name delivery.ResolveSessionTitles reads is the newest title the session
			// stamped, which a write carrying none does not take away. So such a write is no
			// retitle: it marks no view, and nothing is recorded for the session, which
			// recheckHeardLocked would replay as one.
			return
		}
		title := origin.SessionTitle
		for _, view := range g.views {
			if view.showsSessionRetitled(event.Actor.ID, title) {
				h.markDirtyLocked(g, view, now, deliveryMarkEvent)
			}
			if view.reading {
				if view.heardSessions == nil {
					view.heardSessions = map[string]string{}
				}
				view.heardSessions[event.Actor.ID] = title
			}
		}
	}
}

// issueEventP0 is what the hub reads of an issue event's payload, the issue (model.Issue) cut to
// what decides whether it is an open P0. ResolvedPriority is kept raw, so a payload with no
// resolved_priority key, which a build before dispatch://INFRA-5793 writes while a release rolls,
// is told from one whose resolved_priority is null, an issue that resolves no priority at all.
type issueEventP0 struct {
	Key              string          `json:"key"`
	Status           string          `json:"status"`
	Priority         *int            `json:"priority"`
	ResolvedPriority json.RawMessage `json:"resolved_priority"`
}

// openP0 is whether the payload's issue is an open P0 after its event, and whether the payload
// decides that at all (the plan's state table "The hub's P0 set"): a done issue is none, whatever
// its priority; else its resolved_priority is 0; else, with no resolved_priority key, its own
// priority is 0 where it has one. A payload with no resolved_priority key and no own priority
// decides nothing: the issue takes a priority from above that the build which wrote it does not
// say, so the hub keeps what it knew, and an older build's edit of an issue that takes P0 from
// above does not take it out.
func (issue issueEventP0) openP0() (p0, decided bool) {
	switch {
	case issue.Status == "done":
		return false, true
	case issue.ResolvedPriority != nil:
		var resolved *int
		if err := json.Unmarshal(issue.ResolvedPriority, &resolved); err != nil {
			return false, false
		}
		return isPriorityZero(resolved), true
	case issue.Priority != nil:
		return *issue.Priority == 0, true
	default:
		return false, false
	}
}

// installP0Locked installs open, the open P0 issues a recompute's read found, as g's set, with the
// P0 state each issue event heard since that read took its change position decided applied over
// it (p0Heard): the event may have committed after the read passed its issue's row, and an
// event's state stands over the read's where both speak of one issue. Once a feed was taken during
// the read (applyFeed), p0Heard is nil and the set read with that feed stands.
func (g *hubGeneration) installP0Locked(open map[string]struct{}) {
	if g.p0Heard == nil {
		return
	}
	for key, p0 := range g.p0Heard {
		if p0 {
			open[key] = struct{}{}
		} else {
			delete(open, key)
		}
	}
	g.p0 = open
}

func (h *deliveryHub) dirtyIssueLocked(g *hubGeneration, key string, p0 bool, now time.Time) {
	for _, view := range g.views {
		if view.showsIssue(key, p0) {
			h.markDirtyLocked(g, view, now, deliveryMarkEvent)
		}
		if view.reading {
			if view.heardIssues == nil {
				view.heardIssues = map[string]bool{}
			}
			view.heardIssues[key] = view.heardIssues[key] || p0
		}
	}
}

// recheckHeardLocked marks view dirty when an event heard since its read took its change position
// touches the answer recompute has just installed, by the rules applyEventLocked marks with, and
// clears the record.
func (h *deliveryHub) recheckHeardLocked(g *hubGeneration, view *deliveryView, now time.Time) {
	for key, p0 := range view.heardIssues {
		if view.showsIssue(key, p0) {
			h.markDirtyLocked(g, view, now, deliveryMarkEvent)
			break
		}
	}
	for session, title := range view.heardSessions {
		if view.showsSessionRetitled(session, title) {
			h.markDirtyLocked(g, view, now, deliveryMarkEvent)
			break
		}
	}
	view.reading, view.heardIssues, view.heardSessions = false, nil, nil
}

// showsIssue is whether a write to the issue key, a P0 before or after it when p0, can move the
// view's answer: the view's population, or its ancestors, names the issue, or the view shows the
// unowned P0 list and the issue is a P0. A Legion board names its own issues and shows no P0
// list, so only the first rule reaches it; a legion_issue view names no issue, so none does.
func (view *deliveryView) showsIssue(key string, p0 bool) bool {
	_, named := view.issues[key]
	_, ancestor := view.ancestors[key]
	return named || ancestor || (p0 && view.spec.classes().unownedP0)
}

// showsSessionRetitled is whether the view shows session under another title than title.
func (view *deliveryView) showsSessionRetitled(session, title string) bool {
	shown, ok := view.sessions[session]
	return ok && shown != title
}

func (h *deliveryHub) dirtyAllLocked(g *hubGeneration, now time.Time, mark string) {
	for _, view := range g.views {
		h.markDirtyLocked(g, view, now, mark)
	}
}

// markChangesLocked marks, for each change, the views it can touch (touchedBy) whose answer does
// not already hold it: a change at or before a view's last answer, or the position of the read
// under way, marks nothing.
func (h *deliveryHub) markChangesLocked(g *hubGeneration, changes []delivery.Change, now time.Time) {
	for _, change := range changes {
		for _, view := range g.views {
			if change.Seq > max(view.seq, view.readingSeq) && view.touchedBy(change, now) {
				h.markDirtyLocked(g, view, now, change.Kind)
			}
		}
	}
}

// markDirtyLocked marks view for a recompute and wakes g's worker, counting the mark by what made
// it (countMark): a subscribe (deliveryCauseSubscribe), whose mark waits for no quiet and is the
// recompute's cause, or a change of any kind (a delivery change's kind or a deliveryMark), whose
// cause is deliveryCauseChange.
func (h *deliveryHub) markDirtyLocked(g *hubGeneration, view *deliveryView, now time.Time, mark string) {
	cause := deliveryCauseChange
	if mark == deliveryCauseSubscribe {
		cause = deliveryCauseSubscribe
	}
	if !view.dirty {
		view.dirty, view.firstDirty, view.cause = true, now, cause
	}
	view.lastDirty = now
	if cause == deliveryCauseSubscribe {
		view.immediate, view.cause = true, cause
	}
	view.countMark(mark)
	signal(g.wakeWork)
}

// countMark counts one mark of the view by what made it, for the recompute whose read takes the
// view's marks over (deliveryHub.read).
func (view *deliveryView) countMark(mark string) {
	if view.marks == nil {
		view.marks = map[string]int{}
	}
	view.marks[mark]++
}

// touchedBy is whether a delivery change can move the view's answer (plan v4 Task 7 Step 7's
// table), by the change's kind: a write of the stored facts or of a filing is answered by its own
// arm, and every other kind is a delivery row, which moves only a view that reads the delivery
// rows (touchedByDeliveryRow, behind that test).
func (view *deliveryView) touchedBy(change delivery.Change, now time.Time) bool {
	switch change.Kind {
	case delivery.ChangeKindIssueFacts:
		// One issue's stored Legion facts, which the Legion board is the one reader of
		// (legionfacts.ReadOpen and legionfacts.ReadShownClosed). The board's reads take the rows
		// of every open issue and of the issues it shows, every issue of each tree a card stands
		// in among them, so a row of an issue the board names nowhere yet - a new member of a shown
		// tree, the first row of an issue, a row a build's whole read writes - moves its answer as
		// a row of an issue it does name does: the change marks the board of its project, which
		// the trigger carries in the change's repo (migration 20261117100002), and a closed row of
		// a tree the board does not show is recomputed into the same body and sends nothing. No
		// other kind of view reads a facts row, so every delivery view and every legion_issue view
		// is left: a build's whole read rewrites every row of a project whose values or writer
		// moved, and a timeline, measures or pipeline answer cannot move when one does.
		return view.spec.kind == legionBoardView && view.spec.project == change.Repo
	case delivery.ChangeKindIssueFilings:
		// One filing of a Legion session. No view reads a filing: the Legion board reads the
		// stored facts (legionfacts.ReadOpen and legionfacts.ReadShownClosed) and the daemon's
		// state, a legion_issue view its project's daemon and its runs, and the delivery views
		// read the delivery rows alone.
		return false
	default:
		// A delivery row. A view that reads none moves by other things: a Legion board by a read
		// of its daemon (legion.StateChannel), a write of one of its issues (dirtyIssueLocked) or
		// a write of its stored facts (the arm above), and a legion_issue view by a read of its
		// project's daemon or a write of one of its runs (workflowstore.RunsChannel).
		return view.spec.classes().reads == viewReadsDelivery && view.touchedByDeliveryRow(change, now)
	}
}

// touchedByDeliveryRow is whether a change of a delivery row can move the answer of a view that
// reads the delivery rows. The view's window is the one its last answer resolved, a preset's end
// the present; a change whose rows carry no time at all (a pull request never merged, a job of a
// run not stored) is taken as touching timeline and measures views. Pipeline lead times read only
// merged pull requests (ListPullRequestsInWindow), so an unmerged pull request cannot move a
// Pipeline view. A kind no arm names is taken as touching every such view.
func (view *deliveryView) touchedByDeliveryRow(change delivery.Change, now time.Time) bool {
	var times []time.Time
	for _, t := range []*time.Time{change.TOld, change.TNew} {
		if t != nil {
			times = append(times, *t)
		}
	}
	from, to := view.window(now)
	some := func(in func(time.Time) bool) bool { return slices.ContainsFunc(times, in) }
	atOrAfterFrom := func(t time.Time) bool { return !t.Before(from) }
	switch change.Kind {
	case delivery.ChangeKindSessionGroup, delivery.ChangeKindSettings:
		return true
	case delivery.ChangeKindPullRequest:
		switch view.spec.kind {
		case deliveryLiveTimeline, deliveryLiveMeasures:
			// The timeline's waiting line reads merges before the window, and the measures'
			// deploys_with_prs counts a deploy of the window that ships a pull request merged before
			// it (delivery.Deploys.ShippedBy), so every merge before the window's end can move either.
			return len(times) == 0 || some(func(t time.Time) bool { return t.Before(to) })
		default:
			return some(atOrAfterFrom)
		}
	case delivery.ChangeKindRun, delivery.ChangeKindRunJob:
		switch change.RunKind {
		case string(delivery.DeliveryRunKindPRChecks):
			return view.spec.kind == deliveryLivePipeline && (len(times) == 0 || some(atOrAfterFrom))
		case string(delivery.DeliveryRunKindDeploy):
			switch view.spec.kind {
			case deliveryLiveTimeline, deliveryLiveMeasures:
				// A change of a deploy run or of one of its jobs can move the deploy
				// delivery.RecordProductionDeploys records of the run, whenever GitHub created it: a
				// new row, which the attribution step may then store as pull requests' deploy (each
				// store logs a change of its pull request, which the arm above takes), or a new
				// deployed_at of the row it holds. A deploys row logs no change of its own, so the
				// run's change, dated by the run, is all a view is told of it. Each pull request
				// attributed to that deploy reads its ship time from the row: the timeline's waiting
				// line at the window's start holds a pull request merged before the window until
				// then, whenever its deploy's run was created. The measures read the ship times of
				// the window's own pull requests, and a run started before the window is the deploy
				// of one of them only where GitHub created the run before it recorded a merge the
				// run's commit holds; nothing Dispatch reads rules that out, so it marks them too.
				return true
			default:
				return len(times) == 0 || some(atOrAfterFrom)
			}
		}
	}
	return true
}

// window is the view's window as its last answer resolved it: a custom range as named, a preset
// from its last start (or its length before now, before its first answer) to the present, and a
// pipeline view from the first shown day of its pinned at or of its last answer's.
func (view *deliveryView) window(now time.Time) (from, to time.Time) {
	switch {
	case view.spec.kind == deliveryLivePipeline:
		at := now
		if view.spec.at != nil {
			at = *view.spec.at
		} else if !view.at.IsZero() {
			at = view.at
		}
		return measures.WindowStart(at), time.Time{}
	case view.spec.preset > 0:
		if view.from.IsZero() {
			return now.Add(-view.spec.days()), now
		}
		return view.from, now
	default:
		return view.spec.from, view.spec.to
	}
}

// days is a preset's length.
func (spec deliveryLiveSpec) days() time.Duration {
	return time.Duration(spec.preset) * 24 * time.Hour
}
