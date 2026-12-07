// The sweep of the listener's kept role lanes: the loop that runs every interval and once as the
// listener starts, and the pass it makes, which walks the kept copies no completed pass of its loop
// has left behind and hands over every lane among them that its cursor has not finished, whether or
// not a session claims the role. It is the backstop behind the handovers a running listener starts
// for itself - the claim route's, for a claim it grants and for each role of a claimant it read not
// live before its refresh (roleSetHandler), the keep's (role_keep.go), and the registration's that
// makes a holder live again (subscribeHandler): it ends each copy whose hour ended, and it raises
// the role's wake report again while a copy the listener kept waits for a live holder.

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/roles"
)

// roleKeepSweepHandovers is how many handovers one listener's sweep runs at once. A pass reads
// the head of every lane its walk found, and a lane with copies left costs a goroutine for its
// handover, which can run for roleKeepHandoverWindow when its holder's bus is not answering; a
// deployment that gathered copies on hundreds of lanes would otherwise start hundreds at once on
// the first pass after a restart, which walks every kept copy the stream holds. Sixteen keep a pass
// of short handovers - most of them a walk with no holder that reads one copy and stops - well
// inside one sweep interval, and a pass whose handovers are all running waits for one to end
// before it starts the next.
const roleKeepSweepHandovers = 16

// roleKeepSweepHoldWarnAge is how old the copy a pass holds the next pass's walk at may be before
// the pass names the role whose lane holds it at WARN (keptRoleSweep.advance): two hours, an hour
// past the end of the copy's hour, by which a handover of the sweep's has had twelve passes to end
// it. A copy that waits inside its hour holds the walk for up to that hour and one interval, so a
// copy this old is one no handover ends, and every pass meanwhile walks every kept copy stored since.
const roleKeepSweepHoldWarnAge = 2 * time.Hour

// roleKeepWakeAge is how old a copy the listener kept may be for the sweep to raise its role's
// wake report again (raiseKeptRoleWake): forty minutes, so a role woken by the report has at
// least twenty of the copy's hour left to claim the role before the walk drops the copy. A copy
// whose first forty minutes have passed raises no more reports.
const roleKeepWakeAge = roleKeepWindow - 20*time.Minute

// startKeptRoleSweep is the backstop under which no kept copy waits past its hour. A handover runs
// in a goroutine of this process, so a listener restarted or replaced mid-handover ends it, and
// nothing starts another while the holder stays live: a keep happens only while a role has no live
// holder, a live holder claims no second time, and a heartbeat of a holder that was live already
// starts no handover, since only the registration that makes a holder live again
// (subscribeHandler) and the claim route's refresh of a claimant that was not live
// (roleSetHandler) start one. A role nobody claims is handed nothing at all, and its copies must
// still end at the end of their hour, with a dead letter to their senders. Every interval, at the
// phase phase in it (startSweep, sweepPhase), this walks the kept copies from where the last
// completed pass of this loop left off and hands over every lane among them with copies left
// (sweepKeptRoleLanes), at most roleKeepSweepHandovers at a time across the passes of this one
// loop. The loop's state (keptRoleSweep) is its own, made here, so a process's first pass walks
// every kept copy the stream holds. The loop reads the time and waits for each pass on the clock
// cfg's bounds and pauses run on (cfg.clk), not on the clock a copy's age is measured by (cfg.now).
//
// An edge listener runs none (cfg.edge) and returns a channel closed already: it hands no lane
// over (drainKeptRole). The shared listeners' sweeps hand over every lane, the lane of a role held
// at the edge among them, whose holder's session consumer at the edge delivers the forward.
func startKeptRoleSweep(ctx context.Context, cfg listenerDeliveryHandlerConfig, interval, phase time.Duration) <-chan struct{} {
	if cfg.edge != nil {
		done := make(chan struct{})
		close(done)
		return done
	}
	sweep := newKeptRoleSweep()
	return startSweep(ctx, cfg.clk(), interval, phase, func(ctx context.Context) { sweepKeptRoleLanes(ctx, cfg, sweep) })
}

// keptRoleSweep is one sweep loop's own state, kept across its passes and read by nothing else
// (startKeptRoleSweep): the pool of its handovers and where its next walk of the kept copies
// starts. A process starts with none of it, so the first pass of its loop walks every kept copy the
// stream holds; tests run listeners side by side in one binary, so it lives in the loop and not in
// the package.
type keptRoleSweep struct {
	// slots is the pool of roleKeepSweepHandovers the loop's handovers share across its passes
	// (sweepKeptRoleLanes).
	slots chan struct{}
	// from is the stream sequence the next pass's walk starts at, 0 for the stream's first
	// message. Every kept copy below it is one a completed pass of this loop read and found
	// finished in the stream that pass read, its lane's cursor, as a head read returned it, past
	// the copy: within one stream a copy stored after a read takes a sequence above every one that
	// read saw, and advance moves from only on. A stream's sequences can go back, though:
	// a stream created again numbers its messages from 1 under a new identity, and a restore from an
	// older snapshot, or a one-copy stream that lost its messages, drops its newest messages under the
	// same identity and can store past from again. So a pass walks from 0 (reset) when it reads an
	// identity other than stream, or none, or a stream that no longer holds mark at its sequence with
	// its stored time (begin). That covers a stream that went back between two passes. A pass
	// checks these only before it walks. A stream that goes back while a pass runs - an operator's
	// restore after one lane's head read, with a later cursor of another lane read after it - can
	// leave a copy the first cursor finished below the next start, under a mark that stands, and this
	// loop then never walks that copy again.
	from uint64
	// mark is the message the next pass reads back by its sequence before it walks (begin): the
	// newest message any completed pass since the last reset rested on, with its stored time - a copy
	// a pass set from by (the held copy, else the last copy its walk read) or a drain cursor a head
	// read returned that found a walked copy finished (keptSweepHold.finishedBy), whose write follows
	// the dead letter, expiry notice or forward that ended the copy. Nothing deletes a message under
	// the kept prefix and messages leave only by age, so a stream that holds mark holds every message
	// from rests on, and a restore that dropped one of them dropped mark too. mark never goes back
	// within one stream, and is zero while from is 0. It leaves the stream at the stream's age, 72
	// hours, on a stream that stored no kept message since or behind a lane that held the walk that
	// long; the walk from 0 then reads what a walk from from would, as the stream holds no message
	// older than mark.
	mark walkedKeptCopy
	// stream is the identity (bus.StreamIDMetadataKey) of the stream from counts in, empty until
	// the loop's first pass reads one and while the stream carries none.
	stream string
}

// newKeptRoleSweep is a sweep loop's state at the loop's start: an empty pool, and no place to
// start its walk from but the stream's first message.
func newKeptRoleSweep() *keptRoleSweep {
	return &keptRoleSweep{slots: make(chan struct{}, roleKeepSweepHandovers)}
}

// sweepKeptRoleLanes is one pass of sweep's loop. It hands over every role whose lane holds a kept
// copy at or after the copy sweep's walk starts at that its cursor has not finished, and every role
// a takeover record that is not finished names (bus.TakeoverRecords). It settles where its walk
// starts (keptRoleSweep.begin), reads the newest kept sequence, and walks from its start through
// that sequence (walkKeptCopies), one stream read per copy. It also reads the takeover records.
// A role the walk found costs two reads of its lane head (readKeptLaneHead). A taken role's
// record passes run before its handover, even if the walk found no copies. For a lane the walk
// did not find, the sweep reads its head only if a takeover pass may have stored a copy there
// (handOverSweptLane). JetStream counts a read of an empty lane as an API error, so a failed walk
// leaves unreached taken lanes to the next pass unless a takeover pass may have stored a copy.
// The next walk can also find copies published after this walk's bound. The handover resolves
// whether the role has a live holder.
//
// The walk is what keeps the pass off the stream's 72 hours: only the stream's leader answers a
// stored-message read, and each loads the file-store block that holds the message it answers, so a
// read of the newest copy and the cursor of every lane would load about every block of the stream
// into the leader's memory each pass. A pass walks only from keptRoleSweep.from, which a copy
// waiting inside its hour keeps about an hour and one interval behind the stream's end. A pass that
// cannot settle its start reads nothing more, and the next pass reads again. A walk that fails is
// reported at WARN and its copies are handed over all the same, and only a pass that completed
// moves the start (keptRoleSweep.advance).
//
// The pass waits for a slot of sweep's pool, which its loop shares across passes, before it takes a
// role's guard: a pass whose pool is full waits for the sweep's work on a role to end, or for ctx,
// and holds no guard while it waits, so a handover of a role that the claim route, a keep or a
// registration started waits only for the sweep's read of that role's lane head and for the
// handover the sweep starts on it, never for the whole pool nor for the wake read after that
// handover. A role whose handover is already running on this listener is left to it: the sweep
// takes that role's guard or passes the role over, and it never waits for one
// (roleKeepGuards.tryHold), so one slow handover holds up no other role's sweep; such a lane raises
// no wake report in this pass, and its lane head is still read, with no guard, since where the next
// walk starts rests on it. A lane whose head read did not answer is passed over under a debug line,
// and the next pass reads it again. A lane its cursor has finished costs its two reads and no
// goroutine. Each of those gives its guard and its slot back at once.
//
// A lane with copies left is handed over in a goroutine of its own, under the guard and the slot
// the sweep took. The handover reads the lane head again rather than taking this one, as each of
// its passes opens by reading it (handOverKeptRole). Each handover runs within
// roleKeepHandoverWindow, a deadline on the real clock (handOverSweptLane). The goroutine gives the
// role's guard back once the handover has ended, and only then reads for the role's wake report,
// which it raises again when the handover found no live holder (raiseKeptRoleWake): that read, of
// up to roleKeepDrainWindow, and the report's publish hold no guard, so a handover of the role
// that the claim route, a keep or a registration started waits for the sweep's handover alone.
// The goroutine gives its slot back last, after the wake read and the report: the pool bounds the
// sweep's own work, the wake read included, and a pass that has every slot of its pool back knows
// that every handover it started, and every wake report behind one, has ended. Where the next walk
// starts is decided from the pass's own lane-head reads, before any handover it started has ended,
// never from what a handover did.
func sweepKeptRoleLanes(ctx context.Context, cfg listenerDeliveryHandlerConfig, sweep *keptRoleSweep) {
	if !sweep.begin(ctx, cfg) {
		return
	}
	walk, err := walkKeptCopies(ctx, cfg.client, sweep.from)
	cfg.roleKeptSweepWalked.Add(int64(walk.copies))
	walked := err == nil
	if err != nil && ctx.Err() == nil {
		cfg.logger.LogEvent(slog.LevelWarn, "listener kept role sweep could not read the kept copies",
			slog.Uint64("from", sweep.from),
			slog.Int("read", walk.copies),
			slog.String("error", err.Error()))
	}
	taken := takenRoles(ctx, cfg)
	lanes := slices.Collect(maps.Keys(walk.lanes))
	for role := range taken {
		if _, found := walk.lanes[role]; !found {
			lanes = append(lanes, role)
		}
	}
	slices.Sort(lanes)
	var hold keptSweepHold
	for _, role := range lanes {
		if ctx.Err() != nil {
			return
		}
		select {
		case sweep.slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		release, held := cfg.roleKeepDrains.tryHold(role)
		copies := walk.lanes[role]
		left := laneHasCopiesLeft(ctx, cfg, role, copies, &hold)
		records, takenRole := taken[role]
		if !held || (!takenRole && !left) {
			if held {
				release()
			}
			<-sweep.slots
			continue
		}
		go func() {
			from := handOverSweptLane(ctx, cfg, role, records, len(copies) != 0)
			release()
			if from != 0 {
				raiseKeptRoleWake(ctx, cfg, role, from)
			}
			<-sweep.slots
		}()
	}
	if walked && ctx.Err() == nil {
		sweep.advance(cfg, walk, hold)
	}
}

// walkedKeptCopy is one kept copy a pass's walk read: its stream sequence and when the stream
// stored it.
type walkedKeptCopy struct {
	seq    uint64
	stored time.Time
}

// keptCopyWalk is what one walk of the kept copies read (walkKeptCopies): each role's copies, in
// stream order, how many copies it read, and the last.
type keptCopyWalk struct {
	lanes  map[string][]walkedKeptCopy
	copies int
	last   walkedKeptCopy
}

// walkKeptCopies reads kept copies in stream order, from sequence from through the newest
// matching sequence at the start of the walk. An empty prefix or a bound before from costs
// no next-message read. If retention removes the rest, the walk ends at the last copy it read.
// Any other read failure returns the copies already walked with its error.
func walkKeptCopies(ctx context.Context, client *bus.Client, from uint64) (keptCopyWalk, error) {
	var walk keptCopyWalk
	subject := bus.KeptRoleSubject(">")
	last, err := client.LastStoredSequence(ctx, subject)
	if err != nil {
		return walk, fmt.Errorf("read the end of the kept copies: %w", err)
	}
	if last == 0 || last < from {
		return walk, nil
	}
	walk.lanes = make(map[string][]walkedKeptCopy)
	for next := from; next <= last; {
		stored, err := nextStoredThrough(ctx, client, subject, next, last)
		if errors.Is(err, nats.ErrMsgNotFound) {
			return walk, nil
		}
		if err != nil {
			return walk, fmt.Errorf("read the kept copies from %d: %w", next, err)
		}
		walked := walkedKeptCopy{seq: stored.Sequence, stored: stored.Time}
		walk.copies++
		walk.last, next = walked, stored.Sequence+1
		if role, ok := strings.CutPrefix(stored.Subject, bus.KeptRoleSubjectPrefix); ok && role != "" {
			walk.lanes[role] = append(walk.lanes[role], walked)
		}
	}
	return walk, nil
}

// nextStoredThrough reads the next message on subject, or returns nats.ErrMsgNotFound if the
// message is past last. A last of zero leaves the read unbounded.
func nextStoredThrough(ctx context.Context, client *bus.Client, subject string, next, last uint64) (bus.StoredMessage, error) {
	stored, err := client.NextStoredMessage(ctx, subject, next)
	if err == nil && last != 0 && stored.Sequence > last {
		return bus.StoredMessage{}, nats.ErrMsgNotFound
	}
	return stored, err
}

// readBackStands reports whether the stream still holds mark (keptRoleSweep.mark) at its sequence
// and with its stored time: one stored-message read of the first message of the kept prefix at or
// after mark's sequence (bus.Client.NextStoredMessage on bus.KeptTopicPrefix + ">", which holds the
// kept copies and their cursors), near the stream's end unless a lane holds the walk far back. A
// zero mark stands for nothing. A read that fails returns its error.
func readBackStands(ctx context.Context, client *bus.Client, mark walkedKeptCopy) (bool, error) {
	if mark.seq == 0 {
		return false, nil
	}
	stored, err := client.NextStoredMessage(ctx, bus.KeptTopicPrefix+">", mark.seq)
	if errors.Is(err, nats.ErrMsgNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read back the kept message at %d: %w", mark.seq, err)
	}
	return stored.Sequence == mark.seq && stored.Time.Equal(mark.stored), nil
}

// The reasons a lane holds the next pass's walk back (keptSweepHold), which the WARN of a long hold
// names (keptRoleSweep.advance).
const (
	// keptSweepHoldLeft is a lane whose head read found copies past its cursor: the walk is held
	// at the oldest of them the walk read.
	keptSweepHoldLeft = "copies_left"
	// keptSweepHoldUnread is a lane whose head read did not answer: the walk is held at the
	// oldest of its copies the walk read, since none of them can be said to be finished.
	keptSweepHoldUnread = "head_unread"
)

// keptSweepHold is what a pass's lane-head reads leave for where the next walk starts: the copy the
// pass holds the next walk at - the oldest walked copy of a lane the pass cannot say is finished,
// with that lane's role and the reason (keptSweepHoldLeft, keptSweepHoldUnread) - and finishedBy,
// the newest drain cursor a head read returned that found a walked copy finished. Its zero value
// holds nothing and rests on no cursor, as no stream message has sequence 0.
type keptSweepHold struct {
	kept       walkedKeptCopy
	role       string
	reason     string
	finishedBy walkedKeptCopy
}

// at makes held, a copy of role's lane held for reason, the copy h holds the walk at, when h holds
// none or holds a younger one.
func (h *keptSweepHold) at(role, reason string, held walkedKeptCopy) {
	if h.kept.seq == 0 || held.seq < h.kept.seq {
		h.kept, h.role, h.reason = held, role, reason
	}
}

// finished records cursor, a drain cursor message a head read returned that found a walked copy
// finished, as the cursor h rests on, when it is newer than the one h rests on.
func (h *keptSweepHold) finished(cursor walkedKeptCopy) {
	if cursor.seq > h.finishedBy.seq {
		h.finishedBy = cursor
	}
}

// laneHasCopiesLeft reports whether role's kept lane holds a copy past its drain cursor, which a
// handover would offer its holder (readKeptLaneHead), read within keptLaneHeadReadBound, and holds the
// next pass's walk (hold) at the oldest of walked, the lane's copies this pass's walk read in stream
// order, that the read cannot say is finished: the oldest past the cursor, and the oldest of all of
// a lane whose head read failed. A lane whose head cannot be read is reported as holding none,
// logged at debug, and the next pass reads it again. The hold is taken from the cursor whatever the
// head read says is left: a head read that a stream leader answered from older state than the walk
// read can say a lane holds nothing past its cursor while a walked copy is past it, and that copy
// holds the walk until a pass reads the lane whole. A role the walk read no copy of costs no
// head read here and holds nothing. A cursor that found a walked copy finished is recorded in hold
// (keptSweepHold.finished), for keptRoleSweep.mark.
func laneHasCopiesLeft(ctx context.Context, cfg listenerDeliveryHandlerConfig, role string, walked []walkedKeptCopy, hold *keptSweepHold) bool {
	if len(walked) == 0 {
		return false
	}
	headCtx, cancelHead := context.WithTimeout(ctx, keptLaneHeadReadBound())
	head, err := readKeptLaneHead(headCtx, cfg.client, role)
	cancelHead()
	if err != nil {
		hold.at(role, keptSweepHoldUnread, walked[0])
		cfg.logger.LogEvent(slog.LevelDebug, "listener kept role sweep could not read a role's kept lane",
			slog.String("role", role),
			slog.String("error", err.Error()))
		return false
	}
	if head.cursorSeq != 0 && walked[0].seq <= head.cursor.Kept {
		hold.finished(walkedKeptCopy{seq: head.cursorSeq, stored: head.written})
	}
	if first := slices.IndexFunc(walked, func(c walkedKeptCopy) bool { return c.seq > head.cursor.Kept }); first >= 0 {
		hold.at(role, keptSweepHoldLeft, walked[first])
	}
	if !head.left {
		return false
	}
	cfg.logger.LogEvent(slog.LevelDebug, "listener kept role sweep found copies left on a role's kept lane",
		slog.String("role", role),
		slog.Uint64("kept", head.cursor.Kept),
		slog.Uint64("last", head.last))
	return true
}

// reset makes the next walk start at the stream's first copy: from and mark go back to zero
// together (keptRoleSweep.from).
func (s *keptRoleSweep) reset() {
	s.from, s.mark = 0, walkedKeptCopy{}
}

// begin settles where this pass's walk starts, by keptRoleSweep.from's rules: one read of the
// stream's identity (bus.Client.StreamID), and, while from is above 0, one read back of mark
// (readBackStands). A stream that carries no identity (bus.ErrNoStreamID) is walked from its first
// copy each pass, under a WARN, until a program that keeps the stream gives it one again; a mark the
// stream no longer holds resets the start under a WARN too. begin reports false, under a WARN, when
// a read does not answer, and the pass then reads nothing more, with from and mark as they were.
func (s *keptRoleSweep) begin(ctx context.Context, cfg listenerDeliveryHandlerConfig) bool {
	stream, err := cfg.client.StreamID(ctx)
	switch {
	case errors.Is(err, bus.ErrNoStreamID):
		cfg.logger.LogEvent(slog.LevelWarn, "listener kept role sweep found the stream carrying no identity, so it walks every kept copy",
			slog.Uint64("from", s.from))
		s.reset()
		s.stream = ""
		return true
	case err != nil:
		if ctx.Err() == nil {
			cfg.logger.LogEvent(slog.LevelWarn, "listener kept role sweep could not read the stream's identity",
				slog.String("error", err.Error()))
		}
		return false
	case stream != s.stream:
		s.reset()
		s.stream = stream
		return true
	case s.from == 0:
		return true
	}
	stands, err := readBackStands(ctx, cfg.client, s.mark)
	if err != nil {
		if ctx.Err() == nil {
			cfg.logger.LogEvent(slog.LevelWarn, "listener kept role sweep could not read back the message its walk start rests on",
				slog.Uint64("sequence", s.mark.seq),
				slog.String("error", err.Error()))
		}
		return false
	}
	if !stands {
		cfg.logger.LogEvent(slog.LevelWarn, "listener kept role sweep's walk start rests on a message the stream no longer holds at its sequence (its sequences went back, or the message left at its age), so it walks every kept copy",
			slog.Uint64("from", s.from),
			slog.Uint64("sequence", s.mark.seq),
			slog.String("stream", stream))
		s.reset()
	}
	return true
}

// advance moves from and mark after a pass that completed its bounded walk and whose context
// did not end. It applies their rules (keptRoleSweep.from, keptRoleSweep.mark) to walk and hold:
// from to hold's copy when there is one,
// past the walk's last copy otherwise, and nowhere when the walk read none; mark to the newest of
// itself, that copy and the cursor hold rests on. It sets the age of the copy the next walk is held
// at, by the listener's clock against the time the stream stored it, 0 when no copy holds it
// (envoy_role_kept_sweep_hold_age_seconds), and names at WARN the role whose lane holds it when that
// copy is roleKeepSweepHoldWarnAge old or older, once each pass, with the reason it holds the walk.
func (s *keptRoleSweep) advance(cfg listenerDeliveryHandlerConfig, walk keptCopyWalk, hold keptSweepHold) {
	from := s.from
	var set walkedKeptCopy
	switch {
	case hold.kept.seq != 0:
		s.from, set = hold.kept.seq, hold.kept
	case walk.copies > 0:
		s.from, set = walk.last.seq+1, walk.last
	}
	for _, rested := range [...]walkedKeptCopy{set, hold.finishedBy} {
		if rested.seq > s.mark.seq {
			s.mark = rested
		}
	}
	var age time.Duration
	if hold.kept.seq != 0 {
		age = max(0, cfg.now().Sub(hold.kept.stored))
	}
	cfg.roleKeptSweepHoldAge.Set(int64(age / time.Second))
	if age >= roleKeepSweepHoldWarnAge {
		cfg.logger.LogEvent(slog.LevelWarn, "listener kept role sweep's walk is held back at a copy two hours old or older",
			slog.String("role", hold.role),
			slog.String("reason", hold.reason),
			slog.Uint64("sequence", hold.kept.seq),
			slog.Duration("age", age))
	}
	cfg.logger.LogEvent(slog.LevelDebug, "listener kept role sweep walked the kept copies",
		slog.Uint64("from", from),
		slog.Int("walked", walk.copies),
		slog.Uint64("next", s.from))
}

// handOverSweptLane is one handover the sweep started, for a caller holding role's guard: it hands
// role's kept lane over (handOverKeptRole) within roleKeepHandoverWindow, a deadline on the real
// clock (context.WithTimeout), after the passes of records, the role's takeover records that are
// not finished as the sweep listed them. It reads the head only if the walk saw the lane
// or a takeover pass may have stored a copy there. It logs failures (reportKeptRoleDrain) and
// returns the sequence the role's wake read starts from
// (raiseKeptRoleWake), 0 for a handover after which the role's wake report is not raised again.
// That sequence is the copy inside its hour the handover's walk with no holder stopped at, when
// the handover's last pass resolved no live holder - roles.Unclaimed or roles.Lapsed
// (roleKeepable). A resolution that did not answer raises none, since it says nothing about
// whether the role has a live holder; the handovers the claim route, a keep and a registration
// start raise none either, so the reports that follow the one a keep raises are the sweep's
// alone, one for each interval. It makes no read for the wake itself: its caller gives the role's
// guard back first, so no handover of the role waits on that read, and keeps its sweep slot
// through the read and gives it back after it (sweepKeptRoleLanes).
func handOverSweptLane(ctx context.Context, cfg listenerDeliveryHandlerConfig, role string, records []bus.StoredTakeoverRecord, sawLane bool) uint64 {
	handoverCtx, cancel := context.WithTimeout(ctx, roleKeepHandoverWindow)
	defer cancel()
	mayHaveCopied := runTakeoverPasses(handoverCtx, cfg, records)
	if !sawLane && !mayHaveCopied {
		return 0
	}
	handover, err := handOverKeptRole(handoverCtx, cfg, role, cfg.now)
	reportKeptRoleDrain(cfg, role, err)
	if !roleKeepable(roles.Resolution{State: handover.resolved}) {
		return 0
	}
	return handover.waiting
}

// takenRoles is the takeover records that are not finished (passRecords), by the role each
// names, read once a sweep pass, for the sweep to run their passes. A read that failed is logged
// and names none, and the next pass reads again. A listener that runs no pass names none, so a
// role it would have handed over for a record alone is handed over by the listeners that run them.
func takenRoles(ctx context.Context, cfg listenerDeliveryHandlerConfig) map[string][]bus.StoredTakeoverRecord {
	records, err := passRecords(ctx, cfg, "")
	if err != nil {
		if ctx.Err() == nil {
			cfg.logger.LogEvent(slog.LevelWarn, "listener kept role sweep could not read the takeover records",
				slog.String("error", err.Error()))
		}
		return nil
	}
	taken := map[string][]bus.StoredTakeoverRecord{}
	for _, stored := range records {
		if !stored.Record.Finished {
			taken[stored.Record.Role] = append(taken[stored.Record.Role], stored)
		}
	}
	return taken
}

// raiseKeptRoleWake raises role's wake report again when role's kept lane, read from the copy at
// from - the first copy still inside its hour, where the handover's walk with no holder stopped -
// holds a copy the listener kept with at least twenty minutes of its hour left
// (keptLaneWakesItsRole). The report is published once, under the message id of the interval the
// listener's clock falls in (publishSweptRoleWake), so every listener that sweeps the lane in that
// interval names the same report and the stream stores one. A lane whose copies read nothing that
// answers is passed over under a debug line, and the next sweep reads it again. It runs after the
// sweep's handover of the role has given back the role's guard, so neither this read, which can
// take up to roleKeepDrainWindow, nor the report's publish holds up a handover of the role that
// the claim route, a keep or a registration started; it runs under that handover's sweep slot,
// which is given back after it (sweepKeptRoleLanes).
func raiseKeptRoleWake(ctx context.Context, cfg listenerDeliveryHandlerConfig, role string, from uint64) {
	now := cfg.now()
	readCtx, cancel := context.WithTimeout(ctx, roleKeepDrainWindow)
	wakes, err := keptLaneWakesItsRole(readCtx, cfg.client, role, from, now, cfg.keptScanBound())
	cancel()
	if err != nil {
		if ctx.Err() == nil {
			cfg.logger.LogEvent(slog.LevelDebug, "listener kept role sweep could not read the copies that wake a role",
				slog.String("role", role),
				slog.String("error", err.Error()))
		}
		return
	}
	if wakes {
		publishSweptRoleWake(ctx, cfg.clk(), cfg.client, cfg.logger, role, now)
	}
}

// keptLaneWakesItsRole reports whether role's kept lane holds, from the copy stored at from on and
// within scanMax copies, the configuration's scan bound (keptScanBound), a copy the listener kept
// (any kind but bus.KeptCopyOutbox) whose age at now is at most roleKeepWakeAge - a copy of
// Dispatch's delivery of a post the publish route kept (bus.KeptCopyDispatchDelivery) among them,
// whose keep raised the role's wake as every keep of the route does. The read goes forward because
// the stream reads no message before a sequence; a lane's copies grow younger along it, so the read
// ends at the first copy that wakes the role. An outbox copy wakes nothing, as the outbox's own
// keep raises no report, and a copy whose role no read can tell (readRoleFrame) wakes nothing
// either, as the walk ends it, nor does a withdrawal mark (isWithdrawnFrame), which the walk ends
// and forwards to no one. A copy is read field by field, as the walk reads it
// (roleFrame.envelope), so a copy the walk forwards wakes the role, an expects_reply word this
// build does not know among it.
func keptLaneWakesItsRole(ctx context.Context, client *bus.Client, role string, from uint64, now time.Time, scanMax int) (bool, error) {
	subject := bus.KeptRoleSubject(role)
	next := from
	for range scanMax {
		stored, err := client.NextStoredMessage(ctx, subject, next)
		if errors.Is(err, nats.ErrMsgNotFound) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("read role %s's kept lane from %d: %w", role, next, err)
		}
		next = stored.Sequence + 1
		if now.Sub(stored.Time) > roleKeepWakeAge {
			continue
		}
		frame, err := readRoleFrame(stored.Data)
		if err != nil {
			continue
		}
		if item := frame.envelope(); bus.ClassifyKeptCopy(item) != bus.KeptCopyOutbox && !isWithdrawnFrame(item.DedupeKey, stored.MsgID, role) {
			return true, nil
		}
	}
	return false, nil
}
