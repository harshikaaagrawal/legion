package legionfacts

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/legion"
)

// TestASlowPassReadsTheObservationsThatArrivedWhileItRanAndStampsTheCursor: a pass can take
// minutes, as one that catches up a backlog does, and the Legion state intake goes on writing
// observations while it runs, each stamped by its daemon after the moment the pass began. Each
// page reads the clock again right before it reads its page of the observations (readPages) and
// holds only an observation stamped after that reading, so an observation that arrived while the
// pass ran, and committed before its page read the observations, is an input of that page: it
// moves its issue's row, the pass holds nothing back, and the observations cursor, whose stamp
// moves only with a pass that ends holding none, takes the moment that page read the observations
// at. The board's header reads the cursors' age from their oldest stamp (CursorAge), and the
// events cursor keeps the moment the pass began, so the age after such a pass is the length of
// the pass, and not the time since the last pass that held nothing.
//
// The history is the rig's two trees, read whole by a first pass. The second pass begins a minute
// later and takes two minutes: the clock's first reading, the pass's moment, answers the minute it
// began; right after that reading a daemon's observation of an open issue, stamped 30 s after the
// pass began, commits, and the clock moves to the end of the pass, which every later reading
// answers.
//
// Negative control: with readPage handing readPages a clock that answers ran, the pass's moment,
// the observation stamped 30 s after that moment is held, the pass says it held an input back, the
// open issue's row stays as it was, and the observations cursor's stamp stays at the first pass's
// moment: this test fails.
func TestASlowPassReadsTheObservationsThatArrivedWhileItRanAndStampsTheCursor(t *testing.T) {
	t.Parallel()
	run := newConsumer(t, 2)
	run.pass(t)
	settled := run.cursors(t)[observationsCursor].updatedAt

	open := run.fixture.Open[0]
	began := run.at.Add(time.Minute)
	arrived, ended := began.Add(30*time.Second), began.Add(2*time.Minute)
	run.at = began
	first := true
	run.sched.now = func() time.Time {
		if !first {
			return run.at
		}
		first = false
		run.observe(t, open, legion.FieldPhase, legion.PhaseTesting, arrived)
		run.at = ended
		return began
	}

	changed, heldBack := passHolding(t, run)
	if first {
		t.Fatalf("the pass at %s never read its clock, so no observation arrived while it ran", began.UTC())
	}
	read := observationID(t, run, open)
	if heldBack {
		t.Errorf("the pass that began at %s and ended at %s says it held an input back: the observation of %s (id %d) stamped %s, which arrived while it ran, is held",
			began.UTC(), ended.UTC(), open, read, arrived.UTC())
	}
	stored := run.rows(t)[open]
	if !slices.Contains(changed, open) {
		t.Errorf("the pass that began at %s changed %v, which does not hold %s: the observation of it (id %d) stamped %s, which arrived while the pass ran, moved no row",
			began.UTC(), changed, open, read, arrived.UTC())
	}
	want := computedWhole(t, run)[open]
	want.UpdatedAt = stored.UpdatedAt
	if difference := rowDifference(stored, want); difference != "" {
		t.Errorf("the stored row of %s is not the row a computation of %s whole answers at %s, the moment its page read the observations at: %s",
			open, run.fixture.Project, ended.UTC(), difference)
	}
	heads, cursors := run.feedHeads(t), run.cursors(t)
	for _, name := range []string{observationsCursor, observationsAheadCursor} {
		if at := cursors[name].position; at != heads[name] {
			t.Errorf("after the pass that met the observation at %d the %s cursor stands at %d, want its feed's head %d", read, name, at, heads[name])
		}
	}
	if stamped := cursors[observationsCursor].updatedAt; !stamped.Equal(ended) {
		t.Errorf("after the pass that began at %s the observations cursor is stamped %s, want %s, the moment its page read the observations at; the last pass that held nothing ran at %s",
			began.UTC(), stamped.UTC(), ended.UTC(), settled.UTC())
	}
	if stamped := cursors[eventsCursor].updatedAt; !stamped.Equal(began) {
		t.Errorf("after the pass that began at %s the events cursor is stamped %s, want the pass's moment %s", began.UTC(), stamped.UTC(), began.UTC())
	}
	age := cursorAge(t, run)
	if age != ended.Sub(began) {
		t.Errorf("at %s, the end of the pass that began at %s, the facts are %s old, want %s, the length of the pass; the last pass that held nothing before it ran at %s, %s earlier",
			ended.UTC(), began.UTC(), age, ended.Sub(began), settled.UTC(), ended.Sub(settled))
	}
	t.Logf("a pass that began at %s and ended at %s met the observation of %s (id %d) stamped %s, which arrived while it ran: it changed %v, held an input back %t, stamped the observations cursor %s and read the facts %s old",
		began.UTC(), ended.UTC(), open, read, arrived.UTC(), changed, heldBack, cursors[observationsCursor].updatedAt.UTC(), age)
}

// TestAnObservationCommittedAfterItsPageReadItsMomentIsHeld: a page's moment is the last reading
// of the clock before it reads its page of the observations (readPages), so an observation that
// commits after that reading, stamped after it, and before the page's statement runs is one the
// statement reads and no input of the page: the page holds it (readObservationPage), as it holds
// a row a daemon whose clock leads Dispatch's stamped ahead. The pass says it held an input back,
// so the loop asks for another soon (runPass); the observations cursor stands below the held row
// and keeps the stamp of the last pass that held none, so the cursors' age grows with the hold;
// and the held row moves no row until a page whose moment has passed it reads it. This is the hold
// a page's own moment keeps: a moment read for each page reads the observations that arrived while
// the pass ran (TestASlowPassReadsTheObservationsThatArrivedWhileItRanAndStampsTheCursor), and no
// page names an issue for an input newer than the moment its rows are of.
//
// The history is the rig's four trees, one open issue each, read whole by a first pass. At every
// reading of the second pass's clock an observation of the next open issue commits, stamped a
// millisecond after the moment that reading answers, and the clock moves on a minute: the
// observations keep arriving while the pass runs, each just after a reading of the clock. The one
// committed right after the page read its moment is stamped after that moment, is read by the
// statement that reads the observations, and is the last the clock committed; every earlier one
// is stamped before that moment. The check reads the page's moment from the cursor of the
// observations read ahead (its at), so it counts no readings of the clock.
//
// Negative control: with ran, the pass's one reading of the clock, deciding every page's hold and
// the moment the cursor of the observations read ahead records (aheadAt), while each page still
// reads the clock again for its change cursor (checked, readPages), the observation committed at
// that second reading is held along with the one committed at ran: two rows are stamped after the
// moment the cursor records, and this test fails at its check that the last one committed is the
// only one held.
func TestAnObservationCommittedAfterItsPageReadItsMomentIsHeld(t *testing.T) {
	t.Parallel()
	run := newConsumer(t, 4)
	run.pass(t)
	settled := run.cursors(t)[observationsCursor].updatedAt
	run.at = run.at.Add(time.Minute)
	before := run.rows(t)

	type arrival struct {
		id       int64
		issue    string
		observed time.Time
	}
	describe := func(arrivals []arrival) string {
		described := make([]string, 0, len(arrivals))
		for _, one := range arrivals {
			described = append(described, fmt.Sprintf("%s (id %d) stamped %s", one.issue, one.id, one.observed.UTC()))
		}
		return "[" + strings.Join(described, ", ") + "]"
	}
	arrivals := []arrival{}
	run.sched.now = func() time.Time {
		m := run.at
		if len(arrivals) == len(run.fixture.Open) {
			t.Fatalf("the pass read its clock %d times, more than the %d open issues it has to observe, one at each reading", len(arrivals)+1, len(run.fixture.Open))
		}
		issue := run.fixture.Open[len(arrivals)]
		observed := m.Add(time.Millisecond)
		run.observe(t, issue, legion.FieldPhase, legion.PhaseTesting, observed)
		arrivals = append(arrivals, arrival{id: observationID(t, run, issue), issue: issue, observed: observed})
		run.at = m.Add(time.Minute)
		return m
	}

	changed, heldBack := passHolding(t, run)
	if !heldBack {
		t.Errorf("the pass whose clock committed the observations %s says it held no input back", describe(arrivals))
	}
	stood, _, err := readCursors(t.Context(), run.database.Pool)
	if err != nil {
		t.Fatalf("read the moment the page read the observations at: %v", err)
	}
	moment := stood.observations.aheadAt
	late := []arrival{}
	for _, one := range arrivals {
		if one.observed.After(moment) {
			late = append(late, one)
		}
	}
	if len(late) != 1 || late[0].id != arrivals[len(arrivals)-1].id {
		t.Fatalf("the page read the observations at %s, and of the observations the clock committed, %s, those stamped after it are %s; want exactly the last one committed",
			moment.UTC(), describe(arrivals), describe(late))
	}
	held := late[0]
	if want := moment.Add(time.Millisecond); !held.observed.Equal(want) {
		t.Errorf("the held observation of %s (id %d) is stamped %s, want %s, a millisecond after the moment %s its page read the observations at",
			held.issue, held.id, held.observed.UTC(), want.UTC(), moment.UTC())
	}
	heads, cursors := run.feedHeads(t), run.cursors(t)
	through := cursors[observationsCursor].position
	if through != held.id-1 {
		t.Errorf("the pass that held the observation at %d left the observations cursor at %d, want %d, the id below it", held.id, through, held.id-1)
	}
	if at := cursors[observationsAheadCursor].position; at != held.id || at != heads[observationsAheadCursor] {
		t.Errorf("the pass that read the observation at %d left the cursor of the rows read ahead at %d, want that id, the feed's head %d", held.id, at, heads[observationsAheadCursor])
	}
	for _, one := range arrivals[:len(arrivals)-1] {
		if one.id > through {
			t.Errorf("the observation of %s (id %d) stamped %s, before the page's moment %s, stands above the observations cursor at %d",
				one.issue, one.id, one.observed.UTC(), moment.UTC(), through)
		}
	}
	if stamped := cursors[observationsCursor].updatedAt; !stamped.Equal(settled) {
		t.Errorf("the pass that held the observation at %d stamped the observations cursor %s, want %s, the last pass that held nothing", held.id, stamped.UTC(), settled.UTC())
	}
	if slices.Contains(changed, held.issue) || !sameRow(run.rows(t)[held.issue], before[held.issue]) {
		t.Errorf("the pass changed %v and %s's row from the observation at %d stamped %s, after the moment %s its page read the observations at",
			changed, held.issue, held.id, held.observed.UTC(), moment.UTC())
	}

	run.at = held.observed.Add(time.Minute)
	run.sched.now = func() time.Time { return run.at }
	later, heldBack := passHolding(t, run)
	if heldBack {
		t.Errorf("the pass at %s, past the held observation of %s (id %d) stamped %s, says it held an input back", run.at.UTC(), held.issue, held.id, held.observed.UTC())
	}
	if !slices.Contains(later, held.issue) {
		t.Errorf("the pass at %s, past the held observation of %s (id %d) stamped %s, changed %v, which does not hold %s",
			run.at.UTC(), held.issue, held.id, held.observed.UTC(), later, held.issue)
	}
	heads, cursors = run.feedHeads(t), run.cursors(t)
	for _, name := range []string{observationsCursor, observationsAheadCursor} {
		if at := cursors[name].position; at != heads[name] {
			t.Errorf("after the pass past the held observation the %s cursor stands at %d, want its feed's head %d", name, at, heads[name])
		}
	}
	if stamped := cursors[observationsCursor].updatedAt; !stamped.Equal(run.at) {
		t.Errorf("after the pass at %s, which held nothing, the observations cursor is stamped %s, want %s", run.at.UTC(), stamped.UTC(), run.at.UTC())
	}
	t.Logf("the clock committed %s; the page that read the observations at %s held %s (id %d) alone, changed %v and left the observations cursor at %d stamped %s; the pass at %s read it and changed %v",
		describe(arrivals), moment.UTC(), held.issue, held.id, changed, through, settled.UTC(), run.at.UTC(), later)
}

// TestAPassWhoseClockMovesWritesTheRowsOfAPassAtOneMoment: each page of a pass computes its rows
// as of a moment of its own (readPages), so a pass of many pages computes at many moments, each
// later than the pass's start. An open issue's row is closed at the newest input its facts read
// (metrics.ProjectFactsClosed), and no input arrives while this pass runs, so the moments its
// pages compute at move no fact: the rows it writes are the rows a pass at one moment writes,
// which is the moment every page of a pass computes at when the pass reads the clock once, and the
// rows every pass test of this package holds the stored rows to (storedRowsAreTheWholeComputation).
// updated_at is the write's own moment and no fact.
//
// The history is the rig's three trees, read whole by a first pass. A minute later each open
// issue has a phase observation and the first of them an event, all committed before the pass
// and stamped before its start; the rows a computation of the whole project answers at that start
// are what the pass must write. The pass reads one row of each feed a page (schedule.page), so it
// reads many pages, and its clock moves a minute on at each reading, so each page reads a moment
// of its own.
func TestAPassWhoseClockMovesWritesTheRowsOfAPassAtOneMoment(t *testing.T) {
	t.Parallel()
	run := newConsumer(t, 3)
	run.pass(t)
	run.at = run.at.Add(time.Minute)
	for _, open := range run.fixture.Open {
		run.observe(t, open, legion.FieldPhase, legion.PhaseTesting, run.at.Add(-time.Second))
	}
	run.writeEvent(t, run.fixture.Open[0], "implementer", "issue.updated", `{"status":"in_progress"}`, run.at.Add(-time.Minute))
	want := computedWhole(t, run)

	start := run.at
	run.sched.page = 1
	readings := 0
	run.sched.now = func() time.Time {
		readings++
		m := run.at
		run.at = m.Add(time.Minute)
		return m
	}

	changed, heldBack := passHolding(t, run)
	if heldBack {
		t.Errorf("the pass that began at %s, after every input it read, says it held an input back", start.UTC())
	}
	// The pass reads its clock once, and each page reads it twice, for checked and for its moment;
	// the observations alone, one a page, take a page each and a page after the last full one.
	if least := 1 + 2*(len(run.fixture.Open)+1); readings < least {
		t.Errorf("the pass of one-row pages read its clock %d times, want at least %d: one for the pass and two for each of the %d pages its %d observations take, so the check above read fewer pages than it needs",
			readings, least, len(run.fixture.Open)+1, len(run.fixture.Open))
	}
	storedRowsAreTheWholeComputation(t, run, want,
		fmt.Sprintf("the pass of one-row pages whose clock moved a minute on at each of its %d readings from %s", readings, start.UTC()))
	heads, cursors := run.feedHeads(t), run.cursors(t)
	for _, name := range []string{eventsCursor, observationsCursor, observationsAheadCursor} {
		if at := cursors[name].position; at != heads[name] {
			t.Errorf("after the pass of one-row pages the %s cursor stands at %d, want its feed's head %d", name, at, heads[name])
		}
	}
	t.Logf("a pass of one-row pages read its clock %d times from %s to %s, each page a moment of its own, changed %v and wrote the rows of a pass at %s",
		readings, start.UTC(), run.at.Add(-time.Minute).UTC(), changed, start.UTC())
}

// TestEveryObservationThatArrivesDuringAPassOfManyPagesIsReadByThatPass: a pass that catches up a
// backlog reads many pages and takes minutes, and the Legion state intake goes on writing
// observations while it runs. Each page reads a moment of its own right before it reads its page
// of the observations (readPages) and holds only an observation stamped after that moment
// (readObservationPage), so an observation that commits while the pass runs, after one page read
// its moment, is read by a later page of the same pass, which computes the row of its issue. The
// pass ends holding nothing, and the observations cursor, whose stamp moves only with a pass that
// ends holding none, takes the moment its last page read the observations at. The events cursor
// keeps the pass's own moment (advanceCursors), so the cursors' age the board's header reads
// (CursorAge) is at most the length of the pass.
//
// The history is the rig's five trees, read whole by a first pass. The second pass begins a
// minute later and reads one row of each feed a page (schedule.page), so it reads many pages. Its
// clock moves 20 s on at each reading, and at every third reading, until nine have arrived, a
// phase observation of the next open issue commits, stamped 5 s before the moment that reading
// answers. No observation is newer than the moment of the page that reads it, so the pass reads
// every one of them in its own run, and the rows it leaves are the rows a computation of the
// whole project answers at its end.
//
// Two preconditions stop the test by name where a change of the fixture or of the page size
// leaves it nothing to check. The pass reads its clock once, and each page twice, first for
// checked and then for its moment (schedule), so a pass of more than one page reads it at least
// five times. The first page's moment is the pass's third reading, so an observation that commits
// at a later reading committed after the first page read its moment, and at least one must, or no
// later page has an arrival to read.
//
// Negative controls, each run alone. (a) Every page reads the clock for itself and computes its
// rows at that moment, but its hold, and the moment the cursor of the observations read ahead
// keeps (aheadAt), are the moment the pass's first page read, which each later page reuses: the
// eight observations that arrive after the first page are held, the pass says it held an input
// back, the observations cursor stands below the first of them, its stamp stays at the first
// pass's moment, the facts read older than the pass, and the rows of the issues they name are not
// the whole computation: this test fails. (b) One moment for the whole pass: each page still reads
// the clock for checked, while its hold, its rows and aheadAt are ran, the pass's moment: all nine
// observations are held, the first among them, so the observations cursor stands below that first
// one, the pass changes no row, and the test fails as it does under (a).
func TestEveryObservationThatArrivesDuringAPassOfManyPagesIsReadByThatPass(t *testing.T) {
	t.Parallel()
	run := newConsumer(t, 5)
	run.pass(t)
	settled := run.cursors(t)[observationsCursor].updatedAt
	run.at = run.at.Add(time.Minute)
	began := run.at
	run.sched.page = 1

	// An arrival is an observation the clock committed: its id, its issue and its stamp, and the
	// reading of the clock it committed at, by count and by the moment that reading answered.
	type arrival struct {
		id       int64
		issue    string
		observed time.Time
		reading  int
		at       time.Time
	}
	describe := func(arrivals []arrival) string {
		described := make([]string, 0, len(arrivals))
		for _, one := range arrivals {
			described = append(described, fmt.Sprintf("%s (id %d) stamped %s, committed at reading %d (%s)",
				one.issue, one.id, one.observed.UTC(), one.reading, one.at.UTC()))
		}
		return "[" + strings.Join(described, ", ") + "]"
	}
	arrivals := []arrival{}
	readings := 0
	var firstPage time.Time
	run.sched.now = func() time.Time {
		readings++
		m := run.at
		if readings == 3 {
			firstPage = m
		}
		if readings%3 == 0 && len(arrivals) < 9 {
			issue := run.fixture.Open[len(arrivals)%len(run.fixture.Open)]
			phase := legion.PhaseTesting
			if len(arrivals)%2 == 1 {
				phase = legion.PhaseReviewing
			}
			observed := m.Add(-5 * time.Second)
			run.observe(t, issue, legion.FieldPhase, phase, observed)
			arrivals = append(arrivals, arrival{id: observationID(t, run, issue), issue: issue, observed: observed, reading: readings, at: m})
		}
		run.at = m.Add(20 * time.Second)
		return m
	}

	changed, heldBack := passHolding(t, run)
	end := run.at
	// The pass reads its clock once, for its own moment, and each page twice, first for checked
	// and then for the page's moment (schedule): a pass of more than one page reads it at least
	// 1 + 2*2 times.
	if least := 1 + 2*2; readings < least {
		t.Fatalf("the pass of one-row pages that began at %s read its clock %d times, want at least %d: once for the pass and twice for each of two pages (schedule), so fewer than two of its pages read a moment and no observation can have arrived between two of them",
			began.UTC(), readings, least)
	}
	// The first page's moment is the pass's third reading of the clock: one for the pass, then the
	// page's checked, then its moment. An arrival at a later reading committed after the first page
	// read its moment, and only a later page of the pass can read it.
	afterFirst := 0
	for _, one := range arrivals {
		if one.at.After(firstPage) {
			afterFirst++
		}
	}
	if afterFirst == 0 {
		t.Fatalf("of the %d observations the clock committed while the pass that began at %s ran, %s, %d committed after %s, the moment its first page read at the pass's third reading of the clock; want at least one, or no page after the first had an arrival to read",
			len(arrivals), began.UTC(), describe(arrivals), afterFirst, firstPage.UTC())
	}
	last := arrivals[len(arrivals)-1]
	lastCommit := last.at
	ids := fmt.Sprintf("ids %d to %d", arrivals[0].id, last.id)

	if heldBack {
		t.Errorf("the pass that began at %s and ended at %s says it held an input back, though each observation the clock committed, %s, is stamped 5 s before the moment of the reading it committed at",
			began.UTC(), end.UTC(), describe(arrivals))
	}
	heads, cursors := run.feedHeads(t), run.cursors(t)
	for _, name := range []string{observationsCursor, observationsAheadCursor} {
		if at := cursors[name].position; at != heads[name] {
			t.Errorf("after the pass that began at %s met the observations at %s, the %s cursor stands at %d, want its feed's head %d",
				began.UTC(), ids, name, at, heads[name])
		}
	}
	stood, _, err := readCursors(t.Context(), run.database.Pool)
	if err != nil {
		t.Fatalf("read the moment the pass's last page read the observations at: %v", err)
	}
	lastPage := stood.observations.aheadAt
	stamped := cursors[observationsCursor].updatedAt
	if !stamped.After(lastCommit) {
		t.Errorf("after the pass that began at %s the observations cursor is stamped %s, want a moment after %s, the reading the last arrival, %s (id %d), committed at; the last pass that held nothing ran at %s",
			began.UTC(), stamped.UTC(), lastCommit.UTC(), last.issue, last.id, settled.UTC())
	}
	if !stamped.Equal(lastPage) {
		t.Errorf("after the pass that began at %s the observations cursor is stamped %s, want %s, the moment its last page read the observations at (the at of the cursor of the observations read ahead)",
			began.UTC(), stamped.UTC(), lastPage.UTC())
	}
	if stamped := cursors[eventsCursor].updatedAt; !stamped.Equal(began) {
		t.Errorf("after the pass that began at %s the events cursor is stamped %s, want the pass's moment %s", began.UTC(), stamped.UTC(), began.UTC())
	}
	age := cursorAge(t, run)
	if age > end.Sub(began) {
		t.Errorf("at %s, the end of the pass that began at %s, the facts are %s old, want at most %s, the length of the pass; the last pass that held nothing before it ran at %s",
			end.UTC(), began.UTC(), age, end.Sub(began), settled.UTC())
	}
	storedRowsAreTheWholeComputation(t, run, computedWhole(t, run),
		fmt.Sprintf("the pass of one-row pages that began at %s while the observations at %s arrived", began.UTC(), ids))
	t.Logf("a pass of one-row pages that began at %s and ended at %s read its clock %d times while %d observations arrived (%s), %d of them after its first page read its moment %s: it changed %v, held an input back %t, stamped the events cursor %s and the observations cursor %s, after the last arrival at %s, and its last page read the observations at %s; the facts read %s old",
		began.UTC(), end.UTC(), readings, len(arrivals), ids, afterFirst, firstPage.UTC(), changed, heldBack, cursors[eventsCursor].updatedAt.UTC(), stamped.UTC(), lastCommit.UTC(), lastPage.UTC(), age)
}

// TestAPassWhoseLaterPageReadsTheRowAnEarlierPageHeldEndsHoldingNothing: a page of a pass holds
// each observation stamped after its own moment (readObservationPage), and the page after it reads
// again each row between the observations cursor and the cursor of the rows read ahead observed
// after the moment of the page before it, and names that row once its own moment has passed it. A
// row an earlier page of a pass held and a later page of the same pass read is therefore no hold of
// the pass: the pass ends holding nothing, so the loop asks for no retry (runPass) and its backoff
// takes no step, and the observations cursor, whose stamp moves only with a pass that ends holding
// none, takes the moment the pass's last page read the observations at. The pass answers its last
// page's hold (pass), because the last page reads again every row still held.
//
// The history is the rig's two trees, read whole by a first pass. The second pass begins a minute
// later and reads one row of each feed a page (schedule.page), so the page that reads the new
// observation is full and another page follows it. Its clock answers the consumer's and moves it a
// minute on at each reading. At the first reading, the pass's own moment, before any page reads
// anything, a phase observation of an open issue commits, stamped 150 s after the pass began: the
// first page reads its moment after that, two minutes after the pass began and before the stamp,
// so it holds the observation, and the page after it reads its moment minutes on and reads it.
//
// The test does not rest on that arithmetic alone. At every reading of the clock after the first it
// reads the committed cursor rows, where an observations cursor that stands below the cursor of the
// rows read ahead is a page of this pass that committed with a row held, and it stops by name where
// no page held one, or where the row held is not the observation: a change of how many times a pass
// reads its clock, which moves the first page's moment past the stamp, fails it rather than leaves
// it nothing to check.
//
// Negative control: with the pass answering that it held an input back when any of its pages held
// one, the pass answers true here and this test fails.
func TestAPassWhoseLaterPageReadsTheRowAnEarlierPageHeldEndsHoldingNothing(t *testing.T) {
	t.Parallel()
	run := newConsumer(t, 2)
	run.pass(t)
	began := run.at.Add(time.Minute)
	run.at = began
	run.sched.page = 1

	open := run.fixture.Open[0]
	stamp := began.Add(150 * time.Second)
	var id int64
	readings := 0
	// sawHeld is whether a page of the pass committed with a row held, heldID that row's id, and
	// heldBy the moment the page that held it read the observations at (its aheadAt).
	sawHeld := false
	var heldID int64
	var heldBy time.Time
	run.sched.now = func() time.Time {
		readings++
		m := run.at
		run.at = m.Add(time.Minute)
		if readings == 1 {
			run.observe(t, open, legion.FieldPhase, legion.PhaseTesting, stamp)
			id = observationID(t, run, open)
			return m
		}
		stood, _, err := readCursors(t.Context(), run.database.Pool)
		if err != nil {
			t.Fatalf("read the cursors at reading %d of the clock of the pass that began at %s: %v", readings, began.UTC(), err)
		}
		if stood.observations.through < stood.observations.ahead {
			if !sawHeld {
				heldBy = stood.observations.aheadAt
			}
			sawHeld, heldID = true, stood.observations.through+1
		}
		return m
	}

	changed, heldBack := passHolding(t, run)
	if readings == 0 {
		t.Fatalf("the pass at %s never read its clock, so no observation was committed while it ran", began.UTC())
	}
	if !sawHeld {
		t.Fatalf("at none of the %d readings of its clock after the first, from %s to %s, did the pass that began at %s stand with a committed page holding a row, so no page held the observation of %s (id %d) stamped %s and this test has nothing to check",
			readings-1, began.Add(time.Minute).UTC(), run.at.Add(-time.Minute).UTC(), began.UTC(), open, id, stamp.UTC())
	}
	if heldID != id {
		t.Fatalf("the page of the pass that began at %s that read the observations at %s committed holding the row at %d, want %d, the observation of %s stamped %s",
			began.UTC(), heldBy.UTC(), heldID, id, open, stamp.UTC())
	}
	stood, _, err := readCursors(t.Context(), run.database.Pool)
	if err != nil {
		t.Fatalf("read the moment the pass's last page read the observations at: %v", err)
	}
	lastPage := stood.observations.aheadAt

	if heldBack {
		t.Errorf("the pass that began at %s says it held an input back, though the observation of %s (id %d) stamped %s, which its page that read the observations at %s held, was read again by a later page, and its last page read the observations at %s",
			began.UTC(), open, id, stamp.UTC(), heldBy.UTC(), lastPage.UTC())
	}
	heads, cursors := run.feedHeads(t), run.cursors(t)
	for _, name := range []string{observationsCursor, observationsAheadCursor} {
		if at := cursors[name].position; at != heads[name] {
			t.Errorf("after the pass that began at %s, whose page that read the observations at %s held the row at %d, the %s cursor stands at %d, want its feed's head %d",
				began.UTC(), heldBy.UTC(), id, name, at, heads[name])
		}
	}
	stamped := cursors[observationsCursor].updatedAt
	if !stamped.Equal(lastPage) {
		t.Errorf("after the pass that began at %s the observations cursor is stamped %s, want %s, the moment its last page read the observations at (the at of the cursor of the observations read ahead)",
			began.UTC(), stamped.UTC(), lastPage.UTC())
	}
	if !stamped.After(stamp) {
		t.Errorf("after the pass that began at %s the observations cursor is stamped %s, want a moment after %s, the stamp of the observation of %s (id %d) the pass read",
			began.UTC(), stamped.UTC(), stamp.UTC(), open, id)
	}
	if !slices.Contains(changed, open) {
		t.Errorf("the pass that began at %s changed %v, which does not hold %s: the observation of it (id %d) stamped %s, which a later page read, moved no row",
			began.UTC(), changed, open, id, stamp.UTC())
	}
	stored := run.rows(t)[open]
	want := computedWhole(t, run)[open]
	want.UpdatedAt = stored.UpdatedAt
	if difference := rowDifference(stored, want); difference != "" {
		t.Errorf("the stored row of %s is not the row a computation of %s whole answers at %s, after the last page's moment %s: %s",
			open, run.fixture.Project, run.at.UTC(), lastPage.UTC(), difference)
	}
	t.Logf("a pass of one-row pages that began at %s read its clock %d times; its page that read the observations at %s held the observation of %s (id %d) stamped %s, and its last page read the observations at %s: it changed %v, held an input back %t and stamped the observations cursor %s",
		began.UTC(), readings, heldBy.UTC(), open, id, stamp.UTC(), lastPage.UTC(), changed, heldBack, stamped.UTC())
}
