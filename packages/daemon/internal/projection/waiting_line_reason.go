// Package projection: this file holds the waiting line's own sentence — what every member of
// the line is told about its place in it (api.WaitingLineView.Reason) — and the two helpers
// that count in English for it. The fill of the line is its one caller (Project, project.go),
// and waiting_line_reason_test.go beside it renders the entries themselves and reads no
// database. The sentences of `why` are the file next to it (why.go).
package projection

import (
	"fmt"
	"strings"
	"time"

	"github.com/sjawhar/legion/daemon/internal/record"
)

// waitingForRank is the reason for a member without a current decision.
const waitingForRank = "The daemon starts no issue from the line until it reads Dispatch's delivery rank decision."

// waitingWithNoRankRoute is the reason for a member of a line whose Dispatch serves no
// delivery-rank route (record.LineFacts.RankFallback), which takes the order before the reader
// release (record.LineBeforeRank) and starts from it.
const waitingWithNoRankRoute = "Dispatch serves no delivery-rank route, so the line takes the order before the reader release: priority first, then the work that came back, then new starts by board rank."

// fallbackLineReason is the reason of a member of such a line, with the clause that tells a
// member holding its slot, or one the promotion passes over while its wait lasts, what it waits
// for, as waitingLineReason tells it.
func fallbackLineReason(entry record.LineEntry) string {
	switch {
	case entry.Holds:
		return waitingWithNoRankRoute + holdsItsSlot
	case entry.Kind == record.LineWaitingOnIssue && len(entry.Waits) > 0:
		return waitingWithNoRankRoute + waitsItsTurn
	}
	return waitingWithNoRankRoute
}

// waitingLineReason describes the member's wait and its place within the part. partLength counts
// the members of its own band and part, and returnedLength the returned part of its own band.
func waitingLineReason(entry record.LineEntry, partLength, returnedLength int) string {
	if entry.Band == "" {
		return waitingForRank
	}
	placed, band := "", ""
	if entry.Band != record.BandAll {
		placed = priorityPlaced(entry) + " "
		band = " " + bandWords(entry.Priority)
	}
	switch entry.Part {
	case record.PartReturned:
		came := ""
		switch entry.Kind {
		case record.LineReturning:
			came = "Its work came back"
		case record.LineAnswered:
			came = "A person answered it, and its work came back"
		case record.LineFirstPhase:
			came = "Its design gate opened"
		case record.LineWaitingOnIssue:
			came = "It gave its admission slot back to wait on another issue"
			if len(entry.Waits) > 0 {
				came = "It gave its admission slot back to wait on " + strings.Join(entry.Waits, ", ")
			}
		}
		if !entry.Since.IsZero() {
			came += " at " + entry.Since.UTC().Format(time.RFC3339)
		}
		// A mark that still stands with nothing left to wait on: its blockers closed while the
		// cap was full, and it now takes the next free slot like the rest of its part.
		if entry.Kind == record.LineWaitingOnIssue && len(entry.Waits) == 0 {
			came += ", and that wait has ended"
		}
		place := fmt.Sprintf("%sIt is %s of %s%s whose work came back",
			placed, englishOrdinal(entry.PartPlace), issuesCounted(partLength), band)
		if entry.Holds {
			return came + ". " + place + "." + holdsItsSlot
		}
		// The promotion passes over a member that still waits on an issue (its Waits), so it
		// does not take the free slots before the rest of its band (admit.releaseSlotsForWaits).
		// A member whose waits all ended takes them like the rest of its part.
		if entry.Kind == record.LineWaitingOnIssue && len(entry.Waits) > 0 {
			return came + ". " + place + "." + waitsItsTurn
		}
		takes := "they take"
		if partLength == 1 {
			takes = "it takes"
		}
		// Within its band the returned part goes first; every band of a higher priority goes
		// before it, so the clause names what it goes before and nothing more.
		return fmt.Sprintf("%s. %s, and %s the free slots before the issues%s that have not started.", came, place, takes, band)
	case record.PartStarting:
		started := "have"
		if partLength == 1 {
			started = "has"
		}
		place := fmt.Sprintf("%sIt is %s of %s%s that %s not started, in Dispatch's delivery rank",
			placed, englishOrdinal(entry.PartPlace), issuesCounted(partLength), band, started)
		switch {
		case entry.Holds:
			return "It has not started. " + place + "." + holdsItsSlot
		case returnedLength == 0:
			return "It has not started. " + place + "."
		}
		stand := "stand"
		if returnedLength == 1 {
			stand = "stands"
		}
		// The returned part of its own band alone stands ahead of it there: returnedLength counts
		// that band's returned part and no other band's.
		return fmt.Sprintf("It has not started. %s, and %s%s whose work came back %s ahead of all of them.",
			place, issuesCounted(returnedLength), band, stand)
	}
	// Every entry the line builds stands in one of the two parts, set where the line places it
	// (record.Waiting's final loops), so no member reaches this. A part this release has no
	// sentence for renders nothing, and its member is served no reason rather than a sentence
	// about a line it does not stand in.
	return ""
}

// bandWords names the priority band in the counts of the sentence.
func bandWords(priority record.Priority) string {
	if priority == record.NoPriority {
		return "with no priority"
	}
	return "at " + priority.String()
}

// priorityPlaced explains the decision's band. An issue can inherit a higher band from
// the rank of an issue it blocks, whose key the decision need not expose.
func priorityPlaced(entry record.LineEntry) string {
	if entry.Priority == record.NoPriority {
		return "It has no priority, so it waits after every issue at P0 to P3."
	}
	at := "It waits at " + entry.Priority.String()
	base := entry.Issue.AdmissionPriority()
	switch {
	case base == record.NoPriority || entry.Priority < base:
		return at + ", from the rank of an issue it blocks."
	case base == entry.Priority && entry.Issue.Resolved.Known && entry.Issue.Resolved.From != "":
		return at + ", the priority of " + entry.Issue.Resolved.From + ", the nearest issue above it in Dispatch that has one."
	case base == entry.Priority:
		return at + ", its own priority."
	default:
		return at + "."
	}
}

// holdsItsSlot is the last clause of every member that already holds one of the cap's slots: it
// waits for no slot to free, so the clause that tells the rest of the line what it queues for is
// this truth instead (waitingLineReason). It opens on a space because it follows the full stop
// the place clause ends on.
const holdsItsSlot = " It already holds its admission slot, so it resumes at the next pass whatever the cap says."

// waitsItsTurn is the last clause of a member that gave its slot back to wait on another issue
// (record.LineWaitingOnIssue), holds none, and still names a wait (record.LineEntry.Waits, read
// there rather than off the kind, since the kind outlasts the wait): the promotion passes over
// it while the wait lasts, so telling it that it takes the free slots first would be false, and
// the clause says that it takes one by itself after the wait instead. It opens on a space for
// the reason holdsItsSlot does. The rule is admit.releaseSlotsForWaits.
const waitsItsTurn = " The promotion passes over it while that wait lasts, and after the wait it takes a free slot again by itself."

// englishOrdinal is n as a person writes a place: 1st, 2nd, 3rd and `th` for the rest, with 11,
// 12 and 13 taking `th` whatever their last digit says — so 11th, 12th and 13th, and 21st, 22nd,
// 23rd, 101st and 111th. The places of the line count from 1 (record.LineEntry.PartPlace), so no
// other number reaches it.
func englishOrdinal(n int) string {
	suffix := "th"
	if tens := n % 100; tens < 11 || tens > 13 {
		switch n % 10 {
		case 1:
			suffix = "st"
		case 2:
			suffix = "nd"
		case 3:
			suffix = "rd"
		}
	}
	return fmt.Sprintf("%d%s", n, suffix)
}

// issuesCounted is a count of issues with the noun a person reads it with: `1 issue`, and
// `7 issues` for every other count. The verb that follows is the caller's, since the clauses
// that carry this count take different ones (waitingLineReason).
func issuesCounted(n int) string {
	if n == 1 {
		return "1 issue"
	}
	return fmt.Sprintf("%d issues", n)
}
