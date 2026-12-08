package main

import (
	"math"

	"github.com/sjawhar/envoy/internal/contracts"
)

// sizes is how many rows of each kind one run writes. Every figure is the parent spec's Decision
// "Test database sizes" (ten times production) multiplied by Scale, except where the comment on
// the field names another source. A figure never falls below one, so the shape survives the small
// scale the CI test runs at: a data set with no message has no message arm of the graph.
type sizes struct {
	Scale float64

	// These budgets apply only to expert-press. Events remains the filler budget once the
	// actual delivery plan is known. DocumentBlockRefs includes repeats in different blocks.
	expertPress       bool
	TotalEvents       int
	DocumentBlocks    int
	DocumentBlockRefs int

	// Projects is fixed at every scale. It is a shape, not a row count: the spec's "one project
	// with 8,000 of the 20,000 issues" is a statement about the share of one project in ten, and
	// a scale that rounded ten projects down to one would hold no such share and would leave the
	// per-project term statistics with one row to build.
	Projects int
	// BigProjectIssues is the one project of 8,000 issues; the rest are spread over the others.
	BigProjectIssues int
	Issues           int
	// BlockedBy is the 19,800 blocked_by links. HubLinks of them are the heavily linked issue's.
	BlockedBy int
	// HubLinks is the children and the blockers of the one heavily linked issue. 99 of each is
	// the subject sjawhar/legion#2177 measured, so a before-and-after is comparable with its
	// table; it overrides the spec's cap of 30 children for that one issue. A scaled project too
	// small to hold 99 children gets as many as it has issues to spare.
	HubLinks int

	// Documents is the 40,000 `artifacts`, every one a `doc`; Versions the 200,000
	// `artifact_versions` over them. Each issue has a primary document and the rest are extra
	// documents of an issue or of a project.
	Documents int
	Versions  int
	// ManyVersionDocuments have 28 versions each; LargeDocuments have a latest version of
	// LargeVersionMin to LargeVersionMax bytes. The plan's Decision "The large documents are
	// large only at their latest version" holds every other version of them to the ordinary band:
	// the other reading is about 4 GB of markdown, which does not fit the disk.
	ManyVersionDocuments int
	LargeDocuments       int

	Asks         int
	AskFollowers int
	Comments     int
	Messages     int
	Events       int
	Sessions     int

	// WindowDeliveries is the events of a person's words the seed delivers to sessions inside
	// the agents' answers window (writeDeliveries), one item each. 2,000 is the order of the
	// 1,817 buffer reads a call that production's answers read made over its window, so a read of
	// every delivery in the window reads the order of what production's read reads.
	WindowDeliveries int
	// WindowSessions is the sessions those deliveries reach beside the old session: the order of
	// the 383 to 406 sessions that read the answers route in three minutes of production.
	WindowSessions int
	// OldDeliveries is the deliveries to the old session over the 60 days that end four days
	// before the window starts (planDeliveries), and OldSessionWindowDeliveries its deliveries
	// inside the window. Neither is production's: they make the one session whose many
	// deliveries before the window the answers read must not read, and give that session a read
	// of its own in the window.
	OldDeliveries              int
	OldSessionWindowDeliveries int

	// Mentions is the 100,000 rows of `refs`, and BlockMentions the 50,000 rows spread over
	// `block_refs`, `comment_block_refs` and `message_block_refs`. Every mention a document, a
	// comment or a message writes lies inside one of its blocks, so it writes a row of both
	// tables, and that is what makes the first figure twice the second. An ask's question is a
	// part of it, so an ask's mentions write a row of `ask_block_refs` too, a fourth table the
	// spec's second figure does not count.
	DocumentMentions int
	CommentMentions  int
	MessageMentions  int
	AskMentions      int

	// Components is the components of each project, over one architecture snapshot each.
	Components int

	// Priorities is the live priorities the deployment holds, and Advances the `advances`
	// relations issues of every project state on them. The parent spec names neither: the
	// priority landed after it (INFRA-2947), so these two figures are this command's own.
	//
	// Priorities is fixed at every scale, as Projects is. It is a shape and not a row count: a
	// priority is a goal a person writes and reads on one page rather than a row the work
	// grows, a deployment holds a couple of dozen of them however much work hangs under them,
	// and the measurement corpus the api package builds for the same read holds twenty
	// (api/priority_speed_seed_test.go). A scale that rounded them to one would leave the one
	// order with nothing to sort and the parked fault with one priority to group by.
	//
	// Advances scales with the work: a tenth of the issues state a relation of their own, two
	// priorities each (advancesPerIssue), and every issue below one of them inherits what it
	// states, which is what gives the inheritance walk something to carry and leaves the rest of
	// the corpus advancing nothing.
	Priorities int
	Advances   int
}

// versionBandBytes is the markdown size band of an ordinary document version, and
// largeVersionBytes the band of the latest version of each of the 400 large documents. Both are
// the spec's Decision "Test database sizes".
const (
	versionBandMin = 1 << 10
	versionBandMax = 20 << 10
	largeBandMin   = 100 << 10
	largeBandMax   = 660 << 10
)

// blocksPerLatestVersion is the identified blocks the latest version of every document holds: a
// heading, seventeen paragraphs and two tables, which is the twenty blocks the spec gives with
// the tenth of them tables it asks for. A table is one block however many rows it holds: only a
// block the renderer writes through its block path carries an offset, and a table's rows and its
// cells are written inside it (renderVersion).
const (
	blocksPerLatestVersion = 20
	paragraphsPerVersion   = 17
	tablesPerVersion       = 2
)

// newSizes is the data set at scale, every count rounded to the nearest row and held at one.
func newSizes(scale float64) sizes {
	at := func(full int) int { return scaled(full, scale) }
	s := sizes{
		Scale:                scale,
		Projects:             10,
		BigProjectIssues:     at(8_000),
		Issues:               at(20_000),
		BlockedBy:            at(19_800),
		HubLinks:             99,
		Documents:            at(40_000),
		Versions:             at(200_000),
		ManyVersionDocuments: at(4_000),
		LargeDocuments:       at(400),
		Asks:                 at(80_000),
		AskFollowers:         at(80_000),
		Comments:             at(370_000),
		Messages:             at(60_000),
		Events:               at(1_250_000),
		Sessions:             at(2_000),
		DocumentMentions:     at(25_000),
		CommentMentions:      at(20_000),
		MessageMentions:      at(5_000),
		AskMentions:          at(50_000),
		Components:           at(200),
		Priorities:           20,
		Advances:             at(4_000),

		WindowDeliveries:           at(2_000),
		WindowSessions:             at(400),
		OldDeliveries:              at(10_000),
		OldSessionWindowDeliveries: at(20),
	}
	// Each issue owns a primary document, so the extra documents are what is left; and a scale
	// that leaves fewer documents than issues still gives every issue its primary one.
	if s.Documents < s.Issues {
		s.Documents = s.Issues
	}
	if s.BigProjectIssues > s.Issues {
		s.BigProjectIssues = s.Issues
	}
	if s.ManyVersionDocuments > s.Documents {
		s.ManyVersionDocuments = s.Documents
	}
	if s.LargeDocuments > s.Documents {
		s.LargeDocuments = s.Documents
	}
	// A document has at least one version, and the documents with 28 need theirs.
	if least := s.ManyVersionDocuments*versionsPerManyVersionDocument + (s.Documents - s.ManyVersionDocuments); s.Versions < least {
		s.Versions = least
	}
	// The hub cannot have more children or more blockers than the big project has other issues.
	if room := s.BigProjectIssues - 1; room < s.HubLinks {
		s.HubLinks = max(room, 1)
	}
	if s.BlockedBy < s.HubLinks {
		s.BlockedBy = s.HubLinks
	}
	// Every relation is a distinct (issue, priority) pair and an issue states at most
	// contracts.MaxIssueAdvances of them, which a write of the relation holds it to, so a scale
	// whose issues cannot hold the whole figure takes as many pairs as they have.
	if most := s.Issues * min(s.Priorities, contracts.MaxIssueAdvances); s.Advances > most {
		s.Advances = most
	}
	// The old session's first deliveries in the window take the five types in turn
	// (planDeliveries), so its own read lists every kind of item at any scale, and the window
	// holds them. The answers read's three subjects are three sessions: the old one and two of
	// the others.
	if s.OldSessionWindowDeliveries < len(deliveryTypes) {
		s.OldSessionWindowDeliveries = len(deliveryTypes)
	}
	if s.WindowDeliveries < s.OldSessionWindowDeliveries {
		s.WindowDeliveries = s.OldSessionWindowDeliveries
	}
	if s.WindowSessions < 2 {
		s.WindowSessions = 2
	}
	return s
}

const expertPressProfile = "expert-press"

const (
	expertPressBlocksCensus   = 4_460_000
	expertPressVersionsCensus = 602_385
)

func validProfile(profile string) bool {
	return profile == "" || profile == expertPressProfile
}

// newExpertPressSizes uses the aggregate census, not the old search fixture's proportions.
// Both profiles reuse the same planners for projects, links, and delivery spans.
func newExpertPressSizes(scale float64) sizes {
	s := newSizes(scale)
	at := func(full int) int { return scaled(full, scale) }
	s.expertPress = true
	s.Issues = at(16_371)
	s.BigProjectIssues = min(at(6_548), s.Issues)
	s.HubLinks = min(s.HubLinks, s.BigProjectIssues-1)
	s.Advances = min(s.Advances, s.Issues*min(s.Priorities, contracts.MaxIssueAdvances))
	s.Documents = at(110_090)
	s.ManyVersionDocuments = int(math.Round(4_000 * scale))
	s.Versions = max(at(expertPressVersionsCensus), s.Documents+s.ManyVersionDocuments*(versionsPerManyVersionDocument-1))
	s.Asks = at(11_804)
	s.Comments = at(210_709)
	s.Messages = at(34_551)
	s.DocumentMentions = at(900_000)
	s.AskMentions = at(10_000)
	s.CommentMentions = at(65_000)
	s.MessageMentions = at(16_423)
	s.DocumentBlockRefs = at(1_303_188)
	s.DocumentBlocks = max(at(expertPressBlocksCensus), s.Documents*blocksPerLatestVersion+s.DocumentBlockRefs)
	s.TotalEvents = at(1_671_455)
	return s
}

// A historical render reuses the latest layout (with different prose and without citations).
// Index the penultimate version and, for about 24% of documents, the one before it. This adds
// about 5.52M block texts at scale 1 without turning all 602,385 versions into full index writes.
func (s sizes) firstIndexedVersion(index, versions int) int {
	if !s.expertPress {
		return versions
	}
	return max(1, versions-1-share(index, s.Documents, scaled(26_165, s.Scale)))
}

// versionsPerManyVersionDocument is the 28 versions the spec gives 4,000 of the documents. It
// does not scale: it is the shape of one document, not a count of rows.
const versionsPerManyVersionDocument = 28

// scaled is full at scale, rounded to the nearest row and never below one: a count rounded to
// zero would empty an arm of the graph the measurements read.
func scaled(full int, scale float64) int {
	return max(1, int(math.Round(float64(full)*scale)))
}

// versions is how many versions document index holds: 28 for the first ManyVersionDocuments, and
// the rest of the budget shared evenly over the others, the lower-numbered documents taking the
// remainder, so the total is exactly Versions at every scale.
func (s sizes) versions(index int) int {
	if index < s.ManyVersionDocuments {
		return versionsPerManyVersionDocument
	}
	rest := s.Versions - s.ManyVersionDocuments*versionsPerManyVersionDocument
	others := s.Documents - s.ManyVersionDocuments
	if others <= 0 {
		return versionsPerManyVersionDocument
	}
	position := index - s.ManyVersionDocuments
	return share(position, others, rest)
}

// share is how many of total the item at position of n items takes, so the shares over every
// position sum to exactly total and differ by at most one: the whole-number split a count that
// must hit its figure exactly needs.
func share(position, n, total int) int {
	if n <= 0 {
		return 0
	}
	return (position+1)*total/n - position*total/n
}
