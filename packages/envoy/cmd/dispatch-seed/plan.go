package main

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/rank"
	"github.com/sjawhar/envoy/internal/fold"
)

// seedPlan is every row the run will write, with its key, its uuid and its time, decided before
// anything is written. The text of a row is not here: it is drawn when the row is written, from
// the same source in the same order. The plan is settled first because a mention written into one
// row's text names another row by the id it will have, and a document's text is indexed in the
// same pass that writes it.
type seedPlan struct {
	sizes      sizes
	vocabulary *vocabulary
	random     *rand.Rand

	projects   []projectPlan
	issues     []issuePlan
	documents  []documentPlan
	asks       []askPlan
	comments   []commentPlan
	messages   []messagePlan
	components []componentPlan
	sessions   []string

	// issueAsks and issueComments are the asks and comments a reference can name: the ones an
	// issue owns, whose `dispatch://KEY/ask/<id>` and `dispatch://KEY/comment/<id>` the grammar
	// reads.
	issueAsks     []int
	issueComments []int

	// The first open standalone issue asks get long reply threads for the answer trace.
	hotAskThreads []int

	// hub is the issue with HubLinks children and HubLinks blockers, the heavily linked node
	// sjawhar/legion#2177 measured; chainHead the first document of the longest mention chain;
	// anchored the document carrying anchored comments and a table-row anchor; deepest an issue
	// at the deepest parent chain.
	hub       int
	chainHead int
	anchored  int
	deepest   int
}

// projectPlan is one project with its default repository and the second repository the issues
// that carry one of their own use.
type projectPlan struct {
	Key        string
	Name       string
	Repo       string
	OwnRepo    string
	FirstIssue int
	Issues     int
}

// issuePlan is one issue: its key, the project and parent it belongs to, its depth in the parent
// chain (1 for a root), the blockers that link to it, and the primary document it owns.
type issuePlan struct {
	Key       string
	Project   int
	Number    int
	Parent    int // index into issues, or -1
	Depth     int
	Children  int
	Rank      string
	Status    string
	OwnRepo   bool
	CreatedAt time.Time
	Primary   int // index into documents
}

// closed is whether the seed writes the issue closed: a done issue is the one writeIssues writes
// with closed_at set, as a close leaves it. planAsks reads it too, since a close leaves no ask of
// its issue open.
func (issue issuePlan) closed() bool {
	return issue.Status == "done"
}

// documentPlan is one `doc` artifact: its uuid, the owner it hangs under (an issue, or a project
// when Issue is -1), its slug and ref_key, how many versions it holds and whether its latest
// version is one of the large ones.
type documentPlan struct {
	ID       string
	Issue    int
	Project  int
	Slug     string
	RefKey   string
	Versions int
	Primary  bool
	Large    bool
	Tail     int // paragraphs after the two tables
	// Chain is the document this one's text mentions, for the chains main's eight-hop closure
	// statement walked (mainClosureQuery in refs/closure_test.go), or -1.
	Chain int
}

// askPlan is one ask. Exactly one of Issue and Document owns it (asks_one_owner); an anchored ask
// is owned by the document it is anchored in. A block ask belongs to its block document's issue,
// or to the block document itself if it has no issue. Options is how many options it offers.
// Each is a part beside its question (refs.AskParts). An ask with none takes a free-text answer alone.
// Withdrawn marks a resolved ask as one its issue's close withdrew (api's planWithdrawal), whose
// resolution is of kind withdrawn rather than resolved (drawAsk).
type askPlan struct {
	ID        string
	Issue     int
	Document  int
	BlockDoc  int
	BlockID   string
	Anchored  bool
	TableRow  bool
	Options   int
	State     string
	Withdrawn bool
	CreatedAt time.Time
	Follower  string
}

// commentPlan is one comment. Exactly one of Issue and Document owns it; the rest of the fields
// are the arms of graph_edges a comment can carry: a reply to another comment, an answer to an
// ask, a reply naming a block of another comment or a part of the ask it answers, and an anchor
// into a document.
type commentPlan struct {
	ID        string
	Issue     int
	Document  int
	ReplyTo   int
	Ask       int
	RepliesTo int // index of the comment whose first block this one replies to, or -1
	// AskPart is whether this comment replies to the question part of the ask it answers, which
	// only a comment under an ask (Ask >= 0) can do.
	AskPart    bool
	Anchored   bool
	TableRow   bool
	Edited     bool
	Blocks     int
	CreatedAt  time.Time
	MentionTo  int // the mention kind this comment writes, or -1 for none
	MentionNth int
}

// messagePlan is one message of an issue thread: a root, or a reply to a root, and for some a
// reply naming a block of another message.
type messagePlan struct {
	ID         string
	Issue      int
	InReplyTo  int
	RepliesTo  int
	Reindexed  bool
	Blocks     int
	CreatedAt  time.Time
	MentionTo  int
	MentionNth int
}

// componentPlan is one component of a project's architecture snapshot, with its parent and the
// component it depends on.
type componentPlan struct {
	Project int
	ID      string
	Parent  string
	Depends string
}

// chainLength is how many documents one mention chain holds. main's closure statement
// (mainClosureQuery in refs/closure_test.go) followed mentions for eight hops and marked a ninth
// truncated, so a chain of nine documents is exactly a walk of that statement that reaches its
// bound. refs.Closure reads one hop, so it follows no chain past the first document it reaches.
const chainLength = 9

// parentChainCap is the deepest parent chain the seed writes. The spec asks for chains of one to
// five levels, well inside api/issue_parent.go's parentDepthCap of 32.
const parentChainCap = 5

// childCap is the most children an ordinary parent takes, from the spec; the one heavily linked
// issue takes HubLinks instead.
const childCap = 30

// newPlan settles every key, uuid and time of the run.
func newPlan(s sizes) *seedPlan {
	p := &seedPlan{sizes: s, vocabulary: newVocabulary(), random: newRandom(), hub: -1}
	p.planProjects()
	p.planSessions()
	p.planIssues()
	p.planDocuments()
	p.planComponents()
	p.planAsks()
	p.planComments()
	p.planMessages()
	p.buildMentionTargets()
	return p
}

func (p *seedPlan) planProjects() {
	s := p.sizes
	p.projects = make([]projectPlan, s.Projects)
	rest := s.Issues - s.BigProjectIssues
	for index := range p.projects {
		key := fmt.Sprintf("SEED%d", index+1)
		issues := s.BigProjectIssues
		if index > 0 {
			issues = share(index-1, s.Projects-1, rest)
		}
		p.projects[index] = projectPlan{
			Key:     key,
			Name:    p.vocabulary.phrase(p.random, 3) + " project",
			Repo:    fmt.Sprintf("seedorg/%s", fold.ASCII(key)),
			OwnRepo: fmt.Sprintf("seedorg/%s-service", fold.ASCII(key)),
			Issues:  issues,
		}
	}
}

// expertPressPrivateProjects picks two private projects. The seed author owns both; the
// restricted reader is listed on only the first.
func (p *seedPlan) expertPressPrivateProjects() []projectPlan {
	return p.projects[len(p.projects)-2:]
}

func (p *seedPlan) planSessions() {
	p.sessions = make([]string, p.sizes.Sessions)
	for index := range p.sessions {
		p.sessions[index] = fmt.Sprintf("seed-session-%05d", index+1)
	}
}

// issueStatuses is the cycle the seeded issues' statuses are drawn from, one status per issue in
// issue order. It is the Legion lifecycle itself, so the corpus holds work in every status a
// route may be asked about and none it may not: a status outside model.IssueStatuses is one
// PATCH /api/v1/issues/{key} refuses, and a corpus that held it would measure a read over rows
// no deployment can write. The two faults of GET /api/v1/priorities read four of these statuses
// and two others, and a cycle holding one of the four alone leaves the first fault measuring one
// status.
//
// It is named because the priorities step reads its length: a stride over the issues that is a
// multiple of it holds each pass of the relation walk to work of one status (advancesLinks).
var issueStatuses = model.IssueStatuses

// planIssues lays the issues out project by project, each issue after its parent, so one pass
// over the slice writes rows no foreign key refuses. The first issue of the first project is the
// hub: it takes HubLinks children, which overrides childCap for that one issue.
func (p *seedPlan) planIssues() {
	s := p.sizes
	p.issues = make([]issuePlan, 0, s.Issues)
	for projectIndex := range p.projects {
		project := &p.projects[projectIndex]
		project.FirstIssue = len(p.issues)
		// open holds the issues of this project that may still take a child: inside the depth
		// cap and under childCap.
		var open []int
		previousRank := ""
		for number := 1; number <= project.Issues; number++ {
			index := len(p.issues)
			parent, depth := -1, 1
			switch {
			case projectIndex == 0 && number == 1:
				p.hub = index
			case projectIndex == 0 && number <= 1+s.HubLinks:
				parent, depth = p.hub, 2
			case len(open) > 0 && p.random.Float64() >= 0.25:
				parent = open[p.random.IntN(len(open))]
				depth = p.issues[parent].Depth + 1
			}
			previousRank = rank.Between(previousRank, "")
			p.issues = append(p.issues, issuePlan{
				Key:       fmt.Sprintf("%s-%d", project.Key, number),
				Project:   projectIndex,
				Number:    number,
				Parent:    parent,
				Depth:     depth,
				Rank:      previousRank,
				Status:    issueStatuses[index%len(issueStatuses)],
				OwnRepo:   index%20 == 0,
				CreatedAt: timeAt(index, s.Issues),
				Primary:   index,
			})
			if parent >= 0 {
				p.issues[parent].Children++
				if p.issues[parent].Children >= childCap && parent != p.hub {
					open = removeIndex(open, parent)
				}
			}
			if depth > p.issueDepth(p.deepest) {
				p.deepest = index
			}
			if depth < parentChainCap {
				open = append(open, index)
			}
		}
	}
}

func (p *seedPlan) issueDepth(index int) int {
	if index < 0 || index >= len(p.issues) {
		return 0
	}
	return p.issues[index].Depth
}

// removeIndex drops value from values, keeping the order of the rest, so the choice of a parent
// stays a function of the random source alone.
func removeIndex(values []int, value int) []int {
	for at, held := range values {
		if held == value {
			return append(values[:at:at], values[at+1:]...)
		}
	}
	return values
}

// planDocuments gives every issue its primary document and spreads the rest over the issues and
// the projects. The first documents are the ones with 28 versions and the ones whose latest
// version is large, and the first chains of them are the mention chains main's closure statement
// walked.
func (p *seedPlan) planDocuments() {
	s := p.sizes
	p.documents = make([]documentPlan, s.Documents)
	for index := range p.documents {
		document := documentPlan{
			ID:       uuidFor("artifact", index),
			Issue:    -1,
			Versions: s.versions(index),
			Large:    index < s.LargeDocuments,
			Chain:    -1,
		}
		if s.expertPress {
			document.Tail = share(index, s.Documents, s.DocumentBlocks-s.Documents*blocksPerLatestVersion)
		}
		switch {
		case index < len(p.issues):
			document.Issue = index
			document.Project = p.issues[index].Project
			document.Slug = "spec"
			document.Primary = true
		case index%3 == 0:
			document.Project = index % len(p.projects)
			document.Slug = fmt.Sprintf("brief-%d", index)
		default:
			document.Issue = index % len(p.issues)
			document.Project = p.issues[document.Issue].Project
			document.Slug = fmt.Sprintf("notes-%d", index)
		}
		if document.Issue >= 0 {
			document.RefKey = p.issues[document.Issue].Key + "/" + document.Slug
		} else {
			document.RefKey = p.projects[document.Project].Key + "/" + document.Slug
		}
		p.documents[index] = document
	}
	// The chains: document j of a chain mentions document j+1, so main's closure statement walked
	// chainLength-1 hops of artifact-to-artifact mentions from the head and the same number of
	// artifact-to-block ones.
	chains := max(1, len(p.documents)/200)
	for chain := range chains {
		for step := range chainLength - 1 {
			index := chain*chainLength + step
			if index+1 >= len(p.documents) {
				break
			}
			p.documents[index].Chain = index + 1
		}
	}
	p.chainHead = 0
	p.anchored = min(len(p.documents)-1, s.LargeDocuments)
}

func (p *seedPlan) planComponents() {
	// Three is the fewest that gives a project a parent, a child and a dependency, which are
	// three arms of graph_edges; a scale that rounded the components down would empty them.
	perProject := max(3, p.sizes.Components/len(p.projects))
	p.components = make([]componentPlan, 0, perProject*len(p.projects))
	for projectIndex := range p.projects {
		for number := range perProject {
			component := componentPlan{Project: projectIndex, ID: fmt.Sprintf("component-%d", number+1)}
			if number > 0 {
				component.Parent = fmt.Sprintf("component-%d", number/3+1)
			}
			if number > 1 {
				component.Depends = fmt.Sprintf("component-%d", number)
			}
			p.components = append(p.components, component)
		}
	}
}

// planAsks spreads the asks over the issues and the documents. Every tenth is anchored in a
// document, every third of those on a table row, which is the subject the anchor reads measure.
// The options cycle none, one, two and three, so the parts of the asks (refs.AskParts) hold every
// shape a reader of them meets: an ask that is its question alone, one that offers options, and,
// where the cycle of the states falls on answered, one whose answer is a part of its own.
//
// Another tenth are block asks: asks whose row names a paragraph of a document (block_artifact_id,
// block_id), each owned by that document's issue, or by the document where it has none. That
// document is one planDocuments lays out after the issues' primary specs, a project's brief or an
// issue's notes, and never a spec. The decisions step's
// restore (docs.DecisionStep's third phase, whose work graphcensus.ReadRestoreWork reads) writes
// back into its spec every answered ask whose row names its own issue's spec and whose block id
// the spec does not hold as an ask block, and the seed's documents hold no ask block. So an
// answered block ask on its issue's spec would be work the server's step takes up on its ticks,
// writing into a spec the seed wrote, or failing and logging an error on every tick, and /healthz
// would count it in decisions_step_owed.
//
// The states cycle open, answered and resolved over every owner, but an issue the seed writes
// closed (issuePlan.closed) holds no open ask: a close withdraws every open ask of its issue, and
// api's RepairIssueAsks lists a closed issue still holding one, withdraws it on the server's boot,
// and logs the issue when no issue.closed event names its closer, which the seed writes none of.
// So an ask the cycle leaves open on a closed issue is resolved and withdrawn, as its issue's
// close leaves it (api's planWithdrawal). An ask of an open issue or of a document keeps the state
// the cycle gives it, so no open issue holds a withdrawn ask, which RepairIssueAsks would restore.
// planIssues has settled every issue's status by now, so this reads the plan alone.
func (p *seedPlan) planAsks() {
	s := p.sizes
	p.asks = make([]askPlan, s.Asks)
	states := []string{"open", "answered", "resolved"}
	var pickIssue func() int
	if s.expertPress {
		pickIssue = p.expertPressIssuePicker(true)
	}
	briefsAndNotes := len(p.documents) - len(p.issues)
	for index := range p.asks {
		ask := askPlan{
			ID:        uuidFor("ask", index),
			Issue:     -1,
			Document:  -1,
			BlockDoc:  -1,
			Options:   index % 4,
			State:     states[index%len(states)],
			CreatedAt: timeAt(index, s.Asks),
			Follower:  p.sessions[index%len(p.sessions)],
		}
		switch index % 10 {
		case 0:
			ask.Document = p.documentForAnchor(index)
			ask.Anchored = true
			ask.TableRow = index%30 == 0
		case 1:
			ask.Document = index % len(p.documents)
		case 2:
			ask.Issue = index % len(p.issues)
			// Block asks are every tenth ask, so where briefsAndNotes is a multiple of 10, as at
			// the tests' pairScale (0.0025) and at --scale 1, they fall on a tenth of the briefs
			// and notes and take successive paragraphs of each: the 20 block asks of pairScale
			// take 4 paragraphs of each of 5 of its 50, and the 8,000 of --scale 1 take 4 of each
			// of 2,000 of its 20,000. asks_block_id_unique, which holds one ask to a block, holds
			// all the same: two block asks on one document differ in index by a multiple of
			// briefsAndNotes, so their quotients by it differ, and newSizes makes the asks fewer
			// than paragraphsPerVersion times the briefs and notes at every scale (four times at
			// --scale 1), so every quotient is below paragraphsPerVersion and the two take
			// different paragraphs among the paragraphsPerVersion paragraphs b2 to b18. A block
			// ask belongs to its document's owner. A scale small enough to round the documents
			// down to one for each issue (newSizes) leaves none, and there a block ask is an ask
			// of its issue with no block.
			if briefsAndNotes > 0 {
				ask.BlockDoc = len(p.issues) + index%briefsAndNotes
				ask.BlockID = fmt.Sprintf("b%d", 2+(index/briefsAndNotes)%paragraphsPerVersion)
				ask.Issue = p.documents[ask.BlockDoc].Issue
				if ask.Issue < 0 {
					ask.Document = ask.BlockDoc
				}
			}
		default:
			switch {
			case !s.expertPress:
				ask.Issue = index % len(p.issues)
			case ask.State == "open" && len(p.hotAskThreads) < len(expertPressThreadRoots):
				// Reserve standalone questions that the write trace can answer.
				ask.Issue = p.hub
				p.hotAskThreads = append(p.hotAskThreads, index)
			default:
				ask.Issue = pickIssue()
			}
		}
		if ask.Issue >= 0 && ask.State == "open" && p.issues[ask.Issue].closed() {
			ask.State, ask.Withdrawn = "resolved", true
		}
		p.asks[index] = ask
	}
}

// documentForAnchor is the document an anchored ask or comment hangs in. Every anchor of the
// first few falls on p.anchored, so one named document carries anchored comments, an anchored
// ask and a table-row anchor: the subject the anchor reads are measured on.
func (p *seedPlan) documentForAnchor(index int) int {
	if index%7 == 0 {
		return p.anchored
	}
	return index % len(p.documents)
}

// These weights are synthetic. The hub, roughly 1% busy, 9% active and 90% ordinary issues
// get decreasing shares of independently placed asks and comments. Document ownership and
// inherited replies are outside this draw.
func (p *seedPlan) expertPressIssuePicker(asks bool) func() int {
	cumulative := make([]int, len(p.issues))
	total := 0
	for index := range p.issues {
		weight := 1
		switch {
		case index == p.hub:
			weight = 320
		case index%100 == 0:
			weight = 40
		case index%10 == 0:
			weight = 8
		case asks && index%2 != 0:
			weight = 0
		}
		total += weight
		cumulative[index] = total
	}
	return func() int {
		draw := p.random.IntN(total)
		index, _ := slices.BinarySearch(cumulative, draw+1)
		return index
	}
}

// Each root has one reply. At scale 1 these single-ask threads have at least 512, 256 and
// 128 comments; the small fixture keeps a few roots so it also exercises threaded reads.
var expertPressThreadRoots = [...]int{256, 128, 64}

// planComments spreads the comments over the issues and the documents, and gives each tenth of
// them one of the arms graph_edges reads a comment through: a reply, an answer to an ask, a reply
// naming a block of another comment, and an anchor. Every other reply under an ask also names
// the part of that ask it answers, which is the arm the view tells from a reply to a comment's
// block by the `ask/` its node id starts with.
func (p *seedPlan) planComments() {
	s := p.sizes
	p.comments = make([]commentPlan, s.Comments)
	mentioned := 0
	var pickIssue func() int
	if s.expertPress {
		pickIssue = p.expertPressIssuePicker(false)
	}
	hotThread, hotRoots, readyAsks := 0, 0, 0
	for index := range p.comments {
		comment := commentPlan{
			ID:        uuidFor("comment", index),
			Issue:     -1,
			Document:  -1,
			ReplyTo:   -1,
			Ask:       -1,
			RepliesTo: -1,
			Blocks:    2 + index%3,
			CreatedAt: timeAt(index, s.Comments),
			MentionTo: -1,
			// Every fiftieth comment was edited, so its first indexing is of the body it held
			// before the edit and its second of the body the row holds: the blocks the edit
			// dropped keep their rows with a null position, which is the state the view's
			// `position is not null` filters are written for.
			Edited: index%50 == 49,
		}
		switch index % 10 {
		case 0, 1:
			comment.Document = p.documentForAnchor(index)
			comment.Anchored = true
			comment.TableRow = index%30 == 1
		case 2:
			comment.Document = index % len(p.documents)
		case 3:
			parent := p.comments[index-1]
			comment.Issue, comment.Document, comment.Ask = parent.Issue, parent.Document, parent.Ask
			comment.ReplyTo = index - 1
		case 4:
			comment.Ask = index % len(p.asks)
			if s.expertPress {
				for readyAsks < len(p.asks) && !p.asks[readyAsks].CreatedAt.After(comment.CreatedAt) {
					readyAsks++
				}
				if hotThread < len(p.hotAskThreads) && p.hotAskThreads[hotThread] < readyAsks {
					comment.Ask = p.hotAskThreads[hotThread]
					hotRoots++
					if hotRoots == max(8, scaled(expertPressThreadRoots[hotThread], s.Scale)) {
						hotThread++
						hotRoots = 0
					}
				} else {
					comment.Ask = p.random.IntN(readyAsks)
				}
			}
			ask := p.asks[comment.Ask]
			comment.Issue, comment.Document = ask.Issue, ask.Document
			comment.AskPart = index%20 == 4
		case 5:
			parent := p.comments[index-1]
			comment.Issue, comment.Document, comment.Ask = parent.Issue, parent.Document, parent.Ask
			comment.RepliesTo = index - 1
			if s.expertPress && index%20 == 5 {
				comment.ReplyTo, comment.RepliesTo = index-1, -1
			}
		default:
			comment.Issue = index % len(p.issues)
			if s.expertPress {
				comment.Issue = pickIssue()
			}
		}
		if want := share(index, s.Comments, s.CommentMentions); want > 0 {
			comment.MentionTo = mentioned % len(mentionKinds)
			comment.MentionNth = mentioned
			mentioned++
		}
		p.comments[index] = comment
	}
}

// planMessages lays the issue threads out: a third of the messages are roots and the rest reply
// to the root before them.
func (p *seedPlan) planMessages() {
	s := p.sizes
	p.messages = make([]messagePlan, s.Messages)
	root := -1
	mentioned := 0
	for index := range p.messages {
		message := messagePlan{
			ID:        uuidFor("message", index),
			Issue:     index % len(p.issues),
			InReplyTo: -1,
			RepliesTo: -1,
			Blocks:    2 + index%2,
			CreatedAt: timeAt(index, s.Messages),
			MentionTo: -1,
			// Every fiftieth message is indexed twice, the first time from a body one block
			// longer: a reindex under a parser that reads the same text as fewer blocks, which
			// is what leaves a message block with a null position, the state the view's
			// `position is not null` filter on message_blocks is written for.
			Reindexed: index%50 == 49,
		}
		if index%3 == 0 || root < 0 {
			root = index
		} else {
			message.InReplyTo = root
			message.Issue = p.messages[root].Issue
			if index%9 == 2 {
				message.RepliesTo = root
			}
		}
		if want := share(index, s.Messages, s.MessageMentions); want > 0 {
			message.MentionTo = mentioned % len(mentionKinds)
			message.MentionNth = mentioned
			mentioned++
		}
		p.messages[index] = message
	}
}
