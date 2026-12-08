package mergewindow

import (
	"slices"
	"strings"
	"testing"
)

// plannedRank is the known rank of an issue of project at priority p and board rank board.
func plannedRank(p int, project, board string) DeliveryRank {
	return DeliveryRank{Known: true, HasIssue: true, IssueKey: project + "-1", Project: project, Priority: &p, BoardRank: board}
}

// The post plan alone (planPosts), in the one order creates are made in (installationOrder, here of
// one repository), with no GitHub and no database: planPosts compares each head's verdict with the
// one posted there and answers the creates and the patches, and installationOrder orders the
// creates. Failures come first; within each, a merge group's commit, then the higher delivery rank,
// a rank not read last, and two projects at one priority by board rank; the head breaks a tie. A
// head whose verdict is posted already gets nothing, a head whose publication was not observed gets
// no new success, and a queue stay patches its published run's summary or, with none published,
// withholds one. The patches keep the order of the verdicts: patch orders them across repositories.
// The heads are named so their own order is not the plan's.
// Negative control: ordering the successes by head, as they arrive from Evaluate, puts a-p3
// before c-p0, and the test fails.
func TestEvaluatorPlansThePostOrder(t *testing.T) {
	t.Parallel()
	verdict := func(head, conclusion string, rank DeliveryRank) HeadVerdict {
		return HeadVerdict{Head: head, Conclusion: conclusion, Title: conclusion + " of " + head, Summary: "the lines of " + head, Rank: rank}
	}
	posted := func(v HeadVerdict, summary string) verdictRow {
		return verdictRow{id: 7, conclusion: v.Conclusion, title: v.Title, summary: summarySHA(summary), confirmed: true}
	}
	group := mergeGroupVerdict("b-group")
	verdicts := []HeadVerdict{
		verdict("a-p3", "success", plannedRank(3, "ACME", "A")),
		group,
		verdict("c-p0", "success", plannedRank(0, "ACME", "Z")),
		verdict("d-held", "failure", plannedRank(2, "ACME", "A")),
		verdict("e-unread", "failure", DeliveryRank{Unread: "the Dispatch issue of #5"}),
		verdict("f-p1-patch", "success", plannedRank(1, "ACME", "A")),
		verdict("g-p1", "success", plannedRank(1, "OTHER", "A")),
		verdict("h-p1", "success", plannedRank(1, "ACME", "B")),
		verdict("i-unobserved", "success", plannedRank(0, "ACME", "A")),
		verdict("j-stay", "success", plannedRank(0, "ACME", "A")),
		verdict("k-stay-unposted", "success", plannedRank(0, "ACME", "A")),
		verdict("l-posted", "success", plannedRank(0, "ACME", "A")),
		verdict("m-failure-patch", "failure", plannedRank(3, "ACME", "A")),
	}
	at := func(head string) HeadVerdict {
		k := slices.IndexFunc(verdicts, func(v HeadVerdict) bool { return v.Head == head })
		if k < 0 {
			t.Fatalf("no verdict at %s", head)
		}
		return verdicts[k]
	}
	rows := map[string]verdictRow{
		"f-p1-patch":      posted(at("f-p1-patch"), "an older summary"),
		"j-stay":          posted(at("j-stay"), "an older summary"),
		"l-posted":        posted(at("l-posted"), at("l-posted").Summary),
		"m-failure-patch": posted(at("m-failure-patch"), "an older summary"),
	}
	unread := map[string]bool{"i-unobserved": true}
	stays := map[string][]int{"j-stay": {10}, "k-stay-unposted": {11}}

	creates, patches, kept, withheld := planPosts(verdicts, rows, unread, stays)
	var got []string
	for _, p := range installationOrder([]*publication{{member: &member{repo: "o/r"}, creates: creates}}) {
		got = append(got, "create "+p.create.verdict.Conclusion+" "+p.create.verdict.Head)
	}
	want := []string{
		"create failure d-held",
		"create failure e-unread",
		"create success b-group",
		"create success c-p0",
		"create success g-p1",
		"create success h-p1",
		"create success a-p3",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("the creates are\n  %s\nwant\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
	var gotPatches []string
	for _, p := range patches {
		gotPatches = append(gotPatches, p.verdict.Conclusion+" "+p.verdict.Head)
	}
	if wantPatches := []string{"success f-p1-patch", "success j-stay", "failure m-failure-patch"}; !slices.Equal(gotPatches, wantPatches) {
		t.Fatalf("the patches are %q, want %q", gotPatches, wantPatches)
	}
	if kept != 1 || withheld != 1 {
		t.Fatalf("the plan kept %d heads' runs and withheld %d, want one of each", kept, withheld)
	}
	stay := patches[slices.IndexFunc(patches, func(p change) bool { return p.verdict.Head == "j-stay" })]
	if stay.verdict.Title != rows["j-stay"].title || stay.summary != summarySHA(stay.verdict.Summary) || stay.verdict.Summary != queueStaySummary(at("j-stay"), []int{10}) {
		t.Fatalf("the queue stay's patch = %+v, want the published title and a summary that says why the run stays", stay)
	}
}

// The repositories of one installation share its bounds, so publish makes their creates in one
// order (installationOrder), with no GitHub and no database: comparePosts' order across both, the
// repository's name breaking a tie before the head. o/r is the pass's first repository and o/q its
// second. Every failure of either comes before a success of either, a merge group's commit before
// a pull request's head, a group at a smaller positive queue position before one at a larger
// (o/r's z-front-group at 1 before either g-group at 2, though its head sorts last), and among
// pull requests' heads the higher delivery rank first whichever repository it is of; two posts of
// one rank in the two repositories go by the repository, though o/q's head sorts after o/r's, and
// so do the two repositories' merge groups at one head and position. A patch is no create of this
// order. Its rows hold the group order alone, with the queue and the publications read forward and
// reversed: a smaller position whatever the repository and head, a group's smallest positive
// position, placed groups before unplaced ones, and equal or no positions by repository then head.
// Negative control: making each repository's plan in turn puts o/r's successes before o/q's
// failures, and the test fails.
func TestEvaluatorPlansThePostOrderOfAnInstallation(t *testing.T) {
	t.Parallel()
	verdict := func(head, conclusion string, rank DeliveryRank) HeadVerdict {
		return HeadVerdict{Head: head, Conclusion: conclusion, Title: conclusion + " of " + head, Summary: "the lines of " + head, Rank: rank}
	}
	planOf := func(repo string, rows map[string]verdictRow, verdicts ...HeadVerdict) *publication {
		creates, _, _, _ := planPosts(verdicts, rows, nil, nil)
		return &publication{member: &member{repo: repo}, creates: creates}
	}
	patched := verdict("b-p0-patch", "success", plannedRank(0, "ACME", "A"))
	first := planOf("o/r", map[string]verdictRow{
		patched.Head: {id: 7, conclusion: patched.Conclusion, title: patched.Title, summary: summarySHA("an older summary"), confirmed: true},
	},
		verdict("a-p3", "success", plannedRank(3, "ACME", "A")),
		patched,
		verdict("c-p2", "success", plannedRank(2, "ACME", "M")),
		mergeGroupVerdict("g-group"),
		mergeGroupVerdict("z-front-group"),
	)
	second := planOf("o/q", nil,
		verdict("d-p2", "success", plannedRank(2, "ACME", "M")),
		verdict("e-p1", "success", plannedRank(1, "ACME", "A")),
		mergeGroupVerdict("g-group"),
		verdict("h-held", "failure", plannedRank(3, "ACME", "A")),
		verdict("i-unread", "failure", DeliveryRank{Unread: "the Dispatch issue of #9"}),
	)
	first.snapshot.Queue = []QueueEntry{{Group: "g-group", Position: 2}, {Group: "z-front-group", Position: 1}}
	second.snapshot.Queue = []QueueEntry{{Group: "g-group", Position: 2}}

	var got []string
	for _, p := range installationOrder([]*publication{first, second}) {
		got = append(got, "create "+p.create.verdict.Conclusion+" "+p.publication.repo+" "+p.create.verdict.Head)
	}
	want := []string{
		"create failure o/q h-held",
		"create failure o/q i-unread",
		"create success o/r z-front-group",
		"create success o/q g-group",
		"create success o/r g-group",
		"create success o/q e-p1",
		"create success o/q d-p2",
		"create success o/r c-p2",
		"create success o/r a-p3",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("the installation's order is\n  %s\nwant\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}

	type group struct {
		repo, head string
		positions  []int
	}
	for _, row := range []struct {
		name   string
		groups []group
		want   []string
	}{
		{
			name:   "queue_position_defeats_head_and_repository_order",
			groups: []group{{"o/a", "a-back", []int{2}}, {"o/z", "z-front", []int{1}}},
			want:   []string{"o/z z-front", "o/a a-back"},
		},
		{
			name:   "smallest_positive_position",
			groups: []group{{"o/r", "z-front", []int{9, 0, -1, 1}}, {"o/q", "a-back", []int{2}}},
			want:   []string{"o/r z-front", "o/q a-back"},
		},
		{
			name:   "placed_before_unplaced",
			groups: []group{{"o/a", "a-unplaced", []int{0, -1}}, {"o/z", "z-placed", []int{7}}},
			want:   []string{"o/z z-placed", "o/a a-unplaced"},
		},
		{
			name:   "equal_positions_use_repository_then_head",
			groups: []group{{"o/z", "a", []int{3}}, {"o/a", "z", []int{3}}, {"o/a", "a", []int{3}}},
			want:   []string{"o/a a", "o/a z", "o/z a"},
		},
		{
			name:   "unplaced_use_repository_then_head",
			groups: []group{{"o/z", "a", nil}, {"o/a", "z", []int{0}}, {"o/a", "a", nil}},
			want:   []string{"o/a a", "o/a z", "o/z a"},
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			for _, input := range []string{"forward_input", "reversed_input"} {
				t.Run(input, func(t *testing.T) {
					var pubs []*publication
					for _, g := range row.groups {
						p := planOf(g.repo, nil, mergeGroupVerdict(g.head))
						// An unrelated entry's smaller position never places this group.
						p.snapshot.Queue = []QueueEntry{{Group: "another-group", Position: 1}}
						for _, position := range g.positions {
							p.snapshot.Queue = append(p.snapshot.Queue, QueueEntry{Group: g.head, Position: position})
						}
						if input == "reversed_input" {
							slices.Reverse(p.snapshot.Queue)
						}
						pubs = append(pubs, p)
					}
					if input == "reversed_input" {
						slices.Reverse(pubs)
					}
					var got []string
					for _, post := range installationOrder(pubs) {
						got = append(got, post.publication.repo+" "+post.create.verdict.Head)
					}
					if !slices.Equal(got, row.want) {
						t.Fatalf("the groups posted in order %q, want %q", got, row.want)
					}
				})
			}
		})
	}
}

// postOrder keeps every order CompareRank gives, and orders the pairs CompareRank leaves equal,
// so a sort by it is total: a read rank before one not read, and two projects at one priority by
// board rank and then project. Each pair is compared both ways.
func TestEvaluatorPostOrderKeepsCompareRank(t *testing.T) {
	t.Parallel()
	noIssue := DeliveryRank{Known: true}
	unread := DeliveryRank{Unread: "the Dispatch issue of #1"}
	for _, row := range []struct {
		name  string
		a, b  DeliveryRank
		order int
	}{
		{"P0 before P1", plannedRank(0, "ACME", "Z"), plannedRank(1, "ACME", "A"), -1},
		{"a board rank before a later one of one project", plannedRank(1, "ACME", "A"), plannedRank(1, "ACME", "B"), -1},
		{"two projects at one priority by board rank", plannedRank(1, "OTHER", "A"), plannedRank(1, "ACME", "B"), -1},
		{"two projects at one priority and board rank by project", plannedRank(1, "ACME", "A"), plannedRank(1, "OTHER", "A"), -1},
		{"an issue before none", plannedRank(3, "ACME", "Z"), noIssue, -1},
		{"a rank read before one not read", noIssue, unread, -1},
		{"two not read alike", unread, DeliveryRank{Unread: "the Dispatch issue of #2"}, 0},
		{"one issue's two pull requests alike", plannedRank(2, "ACME", "M"), plannedRank(2, "ACME", "M"), 0},
	} {
		t.Run(row.name, func(t *testing.T) {
			if got, back := postOrder(row.a, row.b), postOrder(row.b, row.a); got != row.order || back != -row.order {
				t.Fatalf("postOrder = %d one way and %d the other, want %d and %d", got, back, row.order, -row.order)
			}
			if !row.a.Known || !row.b.Known {
				return
			}
			switch CompareRank(row.a, row.b) {
			case Above:
				if row.order != -1 {
					t.Fatal("postOrder puts after a rank CompareRank puts above")
				}
			case Below:
				if row.order != 1 {
					t.Fatal("postOrder puts before a rank CompareRank puts below")
				}
			}
		})
	}
}
