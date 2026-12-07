package deliveryrank

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestParseSetting(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  Setting
	}{
		{"priority_first", PriorityFirst},
		{"board_rank_alone", BoardRankAlone},
		{"", ""},
		{"PriorityFirst", ""},
	} {
		t.Run(tc.input, func(t *testing.T) {
			got, err := ParseSetting(tc.input)
			if got != tc.want || (err != nil) != (tc.want == "") {
				t.Fatalf("ParseSetting(%q) = %q, %v, want %q", tc.input, got, err, tc.want)
			}
		})
	}
}

func TestCompare(t *testing.T) {
	for _, tc := range []struct {
		name string
		a, b Base
		want Order
	}{
		{"priority before board", Base{"CORE-1", "CORE", PriorityFirst, new(0), "z"}, Base{"CORE-2", "CORE", PriorityFirst, new(1), "a"}, Higher},
		{"board breaks equal priority", Base{"CORE-1", "CORE", PriorityFirst, new(2), "A"}, Base{"CORE-2", "CORE", PriorityFirst, new(2), "a"}, Higher},
		{"none below priority", Base{"CORE-1", "CORE", PriorityFirst, nil, "a"}, Base{"CORE-2", "CORE", PriorityFirst, new(3), "z"}, Below},
		{"board alone ignores priority", Base{"CORE-1", "CORE", BoardRankAlone, nil, "a"}, Base{"CORE-2", "CORE", BoardRankAlone, new(0), "z"}, Higher},
		{"same issue", Base{"CORE-1", "CORE", PriorityFirst, new(0), "a"}, Base{"CORE-1", "CORE", PriorityFirst, new(1), "z"}, Same},
		{"same rank", Base{"CORE-1", "CORE", PriorityFirst, nil, "a"}, Base{"CORE-2", "CORE", PriorityFirst, nil, "a"}, Same},
		{"cross-project higher priority", Base{"CORE-1", "CORE", PriorityFirst, new(0), "z"}, Base{"OTHER-1", "OTHER", PriorityFirst, new(2), "a"}, Higher},
		{"cross-project equal priority", Base{"CORE-1", "CORE", PriorityFirst, new(2), "z"}, Base{"OTHER-1", "OTHER", PriorityFirst, new(2), "a"}, None},
		{"cross-project priority above none", Base{"CORE-1", "CORE", PriorityFirst, new(3), "z"}, Base{"OTHER-1", "OTHER", PriorityFirst, nil, "a"}, Higher},
		{"cross-project both without priority", Base{"CORE-1", "CORE", PriorityFirst, nil, "z"}, Base{"OTHER-1", "OTHER", PriorityFirst, nil, "a"}, None},
		{"cross-project board alone", Base{"CORE-1", "CORE", BoardRankAlone, new(0), "a"}, Base{"OTHER-1", "OTHER", PriorityFirst, new(3), "z"}, None},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Compare(tc.a, tc.b); got != tc.want {
				t.Fatalf("Compare(a, b) = %v, want %v", got, tc.want)
			}
			want := tc.want
			if want == Higher || want == Below {
				want = -want
			}
			if got := Compare(tc.b, tc.a); got != want {
				t.Fatalf("Compare(b, a) = %v, want %v", got, want)
			}
		})
	}
}

func TestNormalizeAndAbove(t *testing.T) {
	c := Base{"CORE-1", "CORE", PriorityFirst, new(3), "a"}
	b := Base{"CORE-2", "CORE", PriorityFirst, new(2), "b"}
	d := Base{"CORE-3", "CORE", PriorityFirst, new(1), "c"}
	incomparable := Base{"OTHER-1", "OTHER", BoardRankAlone, new(0), "z"}
	t.Run("transitive inheritance and duplicates", func(t *testing.T) {
		fromB := Normalize([]Base{b, d})
		if got := Normalize(append([]Base{c}, fromB...)); !slices.Equal(got, Effective{d}) {
			t.Fatalf("C inherits D through B, got %v", got)
		}
		want := Effective{d, incomparable}
		if got := Normalize([]Base{c, b, d, d, incomparable}); !slices.Equal(got, want) {
			t.Fatalf("Normalize = %v, want %v", got, want)
		}
	})
	t.Run("one rank must outrank every member", func(t *testing.T) {
		if !Above(Effective{d, incomparable}, Effective{b}) {
			t.Fatal("D should outrank B even with an incomparable rank alongside D")
		}
		if Above(Effective{d}, Effective{b, incomparable}) || Above(Effective{b, incomparable}, Effective{d}) {
			t.Fatal("neither set ranks above the other")
		}
		betterOther := Base{"OTHER-2", "OTHER", BoardRankAlone, nil, "a"}
		if Above(Effective{d, betterOther}, Effective{b, incomparable}) {
			t.Fatal("two witnesses outranking one member each do not establish Above")
		}
	})
}

func TestBandOf(t *testing.T) {
	own := Base{"CORE-1", "CORE", PriorityFirst, new(3), "a"}
	for _, tc := range []struct {
		name    string
		setting Setting
		lender  Base
		want    Band
	}{
		{"foreign priority raises band", PriorityFirst, Base{"OTHER-1", "OTHER", PriorityFirst, new(1), "a"}, P1},
		{"board-only lender does not raise band", PriorityFirst, Base{"OTHER-1", "OTHER", BoardRankAlone, new(1), "a"}, P3},
		{"board rank alone has one band", BoardRankAlone, Base{"OTHER-1", "OTHER", PriorityFirst, new(1), "a"}, All},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := own
			base.Setting = tc.setting
			if got := BandOf(tc.setting, Normalize([]Base{base, tc.lender})); got != tc.want {
				t.Fatalf("BandOf = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestStartOrderExactSubset(t *testing.T) {
	x := Base{"CORE-1", "CORE", PriorityFirst, new(2), "z"}
	y := Base{"CORE-2", "CORE", PriorityFirst, new(2), "a"}
	z := Base{"CORE-3", "CORE", PriorityFirst, new(2), "m"}
	xRank := Normalize([]Base{x, {"CORE-4", "CORE", PriorityFirst, new(2), "A"}})
	zRank := Normalize([]Base{z, {"BOARD-1", "BOARD", BoardRankAlone, nil, "a"}})
	xc, yc, zc := Candidate{x, xRank}, Candidate{y, Effective{y}}, Candidate{z, zRank}
	for _, tc := range []struct {
		name string
		set  []Candidate
		want []string
	}{
		{"full set", []Candidate{xc, yc, zc}, []string{z.Issue, x.Issue, y.Issue}},
		// Negative control: ordering the whole project once and filtering it to {Y,Z} gives Z,Y.
		{"without X", []Candidate{zc, yc}, []string{y.Issue, z.Issue}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := StartOrder(tc.set); !slices.Equal(got, tc.want) {
				t.Fatalf("StartOrder = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestStartOrderKeyTieBreak(t *testing.T) {
	t.Run("numeric suffix within same prefix", func(t *testing.T) {
		var candidates []Candidate
		for _, key := range []string{"CORE-100", "CORE-11", "CORE-2"} {
			base := Base{key, "CORE", BoardRankAlone, nil, "a"}
			candidates = append(candidates, Candidate{base, Effective{base}})
		}
		want := []string{"CORE-2", "CORE-11", "CORE-100"}
		if got := StartOrder(candidates); !slices.Equal(got, want) {
			t.Fatalf("StartOrder = %v, want %v", got, want)
		}
	})
	t.Run("whole key across prefixes", func(t *testing.T) {
		if !issueKeyLess("AA-10", "AB-1") || issueKeyLess("AB-1", "AA-10") {
			t.Fatal("AA-10 must sort before AB-1 in byte order")
		}
	})
}

// buildTestLoaded gives each base an effective rank of its own alone.
func buildTestLoaded(setting Setting, bases ...Base) Loaded {
	data := Loaded{Setting: setting, candidates: map[string]Candidate{}, readSet: ReadSet{
		Issues: map[string]int64{"CORE-1": 11}, Projects: map[string]int64{"CORE": 1},
	}, hiddenInputs: true}
	for _, base := range bases {
		data.candidates[base.Issue] = Candidate{base, Effective{base}}
	}
	return data
}

func coreBases(setting Setting) []Base {
	return []Base{
		{"CORE-1", "CORE", setting, new(1), "a"},
		{"CORE-2", "CORE", setting, new(1), "e"},
		{"CORE-3", "CORE", setting, new(1), "b"},
		{"CORE-4", "CORE", setting, new(0), "c"},
		{"CORE-5", "CORE", setting, new(1), "d"},
		{"CORE-6", "CORE", setting, new(3), "f"},
		{"CORE-7", "CORE", setting, nil, "g"},
	}
}

var (
	coreReturned = []string{"CORE-3", "CORE-6", "CORE-1"}
	coreStarting = []string{"CORE-2", "CORE-7", "CORE-5", "CORE-4"}
)

func TestBuildAnswer(t *testing.T) {
	// CORE-6 and CORE-4 hold slots, so every other line key waits for one.
	waiting := []string{"CORE-1", "CORE-2", "CORE-3", "CORE-5", "CORE-7"}
	for _, tc := range []struct {
		setting Setting
		want    []BandEntries
		holders []Holder
	}{
		{PriorityFirst, []BandEntries{
			{P0, []string{}, []string{"CORE-4"}},
			{P1, []string{"CORE-3", "CORE-1"}, []string{"CORE-5", "CORE-2"}},
			{P3, []string{"CORE-6"}, []string{}},
			{Unprioritized, []string{}, []string{"CORE-7"}},
		}, []Holder{{Issue: "CORE-6", BelowFirst: true}, {Issue: "CORE-4", BelowFirst: false}}},
		{BoardRankAlone, []BandEntries{
			{All, []string{"CORE-3", "CORE-6", "CORE-1"}, []string{"CORE-4", "CORE-5", "CORE-2", "CORE-7"}},
		}, []Holder{{Issue: "CORE-6", BelowFirst: true}, {Issue: "CORE-4", BelowFirst: true}}},
	} {
		t.Run(string(tc.setting), func(t *testing.T) {
			data := buildTestLoaded(tc.setting, coreBases(tc.setting)...)
			got := BuildAnswer("CORE", coreReturned, coreStarting, []string{"CORE-6", "CORE-4"}, waiting, data)
			want := Answer{Project: "CORE", Setting: tc.setting, Bands: tc.want, First: "CORE-3", Holders: tc.holders, ReadSet: data.readSet, HiddenInputs: true}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("BuildAnswer = %+v, want %+v", got, want)
			}
		})
	}
	t.Run("empty input has no bands or holders", func(t *testing.T) {
		if got := BuildAnswer("CORE", nil, nil, nil, nil, Loaded{Setting: BoardRankAlone}); got.Bands == nil || len(got.Bands) != 0 || got.Holders == nil || len(got.Holders) != 0 || got.First != "" {
			t.Fatalf("BuildAnswer = %+v, want empty slices of bands and holders and no first", got)
		}
	})
}

// TestBuildAnswerFirst reads first band by band: a band's returned keys in the order sent, then
// its starting keys in the decision's order.
func TestBuildAnswerFirst(t *testing.T) {
	for _, tc := range []struct {
		name    string
		setting Setting
		waiting []string
		want    string
	}{
		{"returned keep the order sent", PriorityFirst, []string{"CORE-1", "CORE-3"}, "CORE-3"},
		{"returned keep the order sent in one band", BoardRankAlone, []string{"CORE-1", "CORE-3"}, "CORE-3"},
		{"returned before a higher starting key", BoardRankAlone, []string{"CORE-4", "CORE-6"}, "CORE-6"},
		{"an earlier band before a returned key", PriorityFirst, []string{"CORE-4", "CORE-6"}, "CORE-4"},
		{"starting keys in the decision's order", PriorityFirst, []string{"CORE-2", "CORE-5"}, "CORE-5"},
		{"starting keys in the decision's order in one band", BoardRankAlone, []string{"CORE-7", "CORE-2"}, "CORE-2"},
		{"a waiting key in a later band", PriorityFirst, []string{"CORE-7"}, "CORE-7"},
		{"no waiting key", PriorityFirst, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			holding := []string{"CORE-6", "CORE-4"}
			got := BuildAnswer("CORE", coreReturned, coreStarting, holding, tc.waiting, buildTestLoaded(tc.setting, coreBases(tc.setting)...))
			if got.First != tc.want {
				t.Fatalf("first = %q, want %q", got.First, tc.want)
			}
			if tc.want == "" && !reflect.DeepEqual(got.Holders, []Holder{{Issue: "CORE-6"}, {Issue: "CORE-4"}}) {
				t.Fatalf("holders = %+v, want none below a first that does not exist", got.Holders)
			}
		})
	}
}

// TestBuildAnswerBelowFirst compares first with each holder's effective rank. H is a start
// prerequisite of the P0 issue Z, which ranks above W at board place 30, so W is not above H,
// though H's own rank is P2 at place 60. G has no link. X inherits a rank that has no order
// against W.
func TestBuildAnswerBelowFirst(t *testing.T) {
	for _, setting := range []Setting{PriorityFirst, BoardRankAlone} {
		t.Run(string(setting), func(t *testing.T) {
			z := Base{"CORE-1", "CORE", setting, new(0), "30"}
			w := Base{"CORE-2", "CORE", setting, new(1), "50"}
			h := Base{"CORE-3", "CORE", setting, new(2), "60"}
			g := Base{"CORE-4", "CORE", setting, new(2), "90"}
			x := Base{"CORE-5", "CORE", setting, new(3), "99"}
			data := buildTestLoaded(setting, z, w, g)
			data.candidates[h.Issue] = Candidate{h, Normalize([]Base{h, z})}
			data.candidates[x.Issue] = Candidate{x, Normalize([]Base{x, {"OTHER-1", "OTHER", BoardRankAlone, nil, "a"}})}
			starting, holding := []string{z.Issue, w.Issue}, []string{h.Issue, g.Issue, x.Issue}

			got := BuildAnswer("CORE", nil, starting, holding, []string{w.Issue}, data)
			want := []Holder{{Issue: h.Issue}, {Issue: g.Issue, BelowFirst: true}, {Issue: x.Issue}}
			if got.First != w.Issue || !reflect.DeepEqual(got.Holders, want) {
				t.Fatalf("first %q, holders %+v; want first %s and only G below it: %+v", got.First, got.Holders, w.Issue, want)
			}
			got = BuildAnswer("CORE", nil, starting, holding, nil, data)
			want = []Holder{{Issue: h.Issue}, {Issue: g.Issue}, {Issue: x.Issue}}
			if got.First != "" || !reflect.DeepEqual(got.Holders, want) {
				t.Fatalf("with no waiting key: first %q, holders %+v; want no first and no holder below it", got.First, got.Holders)
			}
		})
	}
}

// TestAnswerHolders proves that the holders' part grows with the holders alone: each entry is
// its key and below_first, so more line keys leave it as it was.
func TestAnswerHolders(t *testing.T) {
	data := buildTestLoaded(BoardRankAlone)
	add := func(key, board string) {
		base := Base{key, "CORE", BoardRankAlone, nil, board}
		data.candidates[key] = Candidate{base, Effective{base}}
	}
	holding := []string{"CORE-901", "CORE-902", "CORE-903"}
	add(holding[0], "a000")
	add(holding[1], "y1")
	add(holding[2], "y2")
	var returned, starting, waiting []string
	line := func(from, to int) {
		for n := from; n <= to; n++ {
			key := fmt.Sprintf("CORE-%d", n)
			add(key, fmt.Sprintf("a%03d", n))
			if n <= 10 {
				returned = append(returned, key)
			} else {
				starting = append(starting, key)
			}
		}
	}
	line(1, 50)
	for n := 31; n <= 50; n++ {
		waiting = append(waiting, fmt.Sprintf("CORE-%d", n))
	}
	want := []Holder{{Issue: holding[0]}, {Issue: holding[1], BelowFirst: true}, {Issue: holding[2], BelowFirst: true}}
	answer := BuildAnswer("CORE", returned, starting, holding, waiting, data)
	if answer.First != "CORE-31" || !reflect.DeepEqual(answer.Holders, want) {
		t.Fatalf("first %q, holders %+v; want first CORE-31 and holders %+v", answer.First, answer.Holders, want)
	}
	part, err := json.Marshal(answer.Holders)
	if err != nil {
		t.Fatal(err)
	}
	var entries []map[string]any
	if err := json.Unmarshal(part, &entries); err != nil {
		t.Fatal(err)
	}
	for i, entry := range entries {
		_, named := entry["issue"].(string)
		_, below := entry["below_first"].(bool)
		if len(entry) != 2 || !named || !below {
			t.Fatalf("holder entry %d = %v, want exactly its issue and below_first", i, entry)
		}
	}
	for _, key := range slices.Concat(returned, starting) {
		if strings.Contains(string(part), `"`+key+`"`) {
			t.Fatalf("the holders' part names line key %s: %s", key, part)
		}
	}

	line(51, 100)
	more := BuildAnswer("CORE", returned, starting, holding, waiting, data)
	again, err := json.Marshal(more.Holders)
	if err != nil {
		t.Fatal(err)
	}
	if more.First != answer.First || !reflect.DeepEqual(more.Holders, answer.Holders) || len(again) != len(part) {
		t.Fatalf("with 50 more line keys: first %q, holders %s (%d bytes); want %q, %s (%d bytes)",
			more.First, again, len(again), answer.First, part, len(part))
	}
}
