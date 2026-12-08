package reviewer

import (
	"errors"
	"math"
	"net/http"
	"reflect"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/sjawhar/envoy/agentloop"
	"github.com/sjawhar/envoy/internal/dispatch/modelpace"
	"github.com/sjawhar/envoy/internal/dispatch/modeltest"
)

// standInTokens is what the stand-in reports a text costs in tokens (modeltest's own count).
func standInTokens(text string) int { return max(utf8.RuneCountInString(text)/4, 1) }

// A reply that is not the object its schema names is asked again, and the call holds every try:
// their number, their tokens and their cost summed, and the last reply's model.
func TestAMalformedReplyIsAskedAgainAndEachTryIsRecorded(t *testing.T) {
	const notJSON = "I will rewrite the text first, then write the object."
	good := rewriteReply(t, keptRewrite())
	stand := modeltest.New(t,
		modeltest.Rule{Contains: rewriteMarker, Once: true, Reply: modeltest.Reply{Text: notJSON}},
		modeltest.Rule{Contains: rewriteMarker, Once: true, Reply: modeltest.Reply{Text: good}},
	)
	m := chatModel(stand.URL, "rewriter")
	m.Model.Price = agentloop.Price{Input: 2, Output: 10}
	rewritten, err := Rewrite(t.Context(), m, []RuleSet{RuleNoslop}, askRecord(), Answer{})
	if err != nil {
		t.Fatal(err)
	}
	if want := keptRewrite(); !reflect.DeepEqual(rewritten.Text, want) || rewritten.NotApplied != nil {
		t.Errorf("the second try's rewrite = %+v, not applied %v; want %+v applied", rewritten.Text, rewritten.NotApplied, want)
	}
	requests := stand.Requests()
	if len(requests) != 2 {
		t.Fatalf("%d requests, want the malformed try and one more", len(requests))
	}
	input := standInTokens(requests[0].Text) + standInTokens(requests[1].Text)
	output := standInTokens(notJSON) + standInTokens(good)
	want := Call{Purpose: PurposeRewrite, Deployment: "rewriter", Attempts: 2, Served: "rewriter",
		Usage: agentloop.Usage{Input: input, Output: output, Metered: true}}
	if len(rewritten.Calls) != 1 {
		t.Fatalf("calls = %+v, want the one rewrite call", rewritten.Calls)
	}
	got := rewritten.Calls[0]
	cost := got.Usage.CostUSD
	got.Usage.CostUSD = 0
	if got != want {
		t.Errorf("call = %+v, want %+v", got, want)
	}
	if wantCost := float64(2*input+10*output) / 1e6; math.Abs(cost-wantCost) > 1e-12 {
		t.Errorf("the call cost %v, want both tries' %v", cost, wantCost)
	}
}

// A call makes three tries at most: a reply malformed on each ends the call on that fault, with
// the three tries recorded.
func TestAMalformedReplyIsAskedAgainTwiceAtMost(t *testing.T) {
	stand := modeltest.New(t, modeltest.Rule{Reply: modeltest.Reply{Text: "No object here."}})
	rewritten, err := Rewrite(t.Context(), chatModel(stand.URL, "rewriter"), []RuleSet{RuleNoslop}, askRecord(), Answer{})
	var failure *ModelError
	if !errors.As(err, &failure) || failure.Fault != agentloop.FaultMalformed {
		t.Fatalf("err = %v, want a malformed reply", err)
	}
	if got := len(stand.Requests()); got != 3 {
		t.Errorf("%d requests, want 3: the try and two more", got)
	}
	if len(rewritten.Calls) != 1 || rewritten.Calls[0].Attempts != 3 || rewritten.Calls[0].Fault != agentloop.FaultMalformed {
		t.Errorf("calls = %+v, want one call of 3 tries that ended malformed", rewritten.Calls)
	}

	// A reply that fits the schema and that the caller still cannot use is malformed too.
	stand = modeltest.New(t,
		modeltest.Rule{Contains: defineMarker, Once: true, Reply: modeltest.Reply{Text: `{"definitions":[]}`}},
		modeltest.Rule{Contains: defineMarker, Reply: modeltest.Reply{Text: `{"definitions":[{"words":"store","meaning":"The database.","links":[]}]}`}},
	)
	defined, err := Define(t.Context(), chatModel(stand.URL, "definer"), []RuleSet{RuleNoslop}, askRecord(), []string{"store"}, Answer{})
	if err != nil || len(defined.Definitions) != 1 {
		t.Fatalf("Define = %+v, %v, want the second try's definition", defined, err)
	}
	if len(defined.Calls) != 1 || defined.Calls[0].Attempts != 2 || defined.Calls[0].Fault != "" {
		t.Errorf("calls = %+v, want one call of 2 tries that answered", defined.Calls)
	}
}

// Only a malformed reply is asked again: a provider's error, a refusal, a reply cut at its length
// or a call past its bound ends the call on the first try.
func TestOnlyAMalformedReplyIsAskedAgain(t *testing.T) {
	for _, test := range []struct {
		name  string
		reply modeltest.Reply
		fault agentloop.Fault
	}{
		{"a request the provider refuses", modeltest.Reply{Status: http.StatusBadRequest, Text: "the request is refused"}, agentloop.FaultProviderError},
		{"a reply past the time bound", modeltest.Reply{Text: rewriteReply(t, keptRewrite()), Delay: 5 * time.Second}, agentloop.FaultTime},
	} {
		t.Run(test.name, func(t *testing.T) {
			stand := modeltest.New(t, modeltest.Rule{Reply: test.reply})
			m := chatModel(stand.URL, "rewriter")
			m.Timeout = 500 * time.Millisecond
			rewritten, err := Rewrite(t.Context(), m, []RuleSet{RuleNoslop}, askRecord(), Answer{})
			var failure *ModelError
			if !errors.As(err, &failure) {
				t.Fatalf("err = %v, want a *ModelError", err)
			}
			if len(rewritten.Calls) != 1 || rewritten.Calls[0].Attempts != 1 {
				t.Errorf("calls = %+v, want one call of one try", rewritten.Calls)
			}
			if got := len(stand.Requests()); got != 1 {
				t.Errorf("%d requests, want 1", got)
			}
		})
	}
}

// Every try runs inside the call's one time bound: a second try gets what time the first left,
// and the call ends at the bound.
func TestATryAgainEndsAtTheCallsBound(t *testing.T) {
	stand := modeltest.New(t,
		modeltest.Rule{Contains: rewriteMarker, Once: true, Reply: modeltest.Reply{Text: "No object here.", Delay: 600 * time.Millisecond}},
		modeltest.Rule{Contains: rewriteMarker, Reply: modeltest.Reply{Text: rewriteReply(t, keptRewrite()), Delay: 5 * time.Second}},
	)
	m := chatModel(stand.URL, "rewriter")
	m.Timeout = time.Second
	started := time.Now()
	rewritten, err := Rewrite(t.Context(), m, []RuleSet{RuleNoslop}, askRecord(), Answer{})
	took := time.Since(started)
	var failure *ModelError
	if !errors.As(err, &failure) {
		t.Fatalf("err = %v, want a *ModelError", err)
	}
	if took > m.Timeout+500*time.Millisecond {
		t.Errorf("the call took %s, past its bound of %s", took, m.Timeout)
	}
	if len(rewritten.Calls) != 1 || rewritten.Calls[0].Attempts != 2 {
		t.Errorf("calls = %+v, want one call of 2 tries", rewritten.Calls)
	}
}

// A try again that the pacer cannot serve inside the call's bound is not made: the call ends on
// the malformed reply before it, and only the try made is recorded.
func TestATryAgainThatCannotStartInsideTheBoundIsNotMade(t *testing.T) {
	stand := modeltest.New(t, modeltest.Rule{Reply: modeltest.Reply{Text: "No object here."}})
	m := chatModel(stand.URL, "rewriter")
	m.Timeout = 5 * time.Second
	p, err := prepare(PurposeRewrite, []RuleSet{RuleNoslop}, askRecord(), extra{})
	if err != nil {
		t.Fatal(err)
	}
	// A quota of one and a half tries a minute serves the first try at once, and the second only
	// about 20 s later, well past the call's bound.
	tokens := modelpace.Charge(utf8.RuneCountInString(p.system)+utf8.RuneCountInString(p.input), DefaultOutputTokens)
	m.Pace = modelpace.New(modelpace.Config{Quotas: map[string]int{"rewriter": tokens + tokens/2}}).Join(modelpace.Share{
		Deployment: modelpace.Deployment{Kind: "azure", Host: "stand-in", Name: "rewriter"},
	})
	rewritten, err := Rewrite(t.Context(), m, []RuleSet{RuleNoslop}, askRecord(), Answer{})
	var failure *ModelError
	if !errors.As(err, &failure) || failure.Fault != agentloop.FaultMalformed {
		t.Fatalf("err = %v, want the first try's malformed reply", err)
	}
	if got := len(stand.Requests()); got != 1 {
		t.Errorf("%d requests, want the one try the pacer served", got)
	}
	if len(rewritten.Calls) != 1 || rewritten.Calls[0].Attempts != 1 {
		t.Errorf("calls = %+v, want one call of one try", rewritten.Calls)
	}
}
