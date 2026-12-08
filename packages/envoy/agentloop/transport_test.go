package agentloop

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/logtest"
)

// TestRetryableBoundsTheWaitTheEndpointNames: the one retry of a model call reads the wait the
// endpoint names by the one rule every reader of a server's wait in this module keeps
// (internal/serverwait). A Retry-After of 9999999999 seconds and an X-RateLimit-Reset of
// math.MaxInt64 with no requests left are past what a Duration holds and read as one hour, which
// a run bounded under an hour, such as the judge's 20 s modelBound, has no time for, so the call
// is not made again (this test's run ends two minutes after the answer): converted as it came,
// the count read as a negative wait, which any run had time for, and the call was made again at
// once. A negative Retry-After reads as no wait, an ordinary value of each header as itself, and
// an answer naming none waits defaultRetryWait. Every wait is read against the one moment the
// rows' fake clock holds, a whole second, so each is exact. The test counts the rows it drove and
// fails under the number the table must hold.
func TestRetryableBoundsTheWaitTheEndpointNames(t *testing.T) {
	const rowsToDrive = 6
	now := fakeStart
	end := now.Add(2 * time.Minute)
	c := clocktest.New(now)
	exhausted := func(reset string) http.Header {
		return http.Header{"X-Ratelimit-Remaining": {"0"}, "X-Ratelimit-Reset": {reset}}
	}
	rows := []struct {
		name   string
		status int
		header http.Header
		want   time.Duration
		// again is whether a run with two minutes left waits the wait and makes the call again.
		again bool
	}{
		{"a 429 asking 9999999999 seconds", http.StatusTooManyRequests, http.Header{"Retry-After": {"9999999999"}}, time.Hour, false},
		{"a 429 whose X-RateLimit-Reset is math.MaxInt64 with no requests left", http.StatusTooManyRequests, exhausted(strconv.FormatInt(math.MaxInt64, 10)), time.Hour, false},
		{"a 429 asking a negative wait", http.StatusTooManyRequests, http.Header{"Retry-After": {"-30"}}, 0, true},
		{"a 429 asking 30 seconds", http.StatusTooManyRequests, http.Header{"Retry-After": {"30"}}, 30 * time.Second, true},
		{"a 503 whose X-RateLimit-Reset is 90 seconds out with no requests left", http.StatusServiceUnavailable, exhausted(strconv.FormatInt(now.Add(90*time.Second).Unix(), 10)), 90 * time.Second, true},
		{"a 503 naming no wait", http.StatusServiceUnavailable, http.Header{}, defaultRetryWait, true},
	}
	driven := 0
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			driven++
			wait, retry := retryable(&http.Response{StatusCode: row.status, Header: row.header}, nil, c)
			if !retry || wait != row.want {
				t.Errorf("retryable = %s (retry %t), want %s and a retry", wait, retry, row.want)
			}
			if again := waitable(t.Context(), wait, c, end); again != row.again {
				t.Errorf("a run with two minutes left makes the call again after %s: %t, want %t", wait, again, row.again)
			}
		})
	}
	if driven < rowsToDrive {
		t.Fatalf("the table drove %d rows, want %d", driven, rowsToDrive)
	}
}

// TestARetryWaitsOnlyWhereTheCallersDeadlineAndTheRunsEndBothLeaveTheWait: waitable answers
// whether a call waits out a retry's wait: not where its context is done, and otherwise only
// where the deadline its context reports, if it reports one, is more than the wait off on the wall
// clock, as a caller's own deadline is, and the run's end is more than the wait past now on the
// run's clock. The earlier of the two decides. Each deadline a row's context reports is an input
// waitable reads, and nothing waits on it.
func TestARetryWaitsOnlyWhereTheCallersDeadlineAndTheRunsEndBothLeaveTheWait(t *testing.T) {
	t.Parallel()
	const wait = time.Hour
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	reporting := func(d time.Duration) context.Context {
		ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(d))
		t.Cleanup(cancel)
		return ctx
	}
	for _, row := range []struct {
		name string
		ctx  context.Context
		// end is how far the run's end is past now on the run's clock.
		end  time.Duration
		want bool
	}{
		{name: "a context already done", ctx: ended, end: 2 * time.Hour, want: false},
		{name: "no deadline reported and the run's end two hours off", ctx: t.Context(), end: 2 * time.Hour, want: true},
		{name: "a deadline ten minutes off and the run's end two hours off", ctx: reporting(10 * time.Minute), end: 2 * time.Hour, want: false},
		{name: "a deadline two hours off and the run's end thirty minutes off", ctx: reporting(2 * time.Hour), end: 30 * time.Minute, want: false},
	} {
		t.Run(row.name, func(t *testing.T) {
			if got := waitable(row.ctx, wait, clocktest.New(fakeStart), fakeStart.Add(row.end)); got != row.want {
				t.Errorf("waitable for a wait of %s = %t, want %t", wait, got, row.want)
			}
		})
	}
}

// TestWaitableReadsTheRunsEndOnItsClock: the retry holds its pause to the run's end on the run's
// own clock as well as to its context's deadline. A context a clocktest.Fake made reports no
// deadline, as a judge's run on the fake does, so read by its context alone a run whose end is a
// second away would wait out a 3 s Retry-After past its end. It refuses that wait, and a run whose
// end is 5 seconds away takes it.
func TestWaitableReadsTheRunsEndOnItsClock(t *testing.T) {
	fake := clocktest.New(time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC))
	wait, retry := retryable(&http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{"Retry-After": {"3"}}}, nil, fake)
	if !retry || wait != 3*time.Second {
		t.Fatalf("retryable = %s (retry %t), want the 3s the response names and a retry", wait, retry)
	}
	for _, row := range []struct {
		name  string
		left  time.Duration
		again bool
	}{
		{"a run whose end is a second away", time.Second, false},
		{"a run whose end is 5 seconds away", 5 * time.Second, true},
	} {
		t.Run(row.name, func(t *testing.T) {
			ctx, cancel := fake.WithTimeout(t.Context(), row.left)
			defer cancel()
			if deadline, reported := ctx.Deadline(); reported {
				t.Fatalf("the run's context on the fake reports the deadline %s; want none, so the run's end is read on its clock alone", deadline)
			}
			if again := waitable(ctx, wait, fake, fake.Now().Add(row.left)); again != row.again {
				t.Errorf("a run %s from its end waits out the %s the response names: %t, want %t", row.left, wait, again, row.again)
			}
		})
	}
}

// TestARetryPastTheCallersDeadlineIsNotWaitedFor: a run whose call is answered with a 503 asking
// an hour's wait, whose own bound leaves it two hours on its clock, and whose caller's context has
// a deadline ten minutes off on the wall clock does not wait for the retry: the caller's earlier
// deadline decides (waitable). The run returns the 503's fault with the endpoint called once, and
// never arms the hour's wait on its clock; once it has returned, its clock holds neither that
// wait nor its own bound. The caller's deadline is an input the transport reads, and the row
// never waits on it.
func TestARetryPastTheCallersDeadlineIsNotWaitedFor(t *testing.T) {
	t.Parallel()
	s := newStandIn(t, reply{
		status: http.StatusServiceUnavailable, headers: map[string]string{"Retry-After": "3600"},
		body: []byte(`{"type":"error","error":{"type":"overloaded_error","message":"not now"}}`),
	})
	f := newFixture(t, s, AnthropicMessages, 1)
	fake := clocktest.New(fakeStart)
	f.req.Clock, f.req.Bounds.Time = fake, 2*time.Hour
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(10*time.Minute))
	defer cancel()
	done := runApart(ctx, f.req)
	retryAt := fakeStart.Add(time.Hour)
	got, returned := returnedOrArmed(t, "the retry's wait", done, fake, retryAt)
	if !returned {
		t.Fatalf("the run armed the retry's wait for %s, an hour after the 503, though its caller's deadline is ten minutes off: want no retry",
			retryAt.Format(time.RFC3339Nano))
	}
	result, err := got.result, got.err
	if err != nil || result.Fault != FaultProviderError || !strings.Contains(result.Detail, "503") {
		t.Errorf("result %+v, %v; want %q naming the 503", result, err, FaultProviderError)
	}
	if n := len(s.attempts()); n != 1 {
		t.Errorf("the endpoint got %d requests, want 1: a wait past the caller's deadline is no retry", n)
	}
	if armed := fake.Armed(); len(armed) != 0 {
		t.Errorf("once the run returned its clock holds timers due at %v, want none: neither its bound nor a retry's wait", armed)
	}
}

// orderedFinal is a Final schema each of whose objects of more than one key is written out of
// sorted order: the root's keywords, its properties (kind, text, seen, needs), the kind
// property's keywords, and seen, a nested object whose keywords are written as the root's and
// whose own properties are when, by and at. orderedAnswer is a reply of that form.
const (
	orderedFinal = `{"type":"object","properties":{` +
		`"kind":{"type":"string","enum":["answered","not_answered"]},` +
		`"text":{"type":"string"},` +
		`"seen":{"type":"object","properties":{"when":{"type":"string"},"by":{"type":"string"},"at":{"type":"string"}},` +
		`"required":["when","by","at"],"additionalProperties":false},` +
		`"needs":{"type":"string"}},` +
		`"required":["kind","text","seen","needs"],"additionalProperties":false}`
	orderedAnswer = `{"kind":"answered","text":"plum","seen":{"when":"today","by":"the reader","at":"noon"},"needs":""}`
)

// TestTheFinalSchemaReachesTheProviderInTheOrderItIsWritten: on every protocol Run serves, each
// object of the schema the call's body carries holds its keys in the order Request.Final writes
// them, the nested object's included (doc.go, "The structured reply").
func TestTheFinalSchemaReachesTheProviderInTheOrderItIsWritten(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		kind  Kind
		reply reply
		// schema is the path of the schema in the protocol's request body.
		schema []string
	}{
		{kind: AnthropicMessages, schema: []string{"output_config", "format", "schema"},
			reply: anthropicStream("end_turn", anthropicUsage{Input: 1, Output: 1}, anthropicText(orderedAnswer))},
		{kind: AzureAnthropic, schema: []string{"output_config", "format", "schema"},
			reply: anthropicStream("end_turn", anthropicUsage{Input: 1, Output: 1}, anthropicText(orderedAnswer))},
		{kind: OpenAIResponses, schema: []string{"text", "format", "schema"},
			reply: openaiStream(openaiUsage{Input: 1, Output: 1}, "", openaiMessage("msg_1", orderedAnswer))},
		{kind: OpenAIChat, schema: []string{"response_format", "json_schema", "schema"},
			reply: chatStream("stop", chatUsage{Prompt: 1, Completion: 1}, orderedAnswer)},
	} {
		t.Run(string(c.kind), func(t *testing.T) {
			t.Parallel()
			s := newStandIn(t, c.reply)
			f := newFixture(t, s, c.kind, 1)
			f.req.Final = json.RawMessage(orderedFinal)
			if result, err := Run(context.Background(), f.req); err != nil || result.Fault != "" {
				t.Fatalf("result %+v, %v; want the answer and no fault", result, err)
			}
			got := s.requests()
			if len(got) != 1 {
				t.Fatalf("%d model calls, want 1", len(got))
			}
			schema := json.RawMessage(got[0].body)
			for _, key := range c.schema {
				var object map[string]json.RawMessage
				if err := json.Unmarshal(schema, &object); err != nil {
					t.Fatalf("the request body at %q: %v", key, err)
				}
				if schema = object[key]; schema == nil {
					t.Fatalf("the request body holds no %q on the path %v", key, c.schema)
				}
			}
			holdsFinalsOrder(t, schema, json.RawMessage(orderedFinal), "the schema")
		})
	}
}

// On the Messages API a call carries Request.Final only where it offers the model no tool: the
// run's last allowed call, whose tool choice is none, and every call of a run with no tools, as
// the broker's judge makes. That call carries the schema in Final's order; every call keeps the
// model's effort in output_config; and no call logs a warning, the ones sent with no schema among
// them. The same run on openai-responses sends the schema on every call. Each case with tools is
// a run of three allowed calls whose model calls the tool twice and answers on the last; the
// case with none answers on the first of three.
func TestTheMessagesAPISendsTheSchemaOnlyOnACallThatOffersNoTool(t *testing.T) {
	t.Parallel()
	anthropicReplies := func() []reply {
		return []reply{
			anthropicStream("tool_use", anthropicUsage{Input: 10, Output: 5}, anthropicToolUse("toolu_1", toolName, map[string]any{"path": "note.txt"})),
			anthropicStream("tool_use", anthropicUsage{Input: 20, Output: 5}, anthropicToolUse("toolu_2", toolName, map[string]any{"path": "other.txt"})),
			anthropicStream("end_turn", anthropicUsage{Input: 30, Output: 5}, anthropicText(orderedAnswer)),
		}
	}
	for _, c := range []struct {
		name    string
		kind    Kind
		noTools bool
		replies []reply
		// schema is, for each call the run makes, whether it carries the schema.
		schema []bool
	}{
		{name: "anthropic-messages with tools", kind: AnthropicMessages, replies: anthropicReplies(), schema: []bool{false, false, true}},
		{name: "azure-anthropic with tools", kind: AzureAnthropic, replies: anthropicReplies(), schema: []bool{false, false, true}},
		{name: "openai-responses with tools", kind: OpenAIResponses, schema: []bool{true, true, true}, replies: []reply{
			openaiStream(openaiUsage{Input: 100, Output: 5}, "", openaiToolCall("fc_1", "call_1", toolName, map[string]any{"path": "note.txt"})),
			openaiStream(openaiUsage{Input: 120, Output: 5}, "", openaiToolCall("fc_2", "call_2", toolName, map[string]any{"path": "other.txt"})),
			openaiStream(openaiUsage{Input: 140, Output: 5}, "", openaiMessage("msg_3", orderedAnswer)),
		}},
		{name: "anthropic-messages with no tools", kind: AnthropicMessages, noTools: true, schema: []bool{true},
			replies: []reply{anthropicStream("end_turn", anthropicUsage{Input: 10, Output: 5}, anthropicText(orderedAnswer))}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s := newStandIn(t, c.replies...)
			f := newFixture(t, s, c.kind, 3)
			f.req.Final = json.RawMessage(orderedFinal)
			if c.noTools {
				f.req.Tools = nil
			}
			logs := &logtest.Recorder{}
			f.req.Log = slog.New(logs)
			result, err := Run(context.Background(), f.req)
			if err != nil || result.Fault != "" || result.Value == nil || !sameJSON(t, result.Value, []byte(orderedAnswer)) {
				t.Fatalf("result %+v, %v; want the answer and no fault", result, err)
			}
			got := s.requests()
			if len(got) != len(c.schema) {
				t.Fatalf("%d model calls, want %d", len(got), len(c.schema))
			}
			for i, r := range got {
				schema, carried := valueAt(r.body, finalSchemaPath(c.kind))
				if carried != c.schema[i] {
					t.Errorf("call %d carries a schema at %v: %t, want %t", i+1, finalSchemaPath(c.kind), carried, c.schema[i])
				}
				if carried {
					holdsFinalsOrder(t, schema, json.RawMessage(orderedFinal), fmt.Sprintf("call %d's schema", i+1))
				}
				if effort, _ := valueAt(r.body, []string{"output_config", "effort"}); anthropicKind(c.kind) && string(effort) != strconv.Quote(f.req.Model.Effort) {
					t.Errorf("call %d carries the effort %s, want the model's %q", i+1, effort, f.req.Model.Effort)
				}
			}
			if records := logs.Records(); len(records) != 0 {
				t.Errorf("the run logged %d records, want none: %v", len(records), records)
			}
		})
	}
}

// valueAt is the value at path in body, a JSON object, and whether body holds one there.
func valueAt(body []byte, path []string) (json.RawMessage, bool) {
	value := json.RawMessage(body)
	for _, key := range path {
		var object map[string]json.RawMessage
		if err := json.Unmarshal(value, &object); err != nil {
			return nil, false
		}
		if value = object[key]; value == nil {
			return nil, false
		}
	}
	return value, true
}

// TestAMessagesBodyThatOffersAToolIsSentWithoutItsSchema: on the Messages API a body that offers
// the model a tool, a tools array holding one and a tool choice that is not none, goes out with
// output_config.format taken out and every other byte as it came, output_config's effort and the
// spaces between members included, or with no output_config where format was all it held; its
// retry sends the same bytes, and nothing is logged. A body that offers no tool, its tool choice
// none or its tools empty or absent, carries the schema put back in Final's order, as does a body
// of another protocol that offers one.
func TestAMessagesBodyThatOffersAToolIsSentWithoutItsSchema(t *testing.T) {
	t.Parallel()
	const (
		final = `{"type":"object","properties":{"kind":{"type":"string"},"text":{"type":"string"}}}`
		// format is the output format as the SDK writes it, the schema's keys sorted, and
		// ordered the same with the schema in Final's order.
		format  = `{"type":"json_schema","schema":{"properties":{"kind":{"type":"string"},"text":{"type":"string"}},"type":"object"}}`
		ordered = `{"type":"json_schema","schema":{"type":"object","properties":{"kind":{"type":"string"},"text":{"type":"string"}}}}`
		tools   = `"tools":[{"name":"read","input_schema":{"type":"object"}}]`
	)
	for _, c := range []struct {
		name       string
		kind       Kind
		body, sent string
	}{
		{name: "the effort after the format", kind: AnthropicMessages,
			body: `{"model":"m","output_config":{"format":` + format + `,"effort":"high"},"tool_choice":{"type":"auto"},` + tools + `}`,
			sent: `{"model":"m","output_config":{"effort":"high"},"tool_choice":{"type":"auto"},` + tools + `}`},
		{name: "the effort before the format", kind: AzureAnthropic,
			body: `{"model":"m","output_config":{"effort":"high","format":` + format + `},"tool_choice":{"type":"auto"},` + tools + `}`,
			sent: `{"model":"m","output_config":{"effort":"high"},"tool_choice":{"type":"auto"},` + tools + `}`},
		{name: "spaces between the members", kind: AnthropicMessages,
			body: `{"model": "m", "output_config": {"format": ` + format + `, "effort": "high"}, "tool_choice": {"type": "auto"}, ` + tools + `}`,
			sent: `{"model": "m", "output_config": { "effort": "high"}, "tool_choice": {"type": "auto"}, ` + tools + `}`},
		{name: "the format alone, first in the body", kind: AnthropicMessages,
			body: `{"output_config":{"format":` + format + `},"model":"m",` + tools + `,"tool_choice":{"type":"auto","disable_parallel_tool_use":true}}`,
			sent: `{"model":"m",` + tools + `,"tool_choice":{"type":"auto","disable_parallel_tool_use":true}}`},
		{name: "leading whitespace with the format alone, first in the body", kind: AnthropicMessages,
			body: " \n{\"output_config\":{\"format\":" + format + `},"model":"m",` + tools + `,"tool_choice":{"type":"auto"}}`,
			sent: " \n{\"model\":\"m\"," + tools + `,"tool_choice":{"type":"auto"}}`},
		{name: "the format alone, last in the body, with no tool choice", kind: AnthropicMessages,
			body: `{"model":"m",` + tools + `,"output_config":{"format":` + format + `}}`,
			sent: `{"model":"m",` + tools + `}`},
		{name: "the tool choice none", kind: AnthropicMessages,
			body: `{"model":"m","output_config":{"effort":"high","format":` + format + `},"tool_choice":{"type":"none"},` + tools + `}`,
			sent: `{"model":"m","output_config":{"effort":"high","format":` + ordered + `},"tool_choice":{"type":"none"},` + tools + `}`},
		{name: "no tools", kind: AnthropicMessages,
			body: `{"model":"m","output_config":{"format":` + format + `}}`,
			sent: `{"model":"m","output_config":{"format":` + ordered + `}}`},
		{name: "an empty tools array", kind: AnthropicMessages,
			body: `{"model":"m","output_config":{"format":` + format + `},"tool_choice":{"type":"auto"},"tools":[]}`,
			sent: `{"model":"m","output_config":{"format":` + ordered + `},"tool_choice":{"type":"auto"},"tools":[]}`},
		{name: "openai-responses offering a tool", kind: OpenAIResponses,
			body: `{"model":"m","text":{"format":` + format + `},"tool_choice":"auto","tools":[{"type":"function","name":"read"}]}`,
			sent: `{"model":"m","text":{"format":` + ordered + `},"tool_choice":"auto","tools":[{"type":"function","name":"read"}]}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			logs := &logtest.Recorder{}
			base := &recordingBase{statuses: []int{http.StatusServiceUnavailable, http.StatusOK}}
			transport := newModelTransport(Endpoint{
				Kind:  c.kind,
				Token: func(context.Context) (string, error) { return "key", nil },
			}, json.RawMessage(final), slog.New(logs), clock.Real(), time.Time{})
			transport.base = base
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://model.example/v1/call", strings.NewReader(c.body))
			if err != nil {
				t.Fatal(err)
			}
			if resp, err := transport.RoundTrip(req); err != nil || resp.StatusCode != http.StatusOK {
				t.Fatalf("the call: %v, %v; want the retry's 200", resp, err)
			}
			if len(base.bodies) != 2 {
				t.Fatalf("%d attempts, want the call and its one retry", len(base.bodies))
			}
			for attempt, got := range base.bodies {
				if !json.Valid(got) {
					t.Errorf("attempt %d sent invalid JSON:\n%s", attempt, got)
				}
				if string(got) != c.sent {
					t.Errorf("attempt %d sent\n%s\nwant\n%s", attempt, got, c.sent)
				}
			}
			if records := logs.Records(); len(records) != 0 {
				t.Errorf("the call logged %d records, want none: %v", len(records), records)
			}
		})
	}
}

// holdsFinalsOrder fails t where an object of sent, the schema a request body carries, does not
// begin with the keys of the same object of final, in final's order. It goes on into the values
// of each object whose keys are in that order and into each array's elements, so it fails once
// for the outermost object out of order on a path, and names that object by its path from at.
func holdsFinalsOrder(t *testing.T, sent, final json.RawMessage, at string) {
	t.Helper()
	switch bytes.TrimSpace(final)[0] {
	case '{':
		sentKeys, sentValues := objectMembers(t, sent)
		finalKeys, finalValues := objectMembers(t, final)
		if len(sentKeys) < len(finalKeys) || !slices.Equal(sentKeys[:len(finalKeys)], finalKeys) {
			t.Errorf("%s reaches the provider with its keys in the order %v, want them to begin with %v, Final's order",
				at, sentKeys, finalKeys)
			return
		}
		for i, key := range finalKeys {
			holdsFinalsOrder(t, sentValues[i], finalValues[i], at+"."+key)
		}
	case '[':
		var sentElements, finalElements []json.RawMessage
		if err := json.Unmarshal(sent, &sentElements); err != nil {
			t.Fatalf("%s: %v", at, err)
		}
		if err := json.Unmarshal(final, &finalElements); err != nil {
			t.Fatalf("%s in Final: %v", at, err)
		}
		if len(sentElements) != len(finalElements) {
			t.Errorf("%s reaches the provider with %d elements, want Final's %d", at, len(sentElements), len(finalElements))
			return
		}
		for i := range finalElements {
			holdsFinalsOrder(t, sentElements[i], finalElements[i], fmt.Sprintf("%s[%d]", at, i))
		}
	}
}

// objectMembers is the keys of the JSON object value in the order its bytes hold them, and each
// key's value.
func objectMembers(t *testing.T, value json.RawMessage) ([]string, []json.RawMessage) {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(value))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		t.Fatalf("not an object: %s", value)
	}
	var keys []string
	var values []json.RawMessage
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			t.Fatal(err)
		}
		var v json.RawMessage
		if err := decoder.Decode(&v); err != nil {
			t.Fatal(err)
		}
		keys, values = append(keys, token.(string)), append(values, v)
	}
	return keys, values
}

// recordingBase is a base transport that keeps what each attempt of a call carried - its body,
// what its GetBody gives, and its Content-Length - and answers the statuses it was given in turn.
type recordingBase struct {
	statuses []int
	bodies   [][]byte
	again    [][]byte
	lengths  []int64
}

func (b *recordingBase) RoundTrip(req *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	reread, err := req.GetBody()
	if err != nil {
		return nil, err
	}
	again, err := io.ReadAll(reread)
	if err != nil {
		return nil, err
	}
	b.bodies, b.again, b.lengths = append(b.bodies, body), append(b.again, again), append(b.lengths, req.ContentLength)
	status := b.statuses[len(b.bodies)-1]
	// A negative Retry-After reads as no wait, so the retry is made at once.
	return &http.Response{StatusCode: status, Header: http.Header{"Retry-After": {"-1"}}, Body: http.NoBody}, nil
}

// TestTheRetryAndTheRereadCarryTheSchemaInFinalsOrder: the one retry of a call, and the body the
// base transport reads again through GetBody on a new connection, are the bytes the first attempt
// sent, with their length - the schema in Final's order, a key Final lacks after Final's own, and
// every byte outside the schema as the SDK wrote it, a `schema` key inside a message included.
func TestTheRetryAndTheRereadCarryTheSchemaInFinalsOrder(t *testing.T) {
	t.Parallel()
	const (
		final = `{"type":"object","properties":{"kind":{"type":"string"},"text":{"type":"string"},"needs":{"type":"string"}}}`
		// The SDK's body: the schema's keys sorted, `description` added, and a message that
		// holds a sorted `schema` of its own, which is the conversation's and stays as it is.
		sent = `{"model": "m", "messages":[{"schema":{"b":1,"a":2}}],"output_config":{"format":{"schema":` +
			`{"description":"d","properties":{"kind":{"type":"string"},"needs":{"type":"string"},"text":{"type":"string"}},"type":"object"}` +
			`,"type":"json_schema"}},"stream":true}`
		want = `{"model": "m", "messages":[{"schema":{"b":1,"a":2}}],"output_config":{"format":{"schema":` +
			`{"type":"object","properties":{"kind":{"type":"string"},"text":{"type":"string"},"needs":{"type":"string"}},"description":"d"}` +
			`,"type":"json_schema"}},"stream":true}`
	)
	base := &recordingBase{statuses: []int{http.StatusServiceUnavailable, http.StatusOK}}
	transport := newModelTransport(Endpoint{
		Kind:  AnthropicMessages,
		Token: func(context.Context) (string, error) { return "key", nil },
	}, json.RawMessage(final), nil, clock.Real(), time.Time{})
	transport.base = base
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://model.example/v1/messages", strings.NewReader(sent))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := transport.RoundTrip(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("the call: %v, %v; want the retry's 200", resp, err)
	}
	if len(base.bodies) != 2 {
		t.Fatalf("%d attempts, want the call and its one retry", len(base.bodies))
	}
	for attempt := range base.bodies {
		if got := string(base.bodies[attempt]); got != want {
			t.Errorf("attempt %d sent\n%s\nwant\n%s", attempt, got, want)
		}
		if got := string(base.again[attempt]); got != want {
			t.Errorf("attempt %d's GetBody gives\n%s\nwant the bytes it sent\n%s", attempt, got, want)
		}
		if base.lengths[attempt] != int64(len(want)) {
			t.Errorf("attempt %d's Content-Length is %d, want %d", attempt, base.lengths[attempt], len(want))
		}
	}
}

// TestASchemaNotPutBackIsSentAsItCameWithOneWarning: a call of a run with a Final whose body holds
// no schema at its protocol's path, for a member missing or a value on the path that is no object,
// holds one of another JSON kind than Final's, or is no JSON, or whose Final is no JSON the
// transport can read, is sent byte for byte as it came, its retry too, and logs one warning naming
// the protocol and which of these it was, since such a call sends the schema in the SDK's order,
// which the Anthropic and Responses adapters sort (inFinalOrder). A body whose schema is put back
// logs nothing.
func TestASchemaNotPutBackIsSentAsItCameWithOneWarning(t *testing.T) {
	t.Parallel()
	const final = `{"type":"object","properties":{"kind":{"type":"string"},"text":{"type":"string"}}}`
	for _, c := range []struct {
		name string
		kind Kind
		body string
		// final is the run's Final, where that is not the table's.
		final string
		// sent is what each attempt carries, where that is not body itself.
		sent string
		// reason is the warning's, and empty where the schema is put back and nothing is logged.
		reason string
	}{
		{name: "no schema at the path", kind: OpenAIChat,
			body:   `{"model":"m","response_format":{"type":"json_schema","json_schema":{"name":"reply","strict":true}}}`,
			reason: `no member "schema" on the path response_format.json_schema.schema`},
		{name: "a value on the path that is no object", kind: OpenAIResponses,
			body: `{"model":"m","text":{"format":"plain"}}`, reason: "text.format is no JSON object"},
		{name: "a schema that is an array where Final is an object", kind: OpenAIResponses,
			body:   `{"model":"m","text":{"format":{"type":"json_schema","schema":[{"type":"string"},{"type":"object"}]}}}`,
			reason: "the schema at text.format.schema is a JSON array where Final is a JSON object"},
		// Final holds the key twice, not the body's schema: the walk to the schema reads the whole
		// body and refuses one whose schema holds a key twice as no JSON object.
		{name: "a Final that holds a key twice", kind: AnthropicMessages,
			final:  `{"type":"object","type":"object","properties":{"kind":{"type":"string"}}}`,
			body:   `{"model":"m","output_config":{"format":{"schema":{"properties":{"kind":{"type":"string"}},"type":"object"}}}}`,
			reason: "Final is no JSON the transport can read"},
		{name: "a body that is no JSON", kind: AzureAnthropic,
			body: `{"model":"m","output_config":{"format":`, reason: "the body is no JSON object"},
		{name: "a schema put back", kind: AnthropicMessages,
			body: `{"model":"m","output_config":{"format":{"schema":` +
				`{"properties":{"kind":{"type":"string"},"text":{"type":"string"}},"type":"object"}}}}`,
			sent: `{"model":"m","output_config":{"format":{"schema":` +
				`{"type":"object","properties":{"kind":{"type":"string"},"text":{"type":"string"}}}}}}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			logs := &logtest.Recorder{}
			base := &recordingBase{statuses: []int{http.StatusServiceUnavailable, http.StatusOK}}
			transport := newModelTransport(Endpoint{
				Kind:  c.kind,
				Token: func(context.Context) (string, error) { return "key", nil },
			}, json.RawMessage(cmp.Or(c.final, final)), slog.New(logs), clock.Real(), time.Time{})
			transport.base = base
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://model.example/v1/call", strings.NewReader(c.body))
			if err != nil {
				t.Fatal(err)
			}
			if resp, err := transport.RoundTrip(req); err != nil || resp.StatusCode != http.StatusOK {
				t.Fatalf("the call: %v, %v; want the retry's 200", resp, err)
			}
			if len(base.bodies) != 2 {
				t.Fatalf("%d attempts, want the call and its one retry", len(base.bodies))
			}
			want := cmp.Or(c.sent, c.body)
			for attempt, got := range base.bodies {
				if string(got) != want {
					t.Errorf("attempt %d sent\n%s\nwant\n%s", attempt, got, want)
				}
			}
			var logged []string
			for _, r := range logs.Records() {
				attrs := make(map[string]string)
				r.Attrs(func(a slog.Attr) bool {
					attrs[a.Key] = a.Value.String()
					return true
				})
				logged = append(logged, fmt.Sprintf("%s protocol=%q reason=%q, %d attributes",
					r.Level, attrs["protocol"], attrs["reason"], len(attrs)))
			}
			var wantLogged []string
			if c.reason != "" {
				wantLogged = []string{fmt.Sprintf("%s protocol=%q reason=%q, 2 attributes", slog.LevelWarn, c.kind, c.reason)}
			}
			if !slices.Equal(logged, wantLogged) {
				t.Errorf("the call logged %q, want %q", logged, wantLogged)
			}
		})
	}
}

// TestA401IsSentOnceMoreWithTheTokenReadAgain: a 401 to a call's first send is sent again at
// once, on every kind, with the endpoint's token read again, so the second send carries what the
// token file holds by then, a file the endpoint rewrote as it answered the first send included. A
// second 401 is the caller's after that one resend, and a 403 is never sent again. On
// azure-anthropic the provider's credential middleware puts the first send's bearer on the call
// above the transport, as the test does here, and the transport puts the resend's.
func TestA401IsSentOnceMoreWithTheTokenReadAgain(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name     string
		statuses []int
		// rewrite is whether the endpoint rewrites the token file as it answers the first send.
		rewrite bool
		want    int
		sent    []string
	}{
		{name: "401-then-200", statuses: []int{http.StatusUnauthorized, http.StatusOK},
			want: http.StatusOK, sent: []string{"first-token", "first-token"}},
		{name: "token-file-rewritten", statuses: []int{http.StatusUnauthorized, http.StatusOK}, rewrite: true,
			want: http.StatusOK, sent: []string{"first-token", "second-token"}},
		{name: "two-401s", statuses: []int{http.StatusUnauthorized, http.StatusUnauthorized, http.StatusOK},
			want: http.StatusUnauthorized, sent: []string{"first-token", "first-token"}},
		{name: "403-not-retried", statuses: []int{http.StatusForbidden, http.StatusOK},
			want: http.StatusForbidden, sent: []string{"first-token"}},
	} {
		for _, kind := range []Kind{AnthropicMessages, AzureAnthropic, OpenAIResponses, OpenAIChat, SystemOne} {
			t.Run(row.name+"/"+string(kind), func(t *testing.T) {
				t.Parallel()
				path := filepath.Join(t.TempDir(), "token")
				writeToken(t, path, "first-token")
				var mu sync.Mutex
				var sent []string
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					defer mu.Unlock()
					credential := r.Header.Get("X-Api-Key")
					if kind != AnthropicMessages {
						credential = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
					}
					sent = append(sent, credential)
					if row.rewrite && len(sent) == 1 {
						if err := os.WriteFile(path, []byte("second-token\n"), 0o600); err != nil {
							t.Errorf("rewriting the token file: %v", err)
						}
					}
					w.WriteHeader(row.statuses[min(len(sent), len(row.statuses))-1])
				}))
				t.Cleanup(server.Close)
				transport := newModelTransport(Endpoint{Kind: kind, BaseURL: server.URL, Token: fileToken(path)},
					nil, nil, clock.Real(), time.Time{})
				transport.base = fixtureBase(t)
				req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL, strings.NewReader(`{"model":"m"}`))
				if err != nil {
					t.Fatal(err)
				}
				if kind == AzureAnthropic {
					req.Header.Set("Authorization", "Bearer first-token")
				}
				resp, err := transport.RoundTrip(req)
				if err != nil {
					t.Fatalf("the call: %v", err)
				}
				_ = resp.Body.Close()
				if resp.StatusCode != row.want {
					t.Errorf("the call answered %d, want %d", resp.StatusCode, row.want)
				}
				mu.Lock()
				got := slices.Clone(sent)
				mu.Unlock()
				if !slices.Equal(got, row.sent) {
					t.Errorf("the sends carried %q, want %q", got, row.sent)
				}
			})
		}
	}
}
