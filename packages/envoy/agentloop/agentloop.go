package agentloop

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"time"
)

// Kind is the wire protocol an endpoint speaks. It picks the provider a call is made through
// and, with it, the header the endpoint's token is sent in.
type Kind string

// The protocols this package speaks. The first four are Run's; SystemOne is Decide's.
const (
	// AnthropicMessages is Anthropic's Messages API, directly or through a gateway that
	// serves its shape.
	AnthropicMessages Kind = "anthropic-messages"
	// OpenAIResponses is OpenAI's Responses API.
	OpenAIResponses Kind = "openai-responses"
	// OpenAIChat is the Chat Completions shape, which serves both an OpenAI-compatible
	// gateway and the Azure endpoints.
	OpenAIChat Kind = "openai-chat"
	// AzureAnthropic is Claude on Azure Foundry, addressed by a canonical model id and a
	// deployment name.
	AzureAnthropic Kind = "azure-anthropic"
	// SystemOne is the System One decision API, which Decide calls and Run does not serve.
	SystemOne Kind = "systemone"
)

// anthropicKind is whether a protocol speaks Anthropic's Messages shape, directly or through
// Azure Foundry. The two are converted and cache-marked the same way, and a kind added to the
// family is added here.
func anthropicKind(kind Kind) bool {
	return kind == AnthropicMessages || kind == AzureAnthropic
}

// Endpoint is where a model is called and how that call is authorized. Every part of it comes
// from the caller; this package reads nothing of it from the environment.
type Endpoint struct {
	// Kind is the protocol the endpoint speaks, and so the header its token is sent in.
	Kind Kind
	// BaseURL is the root the provider's own paths hang off.
	BaseURL string
	// Query holds the query parameters added to every request to the endpoint, such as
	// Azure's api-version. An empty Query adds none, never an empty one.
	Query url.Values
	// Deployment is the Azure deployment name, for a kind that addresses a deployment and
	// a model separately and when the two differ. Other kinds leave it empty.
	Deployment string
	// Token returns the credential for one HTTP attempt. On every kind but
	// azure-anthropic it is called for each attempt, the one retry included, so a caller
	// may read a key that has been rotated or mint a token scoped to the call. On
	// azure-anthropic it is called once per model call: the Azure provider's credential
	// middleware sets the header above this package's HTTP client, and a retry after an
	// outage below it resends the first attempt's token. The resend after a 401 calls it
	// again on every kind.
	Token func(context.Context) (string, error)
}

// Price is what a model charges, in USD per million tokens, for prompt tokens, reply tokens, a
// cache write and a cache read. A zero Price leaves every CostUSD at zero.
type Price struct{ Input, Output, CacheWrite, CacheRead float64 }

// cost is what a call's token counts cost at the price, and is the one place this package
// prices anything: every Usage.CostUSD, a run's and a decision's alike, comes from here. It
// reads the counts by name off the usage they belong to, so no caller can hand them over in
// the wrong order.
func (p Price) cost(u Usage) float64 {
	return perMillion(u.Input, p.Input) + perMillion(u.Output, p.Output) +
		perMillion(u.CacheWrite, p.CacheWrite) + perMillion(u.CacheRead, p.CacheRead)
}

// perMillion is what a token count costs at a price in USD per million tokens.
func perMillion(tokens int, price float64) float64 {
	return float64(tokens) * price * 1e-6
}

// Model is one model at one endpoint, with what it charges.
type Model struct {
	// Endpoint is where the model is called and how the call is authorized.
	Endpoint Endpoint
	// ID is the model id the provider knows the model by, and Effort the reasoning effort
	// asked of it, in the provider's own words. An empty Effort leaves the provider's
	// default.
	ID, Effort string
	// Price is what the model charges, and is what every Usage.CostUSD is computed from.
	Price Price
}

// validate is whether the model is one this package can call at all: it names a model and its
// endpoint reads a token. Run and Decide make the same two checks, and say the same thing of a
// model that fails them.
func (m Model) validate() error {
	switch {
	case m.Endpoint.Token == nil:
		return errors.New("agentloop: the request's endpoint reads no token")
	case m.ID == "":
		return errors.New("agentloop: the request names no model")
	}
	return nil
}

// Bounds are the limits of one run. Reaching one ends the run with a Fault rather than an error,
// so what the run already produced and already spent is still reported.
type Bounds struct {
	// Time bounds the whole run: every model call, every retry and every tool call
	// together.
	Time time.Duration
	// Calls is the most model calls the run may make, and OutputTokens the most tokens one
	// call may produce. The last allowed call is sent with the tool choice set to none, so
	// that call must answer rather than ask for another tool, and carries Request.LastCall
	// where the caller set one; so is the call after a reply out of form that the run drops,
	// which is then the run's last (Request.Final).
	Calls, OutputTokens int
}

// Clock is the time a run reads and waits on: its Bounds.Time, the transport's one retry pause,
// and the reading of a wait an endpoint names. It is the part of the module's clock
// (internal/clock) a run needs, in the standard library's types alone, so the wall clock, the
// module's fake (clocktest.Fake) and a caller's own clock outside the module all fit it.
type Clock interface {
	Now() time.Time
	// After is a channel that receives the time once d has passed.
	After(d time.Duration) <-chan time.Time
	// WithTimeout is a context that ends with context.DeadlineExceeded once d has passed.
	WithTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc)
}

// Role is whose turn a message is.
type Role string

// The roles a message may be.
const (
	// User is a turn from the caller's side of the conversation.
	User Role = "user"
	// Assistant is a turn the model produced.
	Assistant Role = "assistant"
	// ToolRole is a turn carrying the results of the tools the model asked for. It is named
	// ToolRole because Tool is already the type of a registered tool.
	ToolRole Role = "tool"
)

// BlockKind is what one block of a message holds.
type BlockKind string

// The kinds of block a message may hold.
const (
	// TextBlock is prose.
	TextBlock BlockKind = "text"
	// ThinkingBlock is Anthropic's thinking, summarized for display, with the signature or
	// the redacted payload that must be replayed with it.
	ThinkingBlock BlockKind = "thinking"
	// ReasoningBlock is an OpenAI reasoning item, with the id and encrypted content that
	// must be replayed with it.
	ReasoningBlock BlockKind = "reasoning"
	// ToolCallBlock is the model asking for one tool call.
	ToolCallBlock BlockKind = "tool_call"
	// ToolResultBlock is what a tool answered that call with.
	ToolResultBlock BlockKind = "tool_result"
	// ImageBlock is an image, in a user message or inside a tool result.
	ImageBlock BlockKind = "image"
)

// Block is one part of a message. Kind says which of the fields below carry meaning; the rest
// are zero. A block holds everything a provider needs to be given the turn back, so a
// conversation replayed through this package reaches the provider as it left it.
type Block struct {
	// Kind is what the block holds.
	Kind BlockKind
	// Text is the block's own text: a text block's prose, a thinking block's summarized
	// thinking, or a tool result's output. Signature is Anthropic's signature over a
	// thinking block and Redacted its redacted thinking; both are replayed byte for byte.
	Text, Signature, Redacted string
	// ToolCallID is the provider's id for a tool call, which ties a tool result back to the
	// call it answers, and Name is the tool's name.
	ToolCallID, Name string
	// Input is a tool call's arguments, as the model wrote them.
	Input json.RawMessage
	// IsError marks a tool result the tool refused rather than answered.
	IsError bool
	// ItemID and Encrypted are an OpenAI reasoning item's id and its encrypted content,
	// replayed byte for byte.
	ItemID, Encrypted string
	// MediaType and Data are an image block's media type and its base64 data.
	MediaType, Data string
	// Content holds a tool result's parts, text and image, for a result that is more than
	// one text.
	Content []Block
	// Phase is an openai-responses assistant text part's phase, kept so the part goes back
	// as it came.
	Phase string
}

// Message is one turn of a conversation.
type Message struct {
	// Role is whose turn it is, and Blocks what the turn holds, in the order it holds it.
	Role   Role
	Blocks []Block
}

// ToolCall is one call of one tool, as the tool's Run is given it.
type ToolCall struct {
	// Index numbers the call across the whole of the work rather than the run: it is
	// one-based and counts on from Request.FirstToolIndex, so a caller can key an
	// idempotent write on it and have a re-run write the same thing once.
	Index int
	// ID is the provider's id for the call, and Input the arguments the model wrote.
	ID    string
	Input json.RawMessage
}

// Tool is a tool the model may call. How much work the tool will do before it refuses is its
// own Run's business; Bounds.Calls bounds model calls, not tool calls.
type Tool struct {
	// Name is what the model calls the tool by, and Description what the model is told the
	// tool is for.
	Name, Description string
	// Schema is the JSON schema of the tool's arguments.
	Schema json.RawMessage
	// Run does the tool's work and answers with what the model is told. A refusal answers
	// isError true, with the reason as the output; a refusal goes back to the model as a
	// tool result rather than ending the run.
	Run func(ctx context.Context, call ToolCall) (output string, isError bool)
}

// Request is one run of the loop: what to call, what to send it, what it may do and who hears
// about it as it happens.
type Request struct {
	// Model is the model to call and the endpoint to call it at.
	Model Model
	// System is the system prompt.
	System string
	// History is the conversation before this turn and Input the new messages of it, so the
	// stable part of a conversation the caller re-sends is the part marked for caching.
	History []Message
	Input   []Message
	// NoCache turns this package's cache marks off. With it unset, anthropic-messages and
	// azure-anthropic take an ephemeral mark at the end of the history and one on the
	// newest message, which lands on the last of Input, or on a tool result the run itself
	// adds, even where History is empty, and, where the conversation is long enough for
	// the provider to cache it, two more at the boundaries the run before this one marked,
	// so this run reads the entries that one wrote; openai-responses takes an explicit
	// prompt cache breakpoint at the end of the history; openai-chat takes none, so
	// setting the field changes nothing there. The marks are not free: a provider prices
	// a cache write above plain input, so a single call that is never re-sent pays the
	// write premium and reads nothing back. They pay off on the next call of the run, and
	// on a later run that re-sends the marked prefix within the cache's life, which reads
	// it at the cache's price instead of the input price.
	NoCache bool
	// Tools are the tools the model may call.
	Tools []Tool
	// Bounds are the limits of the run.
	Bounds Bounds
	// FirstToolIndex is the number of tool calls an earlier run of the same work already
	// made, so this run's first call is FirstToolIndex + 1. A fresh run leaves it zero.
	FirstToolIndex int
	// Final is the JSON schema the last reply must be exactly one object of, which is what
	// Result.Value holds. A nil Final asks for free text. Final reaches the provider with each
	// of its objects' keys in the order Final writes them, which is the order the model writes
	// the reply's keys in (doc.go, "The structured reply"), on every call but one that offers
	// the model a tool on the Messages API (anthropic-messages and azure-anthropic), which
	// carries no schema. The run reads every reply against Final all the same: a reply on such
	// a call that is not exactly one object of Final is dropped (Step.Dropped) while the run
	// has time left, and the run's next call is its last, which offers no tool, carries the
	// schema and LastCall, and whose reply is final.
	Final json.RawMessage
	// Check is a caller's own check of the Final object, for a rule the schema cannot state
	// inside the strict subset (strict.go), such as a property that must not be empty for one
	// value of another. It is called in Run's goroutine, once a call's reply would end the run
	// as its answer, a reply that ended with no fault and is exactly one object of Final, and
	// while the run can still ask again: it has an ask, a model call and time left. A nil
	// error accepts the reply, and the run returns it. An error refuses it, and its text is
	// the sentence the run sends the model, as a user message after that reply, before it
	// asks for the reply again: the run goes on with its own messages as they stand, the
	// refused reply as the provider returned it, thinking and signatures included, then that
	// sentence, and the next call answers it. AskAgain is the most times the run asks again.
	// Every one of them stays inside the run's Bounds: it is a model call that counts against
	// Calls, the last allowed call of the whole run still offers no tool, it is made only
	// while Time is left, and its reply is held to OutputTokens like any other. When AskAgain
	// is spent, or the bounds are, or the reply is on the call after a dropped reply out of
	// form, which is the run's last (Final), the check is not called and the run returns the
	// last reply as it would with no check, its Value set and no fault, so the caller's own
	// refusal of that value stands. A nil Check, or an AskAgain of zero, asks nothing again
	// and changes nothing the run sends. A Check without a Final is a request the loop cannot
	// run.
	Check    func(value json.RawMessage) error
	AskAgain int
	// LastCall is the caller's sentence for the run's last call, the one that offers no
	// tool: the last Bounds.Calls allows, or the call after a dropped reply out of form
	// (Final). That call alone carries it, as a user message after every message the call
	// carries without it, so the model is told it is on its last call rather than left to
	// find no tool offered. The call is the last whichever ask it falls in: one made after
	// Check refused a reply carries it after the check's sentence, and with a Calls of 1 the
	// run's one call carries it after Input. It is the caller's instruction to that call, as
	// System is, and no part of the conversation: no Step and nothing else in the Result
	// holds it, so a caller that writes the run's steps back into a conversation writes no
	// trace of it, and it takes no cache mark, so the marks stay where they would be without
	// it. An empty LastCall sends nothing, and the run sends exactly what it sent before the
	// field existed.
	LastCall string
	// CallAgainWhenCut is the most times the run makes a model call again whose reply the
	// provider cut for length (doc.go, "A reply cut for length"). Such a reply is not sent
	// back to the model: the next call is sent the run's messages as they stood before the
	// cut call, so neither its request nor the conversation holds any of the cut reply, and
	// that call's reply answers in its place. A call made again stays inside the run's
	// Bounds as an ask again does: it counts against Calls, it offers no tool and carries
	// LastCall where it is the last allowed call, it is made only while Time is left, its
	// reply is held to OutputTokens, and Check reads that reply like any other. The cut
	// call stays in Result.Steps, marked Step.Dropped, and its usage in Result.Usage. A cut
	// past CallAgainWhenCut, or one with no model call or no time left, ends the run with
	// FaultLength. A zero CallAgainWhenCut makes no call again and changes nothing the run
	// sends.
	CallAgainWhenCut int
	// OnText is given the reply's prose as it streams, OnPartial the Final object as it is
	// built, and OnStep every step as it finishes; a reply the run asked for again, a cut
	// reply and the call made again after it, and a reply out of form the run drops, stream to
	// them like any other. An error from any of them ends the run at that point and Run
	// returns it with the Result so far. A nil callback is not called.
	OnText    func(delta string) error
	OnPartial func(snapshot json.RawMessage) error
	OnStep    func(Step) error
	// Log takes the run's warnings, such as a call whose Final schema could not be put back in
	// Final's order (doc.go, "The structured reply"). A nil Log logs to slog.Default().
	Log *slog.Logger
	// Clock is the time the run's waits run on: Bounds.Time, the one retry's pause, and the
	// wait a response names, read against Clock's now. The retry also holds its pause to the
	// run's end on Clock, since a context a clock other than the wall clock made need not
	// report its deadline (a clocktest.Fake's does not). A nil Clock is the wall clock.
	Clock Clock

	// base is the transport the run's model calls go out through: http.DefaultTransport where
	// nil, as every caller outside this package leaves it.
	base http.RoundTripper
}

// Usage is what one model call, or a whole run, consumed and what it cost.
type Usage struct {
	// Input, Output, CacheWrite, CacheRead and Reasoning are the token counts the provider
	// reported: the prompt, the reply, the prompt tokens written to and read from the
	// provider's cache, and the reasoning tokens.
	Input, Output, CacheWrite, CacheRead, Reasoning int
	// CostUSD is those counts priced with Model.Price.
	CostUSD float64
	// Metered is false when the provider reported no counts at all, so that a zero Usage
	// reads as the provider's silence rather than as a call that cost nothing.
	Metered bool
}

// Step is one model call and what came back from it.
type Step struct {
	// Blocks is the reply, in the order the model produced it.
	Blocks []Block
	// Native is the provider's own output items for the call, byte for byte, for a caller
	// that must hand them back exactly as they came.
	Native []json.RawMessage
	// Usage is this call's own, priced.
	Usage Usage
	// Finish is the SDK's normalized finish reason for the call, not the provider's own
	// word for it: stop, length, content-filter, tool-calls, error or other. A reply the
	// provider cut at its token limit reads length, whatever the provider called it.
	Finish string
	// Model is the model id the provider's response says served the call, which can differ
	// from Model.ID: an Azure deployment, a gateway alias or a provider's own versioned name
	// answers with the model behind it. A provider whose response names no model leaves the
	// id the call asked for.
	Model string
	// AskedAgain is the sentence the run sent the model, as a user message, after this
	// step's reply, when Request.Check refused the value the reply held; the next step is
	// the reply to it. It is empty on every other step, and on every step OnStep is given,
	// since the check reads a reply only once the call that made it is over.
	AskedAgain string
	// Dropped marks a call none of whose reply the run sends back to the model: a reply the
	// provider cut for length whose call the run made again (Request.CallAgainWhenCut), the
	// next step being that call made once more, or a reply out of form on a call that carried
	// no schema (Request.Final), the next step being the run's last call. Either next step is
	// sent the messages this call was sent and none of this reply, so a caller that writes the
	// run's steps back into a conversation writes this one nowhere. Its usage still counts in
	// Result.Usage. It is false on every other step, and on every step OnStep is given, since
	// the run decides to drop a call only once that call is over.
	Dropped bool
}

// Result is the outcome of a run, and every outcome is one: a run that ends on a fault, on its
// context ending or on a callback's error still reports every step that finished and what those
// steps spent. A call cut off in flight reports none of its own tokens, since a call's usage is
// read only when the call finishes.
type Result struct {
	// Text is the last reply's prose, and Value the object that reply was required to be
	// when Request.Final asked for one.
	Text  string
	Value json.RawMessage
	// Steps are the run's model calls, in order, a reply the run asked for again and the
	// reply after it included, as are a cut call the run made again and a reply out of form
	// it dropped (Step.Dropped), and Usage is their total.
	Steps []Step
	Usage Usage
	// Fault is why the run ended short of an answer, and is empty on a run that answered.
	// Detail says what happened, for a log rather than for a wire.
	Fault  Fault
	Detail string
}

// Fault is why a run ended short of an answer. A caller that publishes a reason of its own maps
// these at its own boundary.
type Fault string

// The ways a run ends short of an answer.
const (
	// FaultTime is Bounds.Time spent.
	FaultTime Fault = "time"
	// FaultCalls is the run's model calls spent without an answer: its last call, the last
	// Bounds.Calls allows or the one after a dropped reply out of form, still called a tool.
	FaultCalls Fault = "calls"
	// FaultLength is a reply the provider cut at the output token limit that the run did
	// not make again (Request.CallAgainWhenCut).
	FaultLength Fault = "length"
	// FaultRefusal is the model refusing to answer.
	FaultRefusal Fault = "refusal"
	// FaultMalformed is a last reply that is not exactly one object of Request.Final.
	FaultMalformed Fault = "malformed"
	// FaultProviderError is the provider failing: an error status that the one retry did
	// not clear, or a stream that broke after its first byte.
	FaultProviderError Fault = "provider_error"
)
