package agentstream

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"unicode/utf8"

	"github.com/sjawhar/envoy/internal/contracts"
)

// ValidHistoryCursor applies the wire limit without interpreting or normalizing the cursor.
func ValidHistoryCursor(cursor string) bool {
	return len(cursor) > 0 && len(cursor) <= contracts.AgentStreamHistoryCursorBytes && utf8.ValidString(cursor)
}

// ValidHistoryPage checks the envelope and its bounds. It does not decode individual frames.
func ValidHistoryPage(frame Frame, sessionID string) bool {
	// Core NATS caps the entire envelope. The host's smaller history budget applies to the array.
	if len(frame) == 0 || len(frame) > 1<<20 || !utf8.Valid(frame) {
		return false
	}
	var page struct {
		Version   float64       `json:"v"`
		Kind      string        `json:"kind"`
		SessionID string        `json:"session_id"`
		Frames    historyFrames `json:"frames"`
		Earlier   historyCursor `json:"earlier"`
	}
	return jsonv2.Unmarshal(frame, &page) == nil && page.Version == contracts.AgentStreamProtocol &&
		page.Kind == "history" && page.SessionID == sessionID && bool(page.Frames)
}

var errHistoryFrames = errors.New("history frames must be an array within the page limits")

type historyFrames bool

func (frames *historyFrames) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	// Older publishers can leave a lone surrogate escape in a frame. Allow it only in
	// the array. ValidHistoryPage still rejects invalid literal UTF-8 bytes.
	return jsonv2.UnmarshalDecode(dec, (*historyFrameArray)(frames), jsontext.AllowInvalidUTF8(true))
}

type historyFrameArray bool

func (frames *historyFrameArray) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	if dec.PeekKind() != '[' {
		return errHistoryFrames
	}
	if _, err := dec.ReadToken(); err != nil {
		return err
	}
	start := dec.InputOffset() - 1
	for count := 0; dec.PeekKind() != ']'; count++ {
		if count == contracts.AgentStreamHistoryMessages {
			return errHistoryFrames
		}
		if err := dec.SkipValue(); err != nil {
			return err
		}
	}
	if _, err := dec.ReadToken(); err != nil {
		return err
	}
	if dec.InputOffset()-start > contracts.AgentStreamHistoryBytes {
		return errHistoryFrames
	}
	*frames = true
	return nil
}

var errHistoryCursor = errors.New("earlier must be a nonempty history cursor within the byte limit")

type historyCursor string

func (cursor *historyCursor) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	if dec.PeekKind() != '"' {
		return errHistoryCursor
	}
	token, err := dec.ReadToken()
	if err != nil {
		return err
	}
	value := token.String()
	if !ValidHistoryCursor(value) {
		return errHistoryCursor
	}
	*cursor = historyCursor(value)
	return nil
}
