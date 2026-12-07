package pmdoc

// testdata/engine-answers.json holds the browser editor's answer to each question these tests ask:
// markdown readings, decodes, one edit, the entity names and the markdown the live Proof editor
// writes for a document's JSON (serialize), each beside its input. gen.ts writes the fixture, and
// `bun run check` (envoy-go-build's "Check pmdoc fixtures are up to date" step) fails when an
// answer is stale. No Go test runs Bun. gen/engine-answers.sh sets PMDOC_ENGINE_QUESTIONS to
// record the questions for regeneration.

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
)

const engineAnswersPath = "testdata/engine-answers.json"

type engineQuestion struct {
	Kind  string `json:"kind"`
	Input string `json:"input"`
}

var engineAnswers = sync.OnceValues(func() (map[engineQuestion]json.RawMessage, error) {
	raw, err := os.ReadFile(engineAnswersPath)
	if err != nil {
		return nil, err
	}
	var rows []struct {
		engineQuestion
		Answer json.RawMessage `json:"answer"`
	}
	if err := json.Unmarshal(raw, &rows); err != nil {
		return nil, err
	}
	answers := make(map[engineQuestion]json.RawMessage, len(rows))
	for _, row := range rows {
		answers[row.engineQuestion] = row.Answer
	}
	return answers, nil
})

var engineQuestionsMu sync.Mutex

func recordEngineQuestions(t *testing.T, path, kind string, inputs []string) {
	t.Helper()
	engineQuestionsMu.Lock()
	defer engineQuestionsMu.Unlock()
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("recording engine questions: %v", err)
	}
	enc := json.NewEncoder(file)
	for _, input := range inputs {
		if err := enc.Encode(engineQuestion{Kind: kind, Input: input}); err != nil {
			_ = file.Close()
			t.Fatalf("recording engine questions: %v", err)
		}
	}
	if err := file.Close(); err != nil {
		t.Fatalf("recording engine questions: %v", err)
	}
}

func answerEngineQuestions(t *testing.T, kind string, inputs ...string) []json.RawMessage {
	t.Helper()
	if len(inputs) == 0 {
		return nil
	}
	path := os.Getenv("PMDOC_ENGINE_QUESTIONS")
	if path != "" {
		// Record the whole batch before a missing answer can skip the test.
		recordEngineQuestions(t, path, kind, inputs)
	}
	answers, err := engineAnswers()
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("loading %s: %v", engineAnswersPath, err)
	}
	batch := make([]json.RawMessage, len(inputs))
	for i, input := range inputs {
		answer := answers[engineQuestion{Kind: kind, Input: input}]
		if answer == nil {
			if path != "" {
				t.Skipf("no engine %s answer for %.80q; question recorded", kind, input)
			}
			t.Fatalf("no engine %s answer for %.80q in %s; run `bash gen/engine-answers.sh` (needs go and Bun)", kind, input, engineAnswersPath)
		}
		batch[i] = answer
	}
	return batch
}

// engineReadings reads the browser editor's answer for each markdown, with short table body
// rows padded as Parse pads them.
func engineReadings(t *testing.T, markdowns []string) []*Node {
	t.Helper()
	const kind = "markdown"
	answers := answerEngineQuestions(t, kind, markdowns...)
	readings := make([]*Node, len(markdowns))
	for i, answer := range answers {
		var reading diffReading
		if err := json.Unmarshal(answer, &reading); err != nil {
			t.Fatalf("engine %s answer for %.80q: %v", kind, markdowns[i], err)
		}
		readings[i] = diffTree(&reading)
	}
	return readings
}

// decodeWithYProsemirror returns the editor's reading of a Yjs update.
func decodeWithYProsemirror(t *testing.T, update []byte) *Node {
	t.Helper()
	const kind = "decode"
	input := base64.StdEncoding.EncodeToString(update)
	answer := answerEngineQuestions(t, kind, input)[0]
	decoded, err := FromJSON(answer)
	if err != nil {
		t.Fatalf("engine %s answer: %v\n%s", kind, err, answer)
	}
	return decoded
}

// editWithYProsemirror returns the Yjs update after the editor changes the table, code and image.
func editWithYProsemirror(t *testing.T, update []byte) []byte {
	t.Helper()
	const kind = "edit"
	input := base64.StdEncoding.EncodeToString(update)
	var edited []byte // encoding/json reads a base64 string as []byte.
	if err := json.Unmarshal(answerEngineQuestions(t, kind, input)[0], &edited); err != nil {
		t.Fatalf("engine %s answer: %v", kind, err)
	}
	return edited
}

// engineEntityNames returns the character reference names the editor decodes.
func engineEntityNames(t *testing.T) []string {
	t.Helper()
	const kind = "entity-names"
	var names []string
	if err := json.Unmarshal(answerEngineQuestions(t, kind, "")[0], &names); err != nil {
		t.Fatalf("engine %s answer: %v", kind, err)
	}
	return names
}
