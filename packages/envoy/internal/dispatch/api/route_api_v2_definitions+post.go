package api

import (
	"net/http"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
)

var _ = declareRow(func(s *server) routeRow {
	return routeRow{
		Method: http.MethodPost, Pattern: "/definitions", Auth: authAny,
		Description: "Define words a person selected {ask_id?, document?, version?, words}: the words are in " +
			"the ask ask_id names, a decision block's included, or in the document document names, of an issue or a project, " +
			"read at version, else at its latest version; name one of the two (400 DEFINITION_INPUT for neither, both, a file " +
			"or an image or an agent conversation's upload, words that name no words, a version outside 1 to 2147483647, or " +
			"a version with an ask that is no decision block's; at most 20 selections of 500 characters each). version is the " +
			"version of the document the page draws, a whole number from 1 to 2147483647 (the largest version number the store " +
			"holds), set where it draws a past one; with a decision block's ask_id, the block's question and options are read " +
			"at that version of its document. An ask_id no ask has is 404 NOT_FOUND, a document no document is 404 " +
			"ARTIFACT_NOT_FOUND, and a version the document does not have is 404 VERSION_NOT_FOUND. Answers 201 at once " +
			"with the definition read from Dispatch's record, of every selection: {id, person, ask_id, artifact_id, version, " +
			"words, inputs, definitions, failure?, agent, calls, created_at}, definitions each {words, meaning, links} and " +
			"failure why the model gave none. The selections the ask's own text holds also send the session that asked it one " +
			"side question, what it means by those words, when Envoy reads that session live and its host advertises btw. " +
			"That text is the ask's question and options, and a rewrite's original question and options, each as stored and " +
			"as shown, a dispatch:// reference also as the card draws it (an issue's as its key), each run of " +
			"white space read as one space; a decision block's is the block's own question and options, never the rest of " +
			"its document. A selection that text does not hold gets the record's definition alone, and a Define none of whose " +
			"selections it holds sends no side question. The side question is a frame from Dispatch whose message id is " +
			"the definition's id, with no message row and no event; its answer comes within 60 s to POST " +
			"/api/v1/messages/{id}/reply and GET /definitions/{id} reads it in agent {state: none, waiting, answered or " +
			"unanswered, session?, question?, answer?, answered_at?, until?}. The definition changes nothing in the record, " +
			"appends no event, is kept for the caller alone, and is recorded as the caller's question about those words (GET " +
			"/words). It needs the person scope; with no model group for Rewrite and Define (DISPATCH_REWRITE_DEFINE_MODEL_*) " +
			"it is 503 DEFINE_NO_MODEL. A Dispatch-Test-Model header is 400 TEST_MODEL_REFUSED but on a server with its test " +
			"hooks that lists the model it names (DISPATCH_TEST_MODELS).",
		Handler:  s.createDefinition,
		Resource: "definitions", Kind: kindCollection, Key: "{id}",
		Body:        requestBody{Kind: bodyJSON, Type: defineInput{}},
		Shape:       routeShape{Status: http.StatusCreated, Response: definitionRead{}},
		OAuthScopes: v2PersonScope,
		// A definition is the calling person's own, as the `me` rows are: it reads the ask or the
		// document it names as any read does, and writes nothing of theirs (definitions.go).
		Scope: scopeSession,
		Refusals: []apicode.Refusal{
			undeclaredKeyRefusal, actingSessionMismatchRefusal, testModelRefusal, defineModelRefusal,
			definitionInputRefusal, definedAskRefusal, definedDocumentRefusal, versionMissingRefusal,
		},
	}
})
