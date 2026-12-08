package api

import (
	"net/http"

	"github.com/sjawhar/envoy/internal/dispatch/store"
)

var _ = declareRow(func(s *server) routeRow {
	return routeRow{
		Method: http.MethodGet, Pattern: "/words", Auth: authAny,
		Read: readNoHistory, // Pages the reader's word_questions rows (store.ReaderWordsPage).
		Description: "The words one person asked about, the person reader names by their login, one page " +
			"of them: {items, total, limit, offset}, items limit words (1 to 200, default 50) from offset, the most recently " +
			"asked first, and total how many words the person asked about. Each word is {word, times, last}, listed once as " +
			"the person last wrote it, however its case differs, with how many of their records name it and when they last " +
			"asked. A record is a Define use of theirs (POST /definitions). A query that names no reader is 400 " +
			"INVALID_QUERY. Any agent's token reads any reader's words, and a person signed in at a browser their own: " +
			"another person's are 403 READER_WORDS_FORBIDDEN.",
		Handler:  s.getReaderWords,
		Resource: "words", Kind: kindCollection,
		Query:    readerWordsQuery{},
		Shape:    routeShape{Status: http.StatusOK, Response: page[store.ReaderWord]{}},
		Refusals: listRefusals(readerUnnamedRefusal, readerWordsForbiddenRefusal),
	}
})
