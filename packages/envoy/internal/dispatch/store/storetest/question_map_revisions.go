package storetest

import (
	_ "embed"
	"fmt"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// questionMapRevisionsVersion is the migration that keeps the question map's revisions, and
// questionMapRevisionTriggersLast the last of the nine right above it that create its triggers,
// one table each (20261203165019 to 20261203165027): the pending history leaves out every version
// from the one to the other.
const (
	questionMapRevisionsVersion      = "20261203165018"
	questionMapRevisionTriggersLast  = "20261203165027"
	questionMapRevisionsFile         = questionMapRevisionsVersion + "_question_map_revisions.up.sql"
	questionMapRevisionsPendingKey   = "this tree's runner without " + questionMapRevisionsVersion + " to " + questionMapRevisionTriggersLast + " (storetest.OpenAtQuestionMapRevisionsPending)"
	questionMapRevisionsFirstTextKey = "this tree's runner with e46dcf5c's text through " + questionMapRevisionsVersion + " (storetest.OpenAtQuestionMapRevisionsFirstText)"
)

// questionMapRevisionsFirstText is the exact forward migration main shipped at e46dcf5c. The
// runner accepts its recorded row only while the embedded migration names these bytes' checksum
// in its replaces line, so a test's later Migrate checks that identity as well as the schema.
//
//go:embed testdata/20261203165018_question_map_revisions.e46dcf5c.up.sql
var questionMapRevisionsFirstText []byte

// OpenAtQuestionMapRevisionsPending returns a store carrying every embedded migration except
// 20261203165018 and the nine migrations above it that create its triggers, 20261203165019 to
// 20261203165027, as a database where those versions are pending holds them. Each call clones a
// template made once (OpenFrom), with autovacuum off for embeddings as in Open (migrateWith). A
// later Migrate applies the pending versions as the next release's boot does. It skips t when
// DISPATCH_TEST_DATABASE_URL is unset.
func OpenAtQuestionMapRevisionsPending(t testing.TB) *store.Store {
	t.Helper()
	return OpenFrom(t, questionMapRevisionsPendingKey, func(databaseURL string) error {
		set, err := questionMapRevisionsSet(false)
		if err != nil {
			return err
		}
		return migrateWith(databaseURL, set)
	})
}

// OpenAtQuestionMapRevisionsFirstText returns a store carrying the embedded migrations through
// 20261203165018, with that version's first text as main shipped it at e46dcf5c, which created the
// nine tables' triggers itself, and none of the nine trigger migrations above it. Each call clones
// a template made once (OpenFrom), with autovacuum off for embeddings as in Open (migrateWith).
// A later Migrate judges its recorded identity and applies later versions as the next release's
// boot does. It skips t when DISPATCH_TEST_DATABASE_URL is unset.
func OpenAtQuestionMapRevisionsFirstText(t testing.TB) *store.Store {
	t.Helper()
	return OpenFrom(t, questionMapRevisionsFirstTextKey, func(databaseURL string) error {
		set, err := questionMapRevisionsSet(true)
		if err != nil {
			return err
		}
		return migrateWith(databaseURL, set)
	})
}

// questionMapRevisionsSet is the embedded set without the question revision version and its nine
// trigger migrations (questionMapRevisionsVersion to questionMapRevisionTriggersLast), or, for
// firstText, the set through that version with its first text. It refuses an embedded set with
// no file of either end of the versions to leave out or no forward file to replace.
func questionMapRevisionsSet(firstText bool) (fs.FS, error) {
	embedded := store.Migrations()
	entries, err := fs.ReadDir(embedded, "migrations")
	if err != nil {
		return nil, fmt.Errorf("list the embedded migrations: %w", err)
	}
	set := fstest.MapFS{}
	leftOut := map[string]bool{}
	replaced := false
	for _, entry := range entries {
		name := entry.Name()
		version, _, _ := strings.Cut(name, "_")
		if !firstText && version >= questionMapRevisionsVersion && version <= questionMapRevisionTriggersLast {
			leftOut[version] = true
			continue
		}
		if firstText && version > questionMapRevisionsVersion {
			continue
		}
		var data []byte
		if firstText && name == questionMapRevisionsFile {
			data = questionMapRevisionsFirstText
			replaced = true
		} else {
			data, err = fs.ReadFile(embedded, "migrations/"+name)
			if err != nil {
				return nil, fmt.Errorf("read the embedded migration %s: %w", name, err)
			}
		}
		set["migrations/"+name] = &fstest.MapFile{Data: data}
	}
	if firstText && !replaced {
		return nil, fmt.Errorf("the embedded migrations hold no %s forward file to replace with its first text", questionMapRevisionsVersion)
	}
	if !firstText && (!leftOut[questionMapRevisionsVersion] || !leftOut[questionMapRevisionTriggersLast]) {
		return nil, fmt.Errorf("the embedded migrations hold no file of %s or of %s to leave out", questionMapRevisionsVersion, questionMapRevisionTriggersLast)
	}
	return set, nil
}
