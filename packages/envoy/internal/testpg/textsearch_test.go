package testpg

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"

	"github.com/sjawhar/envoy/internal/testpg/testdb"
)

func TestTheTestPostgresLoadsPgTextsearch(t *testing.T) {
	if os.Getenv("DISPATCH_TEST_NO_CONTAINERS") == "1" {
		testdb.SkipOutsideCI(t, "DISPATCH_TEST_NO_CONTAINERS=1: this box runs no test containers")
	}
	if err := dockerHealth(t); err != nil {
		testdb.SkipOutsideCI(t, "no usable Docker runtime: %v", err)
	}

	t.Run("CI service settings", func(t *testing.T) {
		// The command from .github/scripts/postgres-service-settings.sh --command must
		// leave the image's own preload in effect.
		checkTextsearch(t, false, "postgres", "-c", "fsync=off", "-c", "full_page_writes=off",
			"-c", "synchronous_commit=off", "-c", "max_connections=1000", "-c", "max_prepared_transactions=10")
	})
	t.Run("explicit preload", func(t *testing.T) {
		// The priorities tests' CI server and dev-postgres.sh replace the image's list.
		checkTextsearch(t, true, "postgres", "-c", "shared_preload_libraries=pg_stat_statements,pg_textsearch")
	})
}

func dockerHealth(t *testing.T) (err error) {
	t.Helper()
	// In v0.41.0 provider discovery panics if it cannot find a Docker host.
	// Convert that failure here, not during container startup or the SQL assertions.
	defer func() {
		if failure := recover(); failure != nil {
			err = fmt.Errorf("discover Docker host: %v", failure)
		}
	}()
	provider, err := testcontainers.ProviderDocker.GetProvider()
	if err != nil {
		return err
	}
	return provider.Health(t.Context())
}

func checkTextsearch(t *testing.T, explicit bool, command ...string) {
	t.Helper()
	ctx := t.Context()
	adminURL := containerURL(t, command...)
	// Clone template0 so the test must create the extension itself.
	dsn := testdb.DatabaseOn(t, adminURL, "template0", "textsearch")
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect to scratch database: %v", err)
	}
	defer db.Close(ctx)

	var preload string
	if err := db.QueryRow(ctx, "show shared_preload_libraries").Scan(&preload); err != nil {
		t.Fatalf("read shared_preload_libraries: %v", err)
	}
	var textsearch, statements bool
	for library := range strings.SplitSeq(preload, ",") {
		switch strings.TrimSpace(library) {
		case "pg_textsearch":
			textsearch = true
		case "pg_stat_statements":
			statements = true
		}
	}
	if !textsearch {
		t.Fatalf("shared_preload_libraries = %q, missing pg_textsearch", preload)
	}
	if explicit && !statements {
		t.Fatalf("shared_preload_libraries = %q, missing pg_stat_statements", preload)
	}
	var version string
	if err := db.QueryRow(ctx, "select default_version from pg_available_extensions where name = 'pg_textsearch'").Scan(&version); err != nil {
		t.Fatalf("read available pg_textsearch version: %v", err)
	}
	if version != "1.3.1" {
		t.Fatalf("available pg_textsearch version = %q, want 1.3.1", version)
	}
	if _, err := db.Exec(ctx, "create extension pg_textsearch"); err != nil {
		t.Fatalf("create pg_textsearch: %v", err)
	}
	t.Logf("shared_preload_libraries = %q, pg_textsearch %s: CREATE EXTENSION succeeded", preload, version)
}
