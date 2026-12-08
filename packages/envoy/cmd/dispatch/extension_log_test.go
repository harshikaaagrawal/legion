package main

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/logtest"
)

func TestDispatchLogsPgTextsearchAtBoot(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)

	var offered, installed string
	if err := database.Pool.QueryRow(t.Context(), `select
		coalesce((select default_version from pg_catalog.pg_available_extensions where name = 'pg_textsearch'), 'none'),
		coalesce((select extversion from pg_catalog.pg_extension where extname = 'pg_textsearch'), 'none')`).Scan(&offered, &installed); err != nil {
		t.Fatalf("read pg_textsearch versions from the test database: %v", err)
	}
	var scenario string
	switch {
	case offered == "none":
		scenario = "not-offered"
	case installed == "none":
		scenario = "offered-not-installed"
	default:
		scenario = "offered-and-installed"
	}
	t.Run(scenario, func(t *testing.T) {
		want := fmt.Sprintf(` level=INFO msg="dispatch: pg_textsearch" offered=%s installed=%s`, offered, installed)
		t.Logf("catalogs expect:%s", want)
		process := startDispatchProcessWith(t, database.Pool.Config().ConnString(), dispatchOptions{})
		// The listening line marks the end of boot, so a missing extension line fails without waiting for it.
		process.waitForLog(t, 30*time.Second, process.listeningLine())
		process.waitHealthy(t)
		lines := process.logLines("pg_textsearch")
		if len(lines) != 1 || !strings.HasSuffix(lines[0], want) {
			t.Fatalf("want exactly one pg_textsearch boot line ending in %q, got %d: %q", want, len(lines), lines)
		}
		t.Log(lines[0])
	})
}

func TestLogExtensionVersionsWhenNotOffered(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)

	// A database clone cannot change the server's extension files. PostgreSQL rejects extension
	// names with a slash, so this name is absent even on a server that offers pg_textsearch.
	var logs logtest.Buffer
	logExtensionVersions(t.Context(), database.Pool, slog.New(slog.NewTextHandler(&logs, nil)), "dispatch-test/unavailable")
	const want = " level=INFO msg=\"dispatch: dispatch-test/unavailable\" offered=none installed=none\n"
	if got := logs.String(); strings.Count(got, "\n") != 1 || !strings.HasSuffix(got, want) {
		t.Fatalf("want one line ending in %q for an extension the server cannot offer, got %q", want, got)
	}
}
