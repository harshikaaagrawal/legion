package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// logExtensionVersions reports the server's default version and the version in this database.
// The read has a deadline because a diagnostic must not hold up boot indefinitely.
func logExtensionVersions(ctx context.Context, pool *store.Pool, logger *slog.Logger, name string) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var offered, installed *string
	err := pool.QueryRow(ctx, `select
		(select default_version from pg_catalog.pg_available_extensions where name = $1),
		(select extversion from pg_catalog.pg_extension where extname = $1)`, name).Scan(&offered, &installed)
	if err != nil {
		logger.Warn("dispatch: read extension versions", "extension", name, "error", err)
		return
	}
	versionOrNone := func(version *string) string {
		if version == nil {
			return "none"
		}
		return *version
	}
	logger.Info("dispatch: "+name, "offered", versionOrNone(offered), "installed", versionOrNone(installed))
}
