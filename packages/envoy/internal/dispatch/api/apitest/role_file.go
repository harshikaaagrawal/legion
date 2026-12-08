package apitest

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/dispatch/files"
	"github.com/sjawhar/envoy/internal/dispatch/model"
)

// Database is what SeedRoleDocumentAsFile writes through: a *pgxpool.Pool, a *pgx.Conn and the
// test store's *store.Pool each are one.
type Database interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// SeedRoleDocumentAsFile stores, by SQL through database, the artifact name gives on issueKey as
// kind (file or image) with no role, and its version 1 holding content under contentType with its
// hash beside it, both written by the person alice. The upload route refuses a file under a role's
// name, so a test of a role's document that starts from such a file seeds it here. It returns the
// artifact's id.
func SeedRoleDocumentAsFile(t testing.TB, database Database, issueKey, name, kind, contentType string, content []byte) string {
	t.Helper()
	ctx := context.Background()
	var id string
	if err := database.QueryRow(ctx, `
		insert into artifacts (issue_key, project_key, slug, name, kind, created_by)
		select key, project_key, $2, $3, $4, '{"kind":"user","id":"alice"}' from issues where key = $1
		returning id::text`, issueKey, model.ArtifactSlug(name), name, kind).Scan(&id); err != nil {
		t.Fatalf("store %s as a %s: %v", name, kind, err)
	}
	if _, err := database.Exec(ctx, `
		insert into artifact_versions (artifact_id, number, content, mime, size, sha256, authors)
		values ($1, 1, $2, $3, $4, $5, '[{"kind":"user","id":"alice"}]')`,
		id, content, contentType, len(content), files.SHA256(content)); err != nil {
		t.Fatalf("seed %s's version 1: %v", name, err)
	}
	return id
}
