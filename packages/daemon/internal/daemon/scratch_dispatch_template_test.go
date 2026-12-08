package daemon

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/testbuild"
	"github.com/sjawhar/legion/daemon/internal/testpg/testdb"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

// scratchTemplate is the database one boot of this process's Dispatch binary migrated, which every
// scratch Dispatch of that binary takes a file copy of (scratchDispatchClone), because a boot on an
// empty database runs every one of Dispatch's migrations before it serves.
var scratchTemplate scratchDispatchTemplate

type scratchDispatchTemplate struct {
	once sync.Once
	// server is LEGION_TEST_PG_DSN as the test that made the template read it, and name the
	// database, set as soon as it exists, so scratchDispatchTemplateMain also drops the template
	// when its build failed after its creation.
	server, name string
	// err is why no test may clone the template. scratchDispatchTemplateOf's once sets it to an
	// error naming the test that builds it before the build starts, then replaces it with build's
	// answer, so a build that a t.Fatal of its test ended halfway (a start that failed) leaves
	// every later caller that error rather than a template with no name, or with no boot in it.
	err error
}

// scratchDispatchClone answers the URL of a new database on LEGION_TEST_PG_DSN's server: a file
// copy of the process's one template (scratchDispatchTemplateOf), with JIT off, as a URL with no
// pgxpool key (a child process reads it). root is the checkout the scratch Dispatch runs in
// (scratchDispatchOptions.root), which the template's boot, when this call makes it, runs in too.
func scratchDispatchClone(t *testing.T, root string) (binary, database string) {
	t.Helper()
	server := os.Getenv("LEGION_TEST_PG_DSN")
	if server == "" {
		// With no Postgres, testdb.PlainDatabase skips t, with testdb's own message.
		testdb.PlainDatabase(t, "dispatch_scratch_test")
	}
	binary = testbuild.EnvoyBinary(t, "./cmd/dispatch")
	template := scratchDispatchTemplateOf(t, server, binary, root)
	name, err := testdb.RandomName("dispatch_scratch_test")
	if err != nil {
		t.Fatal(err)
	}
	admin, err := testdb.DatabaseURL(server, "postgres")
	if err != nil {
		t.Fatal(err)
	}
	database, err = testdb.DatabaseURL(server, name)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatalf("connect to the admin database: %v", err)
	}
	if _, err := conn.Exec(ctx, "create database "+name+" template "+template+" strategy file_copy"); err != nil {
		_ = conn.Close(ctx)
		t.Fatalf("clone %s from the scratch Dispatch template %s: %v", name, template, err)
	}
	t.Cleanup(func() {
		ctx, cancel := testwait.TeardownContext(t)
		defer cancel()
		defer func() { _ = conn.Close(context.Background()) }()
		if err := testdb.Drop(ctx, conn, name); err != nil {
			t.Errorf("drop %s: %v", name, err)
		}
	})
	if _, err := conn.Exec(ctx, testdb.WithoutJIT(name)); err != nil {
		t.Fatalf("turn JIT off on %s: %v", name, err)
	}
	return binary, database
}

// A build that failed fails its caller and every later one with its error; no caller falls back
// to an empty database.
func scratchDispatchTemplateOf(t *testing.T, server, binary, root string) string {
	t.Helper()
	scratchTemplate.once.Do(func() {
		scratchTemplate.err = fmt.Errorf("the scratch Dispatch template of %s was not made: %s failed while it made it, and that test's output says why", binary, t.Name())
		scratchTemplate.err = scratchTemplate.build(t, server, binary, root)
	})
	if scratchTemplate.err != nil {
		t.Fatal(scratchTemplate.err)
	}
	return scratchTemplate.name
}

// build deletes every duty_passes row, the only rows a boot writes that time a later boot (each
// periodic duty's boundary): a fresh database holds none, so a clone's duties run at its boot as
// a fresh boot's do. It closes the template to connections, so no session holds it while a test
// clones it.
func (s *scratchDispatchTemplate) build(t *testing.T, server, binary, root string) error {
	started := time.Now()
	name, err := testdb.RandomName("dispatch_scratch_template")
	if err != nil {
		return err
	}
	admin, err := testdb.DatabaseURL(server, "postgres")
	if err != nil {
		return err
	}
	database, err := testdb.DatabaseURL(server, name)
	if err != nil {
		return err
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		return fmt.Errorf("connect to the admin database: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	if _, err := conn.Exec(ctx, "create database "+name+" strategy file_copy"); err != nil {
		return fmt.Errorf("create the scratch Dispatch template %s: %w", name, err)
	}
	s.server, s.name = server, name
	if _, err := conn.Exec(ctx, testdb.WithoutJIT(name)); err != nil {
		return fmt.Errorf("turn JIT off on the scratch Dispatch template %s: %w", name, err)
	}
	boot := newScratchDispatch(t, root, binary, database, t.TempDir())
	// The cleanup stops a server whose start failed the test before it was ready.
	t.Cleanup(func() { boot.stop() })
	boot.start()
	if !boot.stop() {
		return fmt.Errorf("the boot of the scratch Dispatch template %s did not stop cleanly; %s's output says how", name, t.Name())
	}
	booted, err := pgx.Connect(ctx, database)
	if err != nil {
		return fmt.Errorf("connect to the scratch Dispatch template %s: %w", name, err)
	}
	_, err = booted.Exec(ctx, "delete from duty_passes")
	_ = booted.Close(ctx)
	if err != nil {
		return fmt.Errorf("delete the boot's duty_passes rows from the scratch Dispatch template %s: %w", name, err)
	}
	if _, err := conn.Exec(ctx, "alter database "+name+" with allow_connections false"); err != nil {
		return fmt.Errorf("close the scratch Dispatch template %s to connections: %w", name, err)
	}
	fmt.Fprintf(os.Stderr, "scratch Dispatch: booted template %s of %s in %s\n", name, binary, time.Since(started).Round(time.Millisecond))
	return nil
}

// scratchDispatchTemplateMain makes the run's code 1 instead of 0 when the template's drop failed,
// so a template left behind is a red run. Each clone is its test's, dropped in that test's
// cleanup, so none holds the template by then.
func scratchDispatchTemplateMain(run func() int) int {
	code := run()
	if scratchTemplate.name == "" {
		return code
	}
	if err := scratchTemplate.drop(); err != nil {
		fmt.Fprintf(os.Stderr, "scratch Dispatch: drop the template %s: %v\n", scratchTemplate.name, err)
		if code == 0 {
			code = 1
		}
	}
	return code
}

func (s *scratchDispatchTemplate) drop() error {
	ctx, cancel := context.WithDeadline(context.Background(), testwait.TeardownDeadline())
	defer cancel()
	admin, err := testdb.DatabaseURL(s.server, "postgres")
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		return fmt.Errorf("connect to the admin database: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	return testdb.Drop(ctx, conn, s.name)
}
