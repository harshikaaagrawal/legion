package pgmigrate

import (
	"context"
	"errors"
	"testing"
	"testing/fstest"
	"time"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/testpg"
)

func TestLoadAcceptsOnlyOneIdempotentConcurrentIndexDrop(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name, sql string
		admit     bool
	}{
		{"drop", "drop index concurrently if exists things_kind", true},
		{"qualified", "drop index concurrently if exists public.things_kind restrict;", true},
		{"plain", "drop index if exists things_kind", false},
		{"not idempotent", "drop index concurrently things_kind", false},
		{"cascade", "drop index concurrently if exists things_kind cascade", false},
		{"two indexes", "drop index concurrently if exists a,b", false},
		{"second statement", "drop index concurrently if exists things_kind; select 1", false},
		{"another object", "drop table if exists things", false},
	} {
		t.Run(row.name, func(t *testing.T) {
			got, err := Load(fstest.MapFS{"migrations/0001_drop.up.sql": {Data: []byte("-- pgmigrate:non-transactional\n" + row.sql)}}, "migrations")
			if row.admit {
				if err != nil || len(got) != 1 || !got[0].NonTransactional {
					t.Fatalf("Load = %+v, %v; want the concurrent drop admitted", got, err)
				}
			} else if err == nil || len(got) != 0 {
				t.Fatalf("Load = %+v, %v; want whole-set refusal", got, err)
			}
		})
	}
}

func TestCensusAdmitsConcurrentIndexDropWithoutTouchingRows(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := connect(t, ctx, testpg.URL(t))
	if _, err := conn.Exec(ctx, `create table schema_migrations(version bigint primary key);insert into schema_migrations values(1);
 create table things(kind text);insert into things values('one');create index things_kind on things(kind)`); err != nil {
		t.Fatal(err)
	}
	pending := censusOf(t, ctx, conn, []string{"-- pgmigrate:non-transactional\ndrop index concurrently if exists things_kind"})
	entry := pending[0]
	if entry.TableSizeExemption != "drop index" || len(entry.Refusals) != 0 || entry.ConcurrentIndex {
		t.Fatalf("census exemption=%q refusals=%v concurrent-build=%v", entry.TableSizeExemption, entry.Refusals, entry.ConcurrentIndex)
	}
	if !sizesATableAboveTheLimit(entry) {
		t.Fatal("census control did not size the real table above its one-byte bound")
	}
	if state := indexState(t, ctx, conn, "things_kind"); !state.Valid {
		t.Fatalf("census executed the drop: %+v", state)
	}
	var n int
	if err := conn.QueryRow(ctx, "select count(*) from things").Scan(&n); err != nil || n != 1 {
		t.Fatalf("rows after census=%d, %v; want one unchanged row", n, err)
	}
}

func TestExecNonTransactionalRetriesAnInterruptedConcurrentDrop(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	url := testpg.URL(t)
	conn := connect(t, ctx, url)
	if _, err := conn.Exec(ctx, "create table things(kind text);insert into things values('one');create index things_kind on things(kind)"); err != nil {
		t.Fatal(err)
	}
	holder := connect(t, ctx, url)
	tx, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback(context.Background()) })
	if _, err := tx.Exec(ctx, "select * from things"); err != nil {
		t.Fatal(err)
	}
	migration := Migration{Version: 2, Name: "0002_drop.up.sql", SQL: "drop index concurrently if exists things_kind", NonTransactional: true}
	short := Locking{IndexBuildTimeout: 100 * time.Millisecond, Clock: clocktest.New(time.Unix(0, 0).UTC())}
	err = short.ExecNonTransactional(ctx, conn, migration, nil)
	var timeout *LockTimeoutError
	if !errors.As(err, &timeout) {
		t.Fatalf("first drop=%v; want its snapshot wait to time out", err)
	}
	if state := indexState(t, ctx, conn, "things_kind"); !state.Index || state.Valid {
		t.Fatalf("interrupted drop left %+v; want the real INVALID index", state)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// A new boot gets a new connection and retries the unrecorded migration, not a repaired SQL copy.
	nextBoot := connect(t, ctx, url)
	if err := ExecNonTransactional(ctx, nextBoot, migration, nil); err != nil {
		t.Fatalf("retry at next boot: %v", err)
	}
	if state := indexState(t, ctx, nextBoot, "things_kind"); state != (relation{}) {
		t.Fatalf("retry left %+v; want no index", state)
	}
	if err := ExecNonTransactional(ctx, nextBoot, migration, nil); err != nil {
		t.Fatalf("retry after an unrecorded successful drop: %v", err)
	}
}
