package testdb

import (
	"context"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/testwait"
)

// reconnectAfterTerminate is the tracer of the connection Drop runs on. Once the first statement
// that calls pg_terminate_backend has ended, and before Drop sends its next statement, it opens a
// client session on the database being dropped and holds it, as a pool still in use opens a new
// connection once its old ones were ended. It opens that one session and no other (opened).
type reconnectAfterTerminate struct {
	databaseURL string
	mu          sync.Mutex
	last        string
	held        *pgx.Conn
	err         error
	opened      bool
}

func (r *reconnectAfterTerminate) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.last = data.SQL
	return ctx
}

func (r *reconnectAfterTerminate) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.opened || data.Err != nil || !strings.Contains(r.last, "pg_terminate_backend") {
		return
	}
	r.opened = true
	r.held, r.err = pgx.Connect(ctx, r.databaseURL)
}

// A client session that connects between one terminate and drop pair, after Drop has ended the
// database's client sessions and before its drop runs, does not keep the database on the server:
// that drop waits for the session, fails with 55006, and a later attempt of Drop ends the session
// and drops the database. The tracer opens that one session. Control: make Drop return the 55006
// answer rather than try again, and Drop fails here with the database still on the server.
func TestDropDropsADatabaseAClientReconnectsToBetweenItsStatements(t *testing.T) {
	t.Parallel()
	admin := testServer(t)
	ctx := testwait.Context(t)
	server, err := url.Parse(admin)
	if err != nil {
		t.Fatal("the test server's URL does not parse")
	}
	name, err := NewDatabaseName("testdb_drop_reconnect")
	if err != nil {
		t.Fatal(err)
	}
	setup, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatalf("connect to the test server at %s: %v", server.Host, err)
	}
	t.Cleanup(func() { setup.Close(context.Background()) })
	adminExec(t, setup, server.Host, "create database "+name+" strategy file_copy")
	t.Cleanup(func() { adminExec(t, setup, server.Host, "drop database if exists "+name+" with (force)") })
	adminExec(t, setup, server.Host, WithoutJIT(name))

	tracer := &reconnectAfterTerminate{databaseURL: DatabaseURL(*server, name)}
	config, err := pgx.ParseConfig(admin)
	if err != nil {
		t.Fatal("the test server's URL does not parse as a pgx config")
	}
	config.Tracer = tracer
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatalf("connect to the test server at %s: %v", server.Host, err)
	}
	defer conn.Close(context.Background())

	dropErr := Drop(ctx, conn, name)
	if tracer.held != nil {
		defer tracer.held.Close(context.Background())
	}
	if tracer.err != nil && !strings.Contains(tracer.err.Error(), "does not exist") {
		t.Fatalf("open the session between Drop's statements: %v", tracer.err)
	}
	if dropErr != nil {
		t.Errorf("Drop failed while a client session started between its statements: %v", dropErr)
	}
	var left int
	if err := conn.QueryRow(ctx, "select count(*) from pg_database where datname = $1", name).Scan(&left); err != nil {
		t.Fatalf("read pg_database: %v", err)
	}
	if left != 0 {
		t.Errorf("the database %s is still on the server after Drop", name)
	}
}
