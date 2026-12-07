package api

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/accesslog"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/logtest"
)

// firstStartedAgo moves build's dashboard_builds row to a first start ago before the database's
// now, as a build a process first booted that long ago reads.
func firstStartedAgo(t *testing.T, database *store.Store, build string, ago time.Duration) {
	t.Helper()
	if _, err := database.Pool.Exec(context.Background(), `
		update dashboard_builds set first_started_at = now() - make_interval(secs => $2) where build = $1`,
		build, ago.Seconds()); err != nil {
		t.Fatalf("move build %q's first start back %s: %v", build, ago, err)
	}
}

// served moves build's dashboard_builds row to a last start startedAgo and a last time live leftAgo
// before the database's now, as a build whose last process started and left those long ago reads.
func served(t *testing.T, database *store.Store, build string, startedAgo, leftAgo time.Duration) {
	t.Helper()
	if _, err := database.Pool.Exec(context.Background(), `
		update dashboard_builds set last_started_at = now() - make_interval(secs => $2),
			last_live_at = now() - make_interval(secs => $3) where build = $1`,
		build, startedAgo.Seconds(), leftAgo.Seconds()); err != nil {
		t.Fatalf("move build %q's last start back %s and its last time live back %s: %v", build, startedAgo, leftAgo, err)
	}
}

// stoppedHalfway is oneSettledBuild with a rollout to build-next begun two hours ago and stopped
// halfway: build-next published and last started then, and its one process's row present until
// gone runs, which ends it as the undo of the rollout ends it. No last time live is written by
// the row itself: only the registry's delete can stamp one.
func stoppedHalfway(gone func(t *testing.T, database *store.Store, instance string)) func(*testing.T, *store.Store) {
	return func(t *testing.T, database *store.Store) {
		oneSettledBuild(t, database)
		publishBuild(t, database, "build-next", "/assets/index-next.js")
		instance := registerProcess(t, database, "build-next", 0)
		if _, err := database.Pool.Exec(context.Background(), `
			update dashboard_builds set last_started_at = now() - interval '2 hours' where build = 'build-next'`); err != nil {
			t.Fatalf("move build-next's last start back two hours: %v", err)
		}
		gone(t, database, instance)
	}
}

// liveSocketOfBuild is the rig's /ws/live address naming build as a page's socket names its own
// (contracts.LiveSocketWebBuildParam), or naming none when build is empty.
func liveSocketOfBuild(rig *liveSocketRig, build string) string {
	if build == "" {
		return rig.url
	}
	return rig.url + "?" + url.Values{contracts.LiveSocketWebBuildParam: {build}}.Encode()
}

// A page names its build on its live socket's upgrade. Once the fleet has served one build alone
// for an hour, a page of another build is told that its build is retired: Dispatch accepts the
// upgrade, so the page reads the close code, and closes the socket at once with
// contracts.LiveSocketBuildRetiredClose, which the page turns into Reload.
func TestALiveSocketOfARetiredBuildIsClosedAsRetired(t *testing.T) {
	t.Parallel()
	rig := newLiveSocketRig(t, testServerOptions{}, nil)
	oneSettledBuild(t, rig.database)

	client := openLiveSocketAt(t, gws.DefaultDialer, liveSocketOfBuild(rig, "/assets/index-old.js"), asUser("alice")).
		servedBy(rig.database).read()
	closed := client.closeError(t)
	if closed.Code != contracts.LiveSocketBuildRetiredClose || closed.Text != "build retired" {
		t.Fatalf("the socket of a retired build closed with %d %q, want %d \"build retired\"",
			closed.Code, closed.Text, contracts.LiveSocketBuildRetiredClose)
	}
	rig.sockets(t, 0)
}

// The line a socket closed as retired writes says which page was closed: web_build, the build the
// page named on its upgrade, cut as the request's own line cuts it (accesslog.Clip), beside
// live_entry, the entry chunk of the build the fleet serves. A socket that is served writes no
// such line: the live build's own, one naming no build, and one naming an entry chunk longer than
// 256 bytes, which retiredBuild never retires, so no retired page's build is long enough to cut.
func TestARetiredSocketsLineNamesItsOwnBuild(t *testing.T) {
	// Not parallel: it swaps the default logger (logtest.SetDefault).
	const retiredLine = "dispatch: live socket closed: its page's build is retired"
	records := &logtest.Recorder{}
	logtest.SetDefault(t, records)
	rig := newLiveSocketRig(t, testServerOptions{}, nil)
	oneSettledBuild(t, rig.database)
	// retiredLines is the attributes of each retirement line written so far, in order.
	retiredLines := func() []map[string]string {
		var lines []map[string]string
		for _, record := range records.Records() {
			if record.Message != retiredLine {
				continue
			}
			attributes := map[string]string{}
			record.Attrs(func(attr slog.Attr) bool {
				attributes[attr.Key] = attr.Value.String()
				return true
			})
			lines = append(lines, attributes)
		}
		return lines
	}

	for _, row := range []struct{ name, build string }{
		{"the live build's own", "/assets/index-new.js"},
		{"an entry chunk longer than 256 bytes", "/assets/index-" + strings.Repeat("x", 256) + ".js"},
		{"no build", ""},
	} {
		client := openLiveSocketAt(t, gws.DefaultDialer, liveSocketOfBuild(rig, row.build), asUser("alice")).
			servedBy(rig.database).read()
		// A served socket answers a frame it cannot read with an error frame and stays open. The
		// retirement line is written before a socket is served, so once the refusal arrives a line
		// for this socket would already be recorded.
		client.sendText(t, []byte(`{"type":"unsubscribe"}`))
		client.refusal(t, "", "INVALID_FRAME")
		if !client.open() {
			t.Fatalf("the socket of %s ended, want it served", row.name)
		}
		if lines := retiredLines(); len(lines) != 0 {
			t.Fatalf("the socket of %s wrote %d lines %q %v, want none", row.name, len(lines), retiredLine, lines)
		}
	}

	client := openLiveSocketAt(t, gws.DefaultDialer, liveSocketOfBuild(rig, "/assets/index-old.js"), asUser("alice")).
		servedBy(rig.database).read()
	if closed := client.closeError(t); closed.Code != contracts.LiveSocketBuildRetiredClose {
		t.Fatalf("the socket of a retired build closed with %d %q, want %d", closed.Code, closed.Text, contracts.LiveSocketBuildRetiredClose)
	}
	lines := retiredLines()
	if len(lines) != 1 {
		t.Fatalf("the socket of a retired build wrote %d lines %q %v, want one", len(lines), retiredLine, lines)
	}
	for _, want := range []struct{ key, value string }{
		{"live_entry", "/assets/index-new.js"},
		{"web_build", accesslog.Clip("/assets/index-old.js")},
	} {
		got, carried := lines[0][want.key]
		switch {
		case !carried:
			t.Errorf("the retirement line carries no %s, want %s=%q (it carries %v)", want.key, want.key, want.value, lines[0])
		case got != want.value:
			t.Errorf("the retirement line's %s is %q, want %q", want.key, got, want.value)
		}
	}
}

// Every other page is served as before: the live build's own, one that names a value no build's
// entry chunk spells (Vite's dev server names its build id) or one longer than any entry chunk,
// one that names none (an agent's, or a page from before pages named their build), and any page
// while two builds are live (a rolling update or a rollback), while the one live build first
// started less than an hour ago, or within an hour of the fleet last serving another build: the
// end of a rollout that kept two builds live past an hour, a rollback to a build that first
// started days ago, and the undo of a rollout stopped halfway, whose process left by deregistering
// or by dying.
func TestALiveSocketIsServedUnlessItsBuildIsRetired(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name, build string
		header      http.Header
		// arrange publishes and registers the builds the row reads.
		arrange func(t *testing.T, database *store.Store)
	}{
		{"the live build's own", "/assets/index-new.js", asUser("alice"), oneSettledBuild},
		{"an entry chunk longer than 256 bytes", "/assets/index-" + strings.Repeat("x", 256) + ".js", asUser("alice"), oneSettledBuild},
		{"a value that is no entry chunk", "1764470000000", asUser("alice"), oneSettledBuild},
		{"no build", "", asUser("alice"), oneSettledBuild},
		{"a bearer that names no build", "", withBearer("agent-token"), oneSettledBuild},
		{"two live builds", "/assets/index-old.js", asUser("alice"), func(t *testing.T, database *store.Store) {
			oneSettledBuild(t, database)
			registerProcess(t, database, "build-old", 0)
		}},
		{"a live build that first started ten minutes ago", "/assets/index-old.js", asUser("alice"), func(t *testing.T, database *store.Store) {
			oneSettledBuild(t, database)
			firstStartedAgo(t, database, "build-new", 10*time.Minute)
		}},
		{"no live process", "/assets/index-old.js", asUser("alice"), func(t *testing.T, database *store.Store) {
			publishBuild(t, database, "build-new", "/assets/index-new.js")
			publishBuild(t, database, "build-old", "/assets/index-old.js")
			firstStartedAgo(t, database, "build-new", 2*time.Hour)
			served(t, database, "build-old", 3*time.Hour, 2*time.Hour)
		}},
		{"a rollout that kept two builds live past an hour, the earlier build's last process gone ten minutes ago", "/assets/index-old.js", asUser("alice"), func(t *testing.T, database *store.Store) {
			oneSettledBuild(t, database)
			served(t, database, "build-old", 3*time.Hour, 10*time.Minute)
		}},
		{"a rollback to a build that first started days ago, the newer build's last process gone ten minutes ago", "/assets/index-old.js", asUser("alice"), func(t *testing.T, database *store.Store) {
			oneSettledBuild(t, database)
			firstStartedAgo(t, database, "build-new", 72*time.Hour)
			served(t, database, "build-old", 2*time.Hour, 10*time.Minute)
		}},
		{"another build started ten minutes ago and not yet registered", "/assets/index-old.js", asUser("alice"), func(t *testing.T, database *store.Store) {
			oneSettledBuild(t, database)
			publishBuild(t, database, "build-next", "/assets/index-next.js")
			served(t, database, "build-next", 10*time.Minute, 72*time.Hour)
		}},
		{"a rollout stopped halfway, its process deregistered just now", "/assets/index-next.js", asUser("alice"),
			stoppedHalfway(func(t *testing.T, database *store.Store, instance string) {
				if _, err := database.Pool.Exec(context.Background(),
					`delete from server_processes where instance = $1::uuid`, instance); err != nil {
					t.Fatalf("deregister build-next's process: %v", err)
				}
			})},
		{"a rollout stopped halfway, its process gone without deregistering ten minutes ago", "/assets/index-next.js", asUser("alice"),
			stoppedHalfway(func(t *testing.T, database *store.Store, instance string) {
				if _, err := database.Pool.Exec(context.Background(),
					`update server_processes set heartbeat_at = now() - interval '10 minutes' where instance = $1::uuid`, instance); err != nil {
					t.Fatalf("lapse build-next's process: %v", err)
				}
			})},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			rig := newLiveSocketRig(t, testServerOptions{}, nil)
			row.arrange(t, rig.database)
			client := openLiveSocketAt(t, gws.DefaultDialer, liveSocketOfBuild(rig, row.build), row.header).
				servedBy(rig.database).read()
			// A served socket answers a frame it cannot read with an error frame and stays open; a
			// closed one ends before any frame.
			client.sendText(t, []byte(`{"type":"unsubscribe"}`))
			client.refusal(t, "", "INVALID_FRAME")
			if !client.open() {
				t.Fatal("the socket ended, want it served")
			}
		})
	}
}

// oneSettledBuild is one live process serving build-new, which first started two hours ago, with
// build-old published beside it, last started three hours ago and last live two hours ago, as a
// deployment an hour past the end of its roll reads.
func oneSettledBuild(t *testing.T, database *store.Store) {
	t.Helper()
	publishBuild(t, database, "build-new", "/assets/index-new.js")
	publishBuild(t, database, "build-old", "/assets/index-old.js")
	registerProcess(t, database, "build-new", 0)
	firstStartedAgo(t, database, "build-new", 2*time.Hour)
	served(t, database, "build-old", 3*time.Hour, 2*time.Hour)
}
