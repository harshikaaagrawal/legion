package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/model"
)

// Each project create, POST /api/v1/projects and POST /api/v2/projects alike, inserts the
// project's row of project_rank_orders in its own transaction, naming only the key, and answers,
// and carries in project.created, the setting that row returns. Under the column's null default
// the row holds null, and the answer, the event and GET /api/v1/projects read priority_first;
// under the default board_rank_alone, set in this test's own database, the row holds
// board_rank_alone and each of them reads it, so each reads the inserted row. A row stored by
// hand for a key no project holds refuses the create, and leaves no project and no
// project.created of that key: the project's insert and the row's are one transaction.
func TestAProjectCreateInsertsItsRankOrderRow(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	routes := []struct{ path, suffix string }{{"/api/v1/projects", "1"}, {"/api/v2/projects", "2"}}

	created := func(path, key string, stored *string, want string) {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodPost, path, map[string]string{"key": key, "name": key}, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create %s at %s: status=%d body=%s", key, path, response.Code, response.Body.String())
		}
		if got := string(decodeBody[map[string]json.RawMessage](t, response)["rank_order"]); got != `"`+want+`"` {
			t.Errorf("create %s at %s answered rank_order %s, want %s", key, path, got, want)
		}
		var rows int
		var setting *string
		if err := database.Pool.QueryRow(t.Context(), `
			select count(*), max(rank_order) from project_rank_orders where project_key = $1
		`, key).Scan(&rows, &setting); err != nil {
			t.Fatalf("read %s's row of project_rank_orders: %v", key, err)
		}
		if rows != 1 || (setting == nil) != (stored == nil) || (setting != nil && *setting != *stored) {
			t.Errorf("create %s at %s left %d rows of project_rank_orders holding %q (null: %t), want one holding %q (null: %t)",
				key, path, rows, deref(setting), setting == nil, deref(stored), stored == nil)
		}
		var carried string
		if err := database.Pool.QueryRow(t.Context(), `
			select coalesce(payload->>'rank_order', 'no rank_order') from events where project_key = $1 and type = 'project.created'
		`, key).Scan(&carried); err != nil {
			t.Fatalf("read %s's project.created: %v", key, err)
		}
		if carried != want {
			t.Errorf("create %s at %s appended project.created carrying %q, want rank_order %s", key, path, carried, want)
		}
		listed := dispatchRequest(t, handler, http.MethodGet, "/api/v1/projects", nil, "alice")
		if listed.Code != http.StatusOK {
			t.Fatalf("list projects: status=%d body=%s", listed.Code, listed.Body.String())
		}
		orders := map[string]string{}
		for _, project := range decodeBody[[]model.Project](t, listed) {
			orders[project.Key] = project.RankOrder
		}
		if got, ok := orders[key]; !ok || got != want {
			t.Errorf("GET /api/v1/projects lists %s (listed: %t) with rank_order %q, want %s", key, ok, got, want)
		}
	}

	for _, route := range routes {
		created(route.path, "PLAIN"+route.suffix, nil, "priority_first")
	}

	seedExec(t, database, "a default of board_rank_alone", `alter table project_rank_orders alter column rank_order set default 'board_rank_alone'`)
	board := "board_rank_alone"
	for _, route := range routes {
		created(route.path, "BOARD"+route.suffix, &board, "board_rank_alone")
	}

	for _, route := range routes {
		key := "HELD" + route.suffix
		seedExec(t, database, "a row for a key no project holds", `insert into project_rank_orders (project_key, rank_order) values ($1, 'board_rank_alone')`, key)
		response := dispatchRequest(t, handler, http.MethodPost, route.path, map[string]string{"key": key, "name": key}, "alice")
		if code, _ := refusalOf(t, response); response.Code != http.StatusConflict || code != "PROJECT_EXISTS" {
			t.Errorf("create %s at %s over a stored row: status=%d body=%s, want 409 PROJECT_EXISTS", key, route.path, response.Code, response.Body.String())
		}
		var projects, events int
		if err := database.Pool.QueryRow(t.Context(), `
			select (select count(*) from projects where key = $1),
				(select count(*) from events where project_key = $1 and type = 'project.created')
		`, key).Scan(&projects, &events); err != nil {
			t.Fatalf("read what the refused create of %s left: %v", key, err)
		}
		if projects != 0 || events != 0 {
			t.Errorf("the refused create of %s at %s left %d projects rows and %d project.created events, want none", key, route.path, projects, events)
		}
	}
}
