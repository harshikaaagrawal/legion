package api

import (
	"context"
	"maps"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/dispatch/model"
)

// The project list at a cut answers each project's delivery-rank setting as the newest project
// event at the cut carries it, not as project_rank_orders holds it now. RANK's setting is stored
// as board_rank_alone in SQL, since no route writes it, and a gated-steps write appends a
// project.updated that carries it; after the cut the setting is stored back as priority_first in
// SQL, which appends no event. At the cut RANK answers board_rank_alone, and now priority_first.
// BARE holds the null row its create wrote and answers priority_first at the cut and now.
func TestTheProjectListAtACutAnswersTheSettingOfTheEventAtTheCut(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	createTestProject(t, handler, "RANK", "BARE")
	storeRankOrder(t, database, "RANK", "board_rank_alone")
	publishGatedSteps(t, handler, "RANK", []string{"spec"})
	if carried := string(lastProjectUpdate(t, database, "RANK")["rank_order"]); carried != `"board_rank_alone"` {
		t.Fatalf("the gated-steps write appended a project.updated carrying rank_order %s, want board_rank_alone", carried)
	}
	cut := databaseCut(t, database)
	storeRankOrder(t, database, "RANK", "priority_first")

	for _, read := range []struct {
		when string
		ctx  context.Context
		want map[string]string
	}{
		{"at the cut", asof.WithCut(t.Context(), cut), map[string]string{"RANK": "board_rank_alone", "BARE": "priority_first"}},
		{"now", t.Context(), map[string]string{"RANK": "priority_first", "BARE": "priority_first"}},
	} {
		rows, err := database.Pool.Query(read.ctx, projectListQuery)
		if err != nil {
			t.Fatalf("list the projects %s: %v", read.when, err)
		}
		projects, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.Project, error) { return scanListedProject(row) })
		if err != nil {
			t.Fatalf("list the projects %s: %v", read.when, err)
		}
		listed := make(map[string]string, len(projects))
		for _, project := range projects {
			listed[project.Key] = project.RankOrder
		}
		if !maps.Equal(listed, read.want) {
			t.Errorf("the project list %s answers the settings %v, want %v", read.when, listed, read.want)
		}
	}
}
