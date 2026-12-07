package api

import (
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestANewGenerationTheRouteRecordsIsTheProgramsCurrentDeploy: a config-only roll at a new
// generation whose deployed_at is before the current deploy's (a sender's clock behind another's)
// is either refused, as a deploy with no generation is (409 DEPLOY_NOT_NEWEST), or recorded as the
// program's current deploy. A 201 that leaves the older generation current opens no observation
// window: both GET routes and markNotCounted read the older deploy.
func TestANewGenerationTheRouteRecordsIsTheProgramsCurrentDeploy(t *testing.T) {
	t.Parallel()
	for _, version := range deployVersions {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			rig := newAfterMergeRig(t)
			first, _ := postGenerationDeploy(t, rig.handler, version, generationBody("renderer", afterMergeC1, 1, "config-a"), http.StatusCreated)
			roll := generationBody("renderer", afterMergeC1, 2, "config-b")
			roll["deployed_at"] = first.DeployedAt.Add(-10 * time.Minute)
			response := dispatchRequest(t, rig.handler, http.MethodPost, "/api/"+version+"/deploys", roll, "alice")
			switch response.Code {
			case http.StatusConflict:
				if !strings.Contains(response.Body.String(), "DEPLOY_NOT_NEWEST") || deployRows(t, rig) != 1 {
					t.Fatalf("the roll answered %s with %d rows, want DEPLOY_NOT_NEWEST and the one deploy", response.Body, deployRows(t, rig))
				}
			case http.StatusCreated:
				for _, read := range deployVersions {
					current := currentGenerationDeploys(t, rig.handler, read)
					if len(current) != 1 || current[0].Generation == nil || *current[0].Generation != 2 {
						listed := make([]string, len(current))
						for index, deploy := range current {
							generation := "none"
							if deploy.Generation != nil {
								generation = strconv.FormatInt(*deploy.Generation, 10)
							}
							listed[index] = "deploy " + strconv.FormatInt(deploy.ID, 10) + " at generation " + generation
						}
						t.Fatalf("POST /api/%s/deploys answered 201 for generation 2, and GET /api/%s/deploys reads %v as the current deploy, want generation 2",
							version, read, listed)
					}
				}
			default:
				t.Fatalf("the roll answered HTTP %d %s, want 201 or 409", response.Code, response.Body)
			}
		})
	}
}
