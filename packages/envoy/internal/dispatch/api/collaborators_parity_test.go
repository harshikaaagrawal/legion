package api

import (
	"testing"
)

// TestTheCollaboratorsViewFromRoleHoldersEqualsTheRegistryView proves that the collaborators view
// that builds an issue's Legion agents from its role holders (issue_role_session_holders and its
// issue.role_holders_changed events) answers, for the same data, exactly the bodies the view that
// read them from the listener's Legion agent registry answered: for each case of
// collaboratorsParityCases, GET /api/v1/issues/{key}/collaborators and GET
// /api/v2/issues/{key}/collaborators, read whole, answer the bytes of collaboratorsParityGoldenPath.
//
// The golden names the base commit whose server answered it, and was recorded at
// goldenRecorderCommit, that base plus its recorder TestRecordTheCollaboratorsParityGoldens
// (deleted once the golden was committed), by the command its recorded_by names
// (goldenRecordCommand): over each case's same seed (seedCollaboratorsParityCase), the base's
// server read the issue's agents from a
// stand-in listener whose registry served, for that case, the entries the registry would hold,
// written out by hand by the registry's rules (each role's sessions in succession by their start,
// by role in the order of legionclaim.Roles and then by name, newest first). Each registry entry
// carried no title, since Dispatch holds no registry title, so the base named those sessions by
// the titles they stamped (delivery.ResolveSessionTitles), as the view from role holders does.
//
// Here each case runs beside the listener its row names, never the registry's stand-in. The rows
// of TestIssueCollaboratorsAskNoListener ("listener errors", "listener times out", "no listener
// configured") hold the golden the base answered beside a working listener: their equal bodies
// prove the view no longer depends on the listener, which it does not ask. Every other row runs
// beside a listener that fails the test on any request but a session lookup.
//
// On a difference the test names the case and the route and prints both bodies, indented, with
// the first line where they part.
func TestTheCollaboratorsViewFromRoleHoldersEqualsTheRegistryView(t *testing.T) {
	t.Parallel()
	var golden collaboratorsParityGolden
	readGolden(t, collaboratorsParityGoldenPath, &golden)
	t.Logf("comparing with %s, recorded at %s with %s", collaboratorsParityGoldenPath, golden.BaseCommit, golden.RecordedBy)

	tabled := map[string]bool{}
	for _, c := range collaboratorsParityCases {
		tabled[c.name] = true
		want, recorded := golden.Cases[c.name]
		if !recorded {
			t.Errorf("%s holds no bodies of case %q: record the golden again at commit %s (goldenRecordCommand)", collaboratorsParityGoldenPath, c.name, goldenRecorderCommit)
			continue
		}
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			options := testServerOptions{}
			if c.listener != nil {
				options = c.listener.serve(t)
			}
			handler, key := seedCollaboratorsParityCase(t, c, options)
			got := readCollaboratorsParityBodies(t, handler, key)
			for _, route := range []string{collaboratorsParityV1Route, collaboratorsParityV2Route} {
				body, recorded := want[route]
				if !recorded {
					t.Errorf("%s holds no body of %s for case %q", collaboratorsParityGoldenPath, route, c.name)
					continue
				}
				if got[route] != body {
					t.Errorf("case %q, %s: the view from role holders answered other bytes than the registry's view at %s: %s",
						c.name, route, golden.BaseCommit, bodyDifference(got[route], body))
				}
			}
		})
	}
	for name := range golden.Cases {
		if !tabled[name] {
			t.Errorf("%s holds case %q, which collaboratorsParityCases does not: a row was dropped or renamed", collaboratorsParityGoldenPath, name)
		}
	}
}
