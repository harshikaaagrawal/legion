package gcp_test

import (
	"maps"
	"slices"
	"testing"

	"github.com/pulumi/pulumi/sdk/v3/go/common/resource"
	"github.com/pulumi/pulumi/sdk/v3/go/property"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"
	pulumirpc "github.com/pulumi/pulumi/sdk/v3/proto/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/sjawhar/envoy/infra/gcp"
	"github.com/sjawhar/envoy/infra/internal/pulumitest"
)

// dispatchSeedUIDGrants are the NATS seed's two grants by uid, which natsSeedGrantsByUid false
// leaves out. dispatchAdmissionChildren are the seven children callerOwnsNetworkAdmissionAndSeedIam
// leaves out: the Cloud Router and its Cloud NAT, the private services peering, and the NATS seed's
// two grants by name and two by uid. Each is named as production's render and the default golden
// name it.
var (
	dispatchSeedUIDGrants = []dispatchResourceName{
		{accessorType, "example-dispatch-nats-seed-uid-accessor"},
		{accessorType, "example-dispatch-listener-nats-seed-uid-accessor"},
	}
	dispatchAdmissionChildren = slices.Concat([]dispatchResourceName{
		{routerType, "example-dispatch"},
		{routerNatType, "example-dispatch"},
		{connectionType, "example-dispatch-services"},
		{accessorType, "example-dispatch-nats-seed-accessor"},
		{accessorType, "example-dispatch-listener-nats-seed-accessor"},
	}, dispatchSeedUIDGrants)
)

// dispatchReplicasPlanted is the one step a control's planted replicas change makes beside a switch:
// the app Deployment changed in its spec, and in nothing else.
var dispatchReplicasPlanted = map[dispatchResourceName]dispatchPlanStep{
	{deploymentType, "example-dispatch"}: {op: stepChanged, differ: []string{"inputs.spec"}},
}

// prodRenderDispatchShapes are production's gcp:Dispatch calls, in prodRenderShapes' order.
func prodRenderDispatchShapes() []prodRenderShape {
	return slices.DeleteFunc(prodRenderShapes(), func(shape prodRenderShape) bool {
		return shape.typ != dispatchType
	})
}

// prodRenderDispatchRun constructs shape through the plugin, as production's render does
// (prodRenderConstruct), with inputs set on a copy of its inputs and priorityClassName taken out,
// and answers the run's mocks. So the run is production's call less that one input:
// dispatchPlanRequests refuses a read, and the PriorityClass is the one read production's call
// makes.
func prodRenderDispatchRun(t *testing.T, shape prodRenderShape, inputs map[string]property.Value) *pulumitest.Mocks {
	t.Helper()
	shape.inputs = maps.Clone(shape.inputs)
	delete(shape.inputs, "priorityClassName")
	maps.Copy(shape.inputs, inputs)
	engine := newProdRenderEngine()
	_, err := prodRenderConstruct(t, engine, shape)
	require.NoError(t, err)
	return engine.mocks
}

// dispatchRegisteredOf is each of names that the run m registers.
func dispatchRegisteredOf(m *pulumitest.Mocks, names []dispatchResourceName) []dispatchResourceName {
	var registered []dispatchResourceName
	for _, r := range m.Registrations() {
		if slices.Contains(names, dispatchResourceName{r.Type, r.Name}) {
			registered = append(registered, dispatchResourceName{r.Type, r.Name})
		}
	}
	return registered
}

// dispatchLeftOut is first's requests as they are once leftOut is left out: without the requests of
// leftOut, and every other request without leftOut's URNs among its dependencies and its property
// dependencies. first itself is left as it is.
func dispatchLeftOut(first map[dispatchPlanKey]*pulumirpc.RegisterResourceRequest, leftOut []dispatchResourceName) map[dispatchPlanKey]*pulumirpc.RegisterResourceRequest {
	gone := map[string]bool{}
	for key := range first {
		if slices.Contains(leftOut, dispatchResourceName{key.typ, key.name}) {
			parent := resource.URN(key.parent)
			gone[prodRenderURN(parent.Stack(), parent.Project(), key.parent, key.typ, key.name)] = true
		}
	}
	notGone := func(urns []string) []string {
		return slices.DeleteFunc(slices.Clone(urns), func(urn string) bool { return gone[urn] })
	}
	want := map[dispatchPlanKey]*pulumirpc.RegisterResourceRequest{}
	for key, request := range first {
		if slices.Contains(leftOut, dispatchResourceName{key.typ, key.name}) {
			continue
		}
		request = proto.Clone(request).(*pulumirpc.RegisterResourceRequest)
		request.Dependencies = notGone(request.GetDependencies())
		for _, deps := range request.GetPropertyDependencies() {
			deps.Urns = notGone(deps.GetUrns())
		}
		want[key] = request
	}
	return want
}

// dispatchLeftOutStepsOf is every step of the plan from first's requests, with leftOut left out
// (dispatchLeftOut), to second's (dispatchPlanOf), but its same steps, by type and name: empty is
// second registering exactly what first does, less leftOut and any dependency on it. A resource of
// leftOut that second registers is a create; a survivor that still names one of leftOut, or that
// changes in anything, a change, with the fields that differ.
func dispatchLeftOutStepsOf(t *testing.T, first, second map[dispatchPlanKey]*pulumirpc.RegisterResourceRequest, leftOut []dispatchResourceName) map[dispatchResourceName]dispatchPlanStep {
	t.Helper()
	steps := map[dispatchResourceName]dispatchPlanStep{}
	for key, step := range dispatchPlanOf(t, dispatchLeftOut(first, leftOut), second) {
		if step.op == stepSame {
			continue
		}
		name := dispatchResourceName{key.typ, key.name}
		_, twice := steps[name]
		require.False(t, twice, "%v registers under two parents", name)
		steps[name] = step
	}
	return steps
}

// dispatchLeftOutSteps is dispatchLeftOutStepsOf between two runs.
func dispatchLeftOutSteps(t *testing.T, before, after *pulumitest.Mocks, leftOut []dispatchResourceName) map[dispatchResourceName]dispatchPlanStep {
	t.Helper()
	return dispatchLeftOutStepsOf(t, dispatchPlanRequests(t, before), dispatchPlanRequests(t, after), leftOut)
}

// requireStaleDependenciesCaught is the control for a dependency left behind: base's own requests
// less the resources of leftOut, every other request kept whole, so each survivor that depended on
// one still names it. The comparison must report each survivor stale names, and only those, as a
// change in its dependencies alone.
func requireStaleDependenciesCaught(t *testing.T, base *pulumitest.Mocks, leftOut, stale []dispatchResourceName) {
	t.Helper()
	first := dispatchPlanRequests(t, base)
	kept := maps.Clone(first)
	maps.DeleteFunc(kept, func(key dispatchPlanKey, _ *pulumirpc.RegisterResourceRequest) bool {
		return slices.Contains(leftOut, dispatchResourceName{key.typ, key.name})
	})
	want := map[dispatchResourceName]dispatchPlanStep{}
	for _, name := range stale {
		want[name] = dispatchPlanStep{op: stepChanged, differ: []string{"dependencies"}}
	}
	require.Equal(t, want, dispatchLeftOutStepsOf(t, first, kept, leftOut),
		"control: each survivor that still names a left-out resource is reported, by its dependencies alone")
}

// The survivors that depend on the switches' children: the Cloud SQL instance on the peering, and
// each Deployment that mounts the seed on its account's grants.
var (
	dispatchSQLInstance      = dispatchResourceName{sqlInstanceType, "example-dispatch"}
	dispatchAppDeployment    = dispatchResourceName{deploymentType, "example-dispatch"}
	dispatchListenerDeploy   = dispatchResourceName{deploymentType, "example-dispatch-listener"}
	dispatchSeedDeployments  = []dispatchResourceName{dispatchAppDeployment, dispatchListenerDeploy}
	dispatchAdmissionWaiters = []dispatchResourceName{dispatchSQLInstance, dispatchAppDeployment, dispatchListenerDeploy}
)

// natsSeedGrantsByUid false, over the plugin's Construct on production's calls less
// priorityClassName (prodRenderDispatchRun), leaves out the NATS seed's two grants by uid and
// registers every other resource exactly as the default does, each Deployment losing only its
// dependency on its account's grant by uid; true is the default, request for request. Three
// controls: the default registers both grants; a run that keeps the Deployments' dependencies on
// the two grants reports exactly those two Deployments (requireStaleDependenciesCaught); and with
// the app's replicas planted at 2 beside the switch the one step is the app Deployment's change,
// in its spec and nothing else.
func TestDispatchNatsSeedGrantsByUidFalseLeavesOutTheTwoGrantsByUID(t *testing.T) {
	t.Parallel()
	for _, shape := range prodRenderDispatchShapes() {
		t.Run(shape.shape, func(t *testing.T) {
			base := prodRenderDispatchRun(t, shape, nil)
			require.Len(t, dispatchRegisteredOf(base, dispatchSeedUIDGrants), 2, "the default registers both grants by uid")
			requireStaleDependenciesCaught(t, base, dispatchSeedUIDGrants, dispatchSeedDeployments)
			off := prodRenderDispatchRun(t, shape, map[string]property.Value{"natsSeedGrantsByUid": property.New(false)})
			require.Empty(t, dispatchLeftOutSteps(t, base, off, dispatchSeedUIDGrants))
			on := prodRenderDispatchRun(t, shape, map[string]property.Value{"natsSeedGrantsByUid": property.New(true)})
			require.Empty(t, dispatchLeftOutSteps(t, base, on, nil), "true registers what unset does")

			planted := prodRenderDispatchRun(t, shape, map[string]property.Value{
				"natsSeedGrantsByUid": property.New(false), "replicas": prodRenderInt(2),
			})
			require.Equal(t, dispatchReplicasPlanted, dispatchLeftOutSteps(t, base, planted, dispatchSeedUIDGrants),
				"control: the planted replicas change is the one step")
		})
	}
}

// callerOwnsNetworkAdmissionAndSeedIam, over the plugin's Construct on production's calls less
// priorityClassName (prodRenderDispatchRun), leaves out all seven of its children (the Router, the
// RouterNat, the Connection, and the NATS seed's two grants by name and two by uid), whatever
// natsSeedGrantsByUid says, and registers every other resource exactly as the default does, less
// any dependency on the seven: the Cloud SQL instance waits for no peering and no Deployment for a
// seed grant. false is the default. Three controls: the default registers all seven; a run that
// keeps the instance's and the Deployments' dependencies on them reports exactly those three
// (requireStaleDependenciesCaught); and with the app's replicas planted at 2 the one step is the
// app Deployment's change, in its spec and nothing else.
func TestDispatchCallerOwnedAdmissionLeavesOutTheSevenChildren(t *testing.T) {
	t.Parallel()
	for _, shape := range prodRenderDispatchShapes() {
		t.Run(shape.shape, func(t *testing.T) {
			base := prodRenderDispatchRun(t, shape, nil)
			require.Len(t, dispatchRegisteredOf(base, dispatchAdmissionChildren), 7, "the default registers all seven")
			requireStaleDependenciesCaught(t, base, dispatchAdmissionChildren, dispatchAdmissionWaiters)
			for _, row := range []struct {
				name   string
				inputs map[string]property.Value
			}{
				{"natsSeedGrantsByUid unset", nil},
				{"natsSeedGrantsByUid true", map[string]property.Value{"natsSeedGrantsByUid": property.New(true)}},
				{"natsSeedGrantsByUid false", map[string]property.Value{"natsSeedGrantsByUid": property.New(false)}},
			} {
				t.Run(row.name, func(t *testing.T) {
					inputs := map[string]property.Value{"callerOwnsNetworkAdmissionAndSeedIam": property.New(true)}
					maps.Copy(inputs, row.inputs)
					require.Empty(t, dispatchLeftOutSteps(t, base, prodRenderDispatchRun(t, shape, inputs), dispatchAdmissionChildren))
				})
			}
			off := prodRenderDispatchRun(t, shape, map[string]property.Value{"callerOwnsNetworkAdmissionAndSeedIam": property.New(false)})
			require.Empty(t, dispatchLeftOutSteps(t, base, off, nil), "false registers what unset does")

			planted := prodRenderDispatchRun(t, shape, map[string]property.Value{
				"callerOwnsNetworkAdmissionAndSeedIam": property.New(true), "replicas": prodRenderInt(2),
			})
			require.Equal(t, dispatchReplicasPlanted, dispatchLeftOutSteps(t, base, planted, dispatchAdmissionChildren),
				"control: the planted replicas change is the one step")
		})
	}
}

// Beside the component's other modes, on the mock engine: each switch registers what the same
// arguments register without it, request for request (inputs, dependencies and every option), less
// those of its children that they register and any dependency on them. existingDatabaseInstance
// registers no instance to wait for the peering, regionalNetwork false no Router or RouterNat, and
// natsAudience no seed grant, so each mode leaves out only what it had; natsSeedGrantsByUid false
// changes nothing beside natsAudience. Three controls in each row: the count of the switch's
// children the mode registers without it, so a mode in which the comparison had nothing to remove
// is visible; where it has some, a run keeping the dependencies on them, which must report exactly
// the survivors that depend on them in that mode (requireStaleDependenciesCaught); and the app's
// replicas planted at 2 beside the switch, whose one step must be the app Deployment's change, in
// its spec and nothing else.
func TestDispatchAdmissionSwitchesInEveryMode(t *testing.T) {
	t.Parallel()
	regionalOff := func() *gcp.DispatchArgs { return existingClusterRegionalNetworkArgs(false) }
	for _, mode := range []struct {
		name                         string
		args                         func() *gcp.DispatchArgs
		admissionChildren, uidGrants int
		// The survivors that depend on the admission children in this mode.
		admissionWaiters []dispatchResourceName
	}{
		{"the default", dispatchArgs, 7, 2, dispatchAdmissionWaiters},
		{"existingCluster", existingClusterArgs, 7, 2, dispatchAdmissionWaiters},
		{"existingCluster with regionalNetwork false", regionalOff, 5, 2, dispatchAdmissionWaiters},
		{"existingDatabaseInstance", existingDatabaseInstanceArgs, 7, 2, dispatchSeedDeployments},
		{"natsAudience", dispatchServiceIdentityArgs, 3, 0, []dispatchResourceName{dispatchSQLInstance}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			base := runDispatchForPlan(t, mode.args())
			for _, row := range []struct {
				name     string
				set      func(*gcp.DispatchArgs)
				children []dispatchResourceName
				count    int
				waiters  []dispatchResourceName
			}{
				{"callerOwnsNetworkAdmissionAndSeedIam", func(a *gcp.DispatchArgs) { a.CallerOwnsNetworkAdmissionAndSeedIam = true }, dispatchAdmissionChildren, mode.admissionChildren, mode.admissionWaiters},
				{"natsSeedGrantsByUid false", func(a *gcp.DispatchArgs) { a.NatsSeedGrantsByUid = pulumi.BoolRef(false) }, dispatchSeedUIDGrants, mode.uidGrants, dispatchSeedDeployments},
			} {
				t.Run(row.name, func(t *testing.T) {
					require.Len(t, dispatchRegisteredOf(base, row.children), row.count, "the mode registers %d of the switch's children without it", row.count)
					if row.count > 0 {
						requireStaleDependenciesCaught(t, base, row.children, row.waiters)
					}
					variant := func(plant func(*gcp.DispatchArgs)) *pulumitest.Mocks {
						args := mode.args()
						row.set(args)
						if plant != nil {
							plant(args)
						}
						return runDispatchForPlan(t, args)
					}
					require.Empty(t, dispatchLeftOutSteps(t, base, variant(nil), row.children))
					planted := variant(func(a *gcp.DispatchArgs) { a.Replicas = pulumi.IntRef(2) })
					require.Equal(t, dispatchReplicasPlanted, dispatchLeftOutSteps(t, base, planted, row.children),
						"control: the planted replicas change is the one step")
				})
			}
		})
	}
}

// The two outputs a consumer that grants the NATS seed itself names the pods by: serviceAccountUid,
// the app's account's uid, and listenerServiceAccountUid, the listener's, each the uid its
// ServiceAccount answers, by default and with callerOwnsNetworkAdmissionAndSeedIam alike. With
// natsAudience no pod mounts the seed, and the listener's is "", the value clusterOnly gives the
// outputs Dispatch decides; its account answering no uid then fails nothing, since nothing reads it
// (TestDispatchRunsByItsServiceIdentity).
func TestConstructOutputsBothServiceAccountUids(t *testing.T) {
	t.Parallel()
	owned := dispatchConstructBaseInputs()
	owned["callerOwnsNetworkAdmissionAndSeedIam"] = property.New(true)
	token := dispatchConstructBaseInputs()
	delete(token, "natsSeedSecret")
	token["natsAudience"] = property.New(dispatchNatsAudience)
	for _, row := range []struct {
		name     string
		inputs   map[string]property.Value
		listener string
	}{
		{"the default", dispatchConstructBaseInputs(), mockServiceAccountUID("example-dispatch-listener")},
		{"callerOwnsNetworkAdmissionAndSeedIam", owned, mockServiceAccountUID("example-dispatch-listener")},
		{"natsAudience", token, ""},
	} {
		t.Run(row.name, func(t *testing.T) {
			_, response, err := constructDispatch(t, row.inputs, false)
			require.NoError(t, err)
			for output, want := range map[string]string{
				"serviceAccountUid":         mockServiceAccountUID("example-dispatch"),
				"listenerServiceAccountUid": row.listener,
			} {
				value, ok := response.State.GetOk(output)
				require.True(t, ok, "%s is in the state", output)
				require.False(t, value.Secret(), output)
				require.Equal(t, want, value.AsString(), output)
			}
		})
	}
}
