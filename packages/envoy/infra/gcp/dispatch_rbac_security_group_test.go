package gcp_test

import (
	"strings"
	"testing"

	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/infra/gcp"
	"github.com/sjawhar/envoy/infra/internal/pulumitest"
)

// exampleRbacSecurityGroup is the security group the tests set: gke-security-groups@ and a domain,
// the one shape of name GKE takes for Google Groups for RBAC.
const exampleRbacSecurityGroup = "gke-security-groups@example.com"

// dispatchRbacSecurityGroupMode is one of the two modes that make the cluster rbacSecurityGroup
// configures: its fixture, with the input unset; the run its program makes; and the providers that
// program declares, which are all that registers when the component is refused.
type dispatchRbacSecurityGroupMode struct {
	name      string
	args      func() *gcp.DispatchArgs
	run       func(*testing.T, *gcp.DispatchArgs) (*pulumitest.Mocks, error)
	providers []string
}

// dispatchRbacDefaultMode is the default mode, whose program declares the gcp, random and
// tailscale providers, and dispatchRbacClusterOnlyMode is clusterOnly, whose program declares the
// gcp provider alone (runDispatchClusterOnly).
var (
	dispatchRbacDefaultMode = dispatchRbacSecurityGroupMode{
		name: "the default mode",
		args: dispatchArgs,
		run: func(t *testing.T, args *gcp.DispatchArgs) (*pulumitest.Mocks, error) {
			t.Helper()
			return runDispatch(t, args, true)
		},
		providers: []string{gcpProviderType, randomProviderType, tailscaleProviderType},
	}
	dispatchRbacClusterOnlyMode = dispatchRbacSecurityGroupMode{
		name:      "clusterOnly",
		args:      dispatchClusterOnlyArgs,
		run:       runDispatchClusterOnly,
		providers: []string{gcpProviderType},
	}
	// dispatchRbacModes is both modes, for the tests that hold each to the same rule.
	dispatchRbacModes = []dispatchRbacSecurityGroupMode{dispatchRbacDefaultMode, dispatchRbacClusterOnlyMode}
)

// rbacSecurityGroup reaches the cluster the component makes as its
// authenticatorGroupsConfig.securityGroup, in the default mode and under clusterOnly alike, since
// both make that cluster: it is what lets a RoleBinding's Group subject name a Google group nested
// in gke-security-groups. The resolver takes the value, and m.One holds each run to one Cluster.
func TestDispatchSetsTheRbacSecurityGroup(t *testing.T) {
	t.Parallel()
	for _, mode := range dispatchRbacModes {
		t.Run(mode.name, func(t *testing.T) {
			args := mode.args()
			args.RbacSecurityGroup = pulumi.StringRef(exampleRbacSecurityGroup)
			_, err := gcp.ResolveDispatch(args)
			require.NoError(t, err)
			m, err := mode.run(t, args)
			require.NoError(t, err)
			cluster := m.One(t, clusterType).Inputs.Mappable()
			require.Equal(t, map[string]any{"securityGroup": exampleRbacSecurityGroup}, cluster["authenticatorGroupsConfig"])
		})
	}
}

// rbacSecurityGroup is refused, by the resolver and before anything registers, as a
// core.InputError naming it: beside existingCluster, which replaces the cluster the input
// configures with one the component neither makes nor changes; and for any value but
// gke-security-groups@ followed by a lowercase domain name of two labels or more, since GKE takes
// no other name: another group's address, the prefix with no domain, a domain of one label, a
// domain with an uppercase letter, and a value with surrounding whitespace, which the rule refuses
// because it judges the value as written. The rule rides on dispatchDomainShape, which the sign-in
// domain rule owns, so the uppercase and whitespace rows hold rbacSecurityGroup's own boundary
// should that pattern or dispatchDomainShaped change. The last row holds clusterOnly to the same
// rule. Each engine run declares the providers its mode's program does, and those alone register.
func TestDispatchRefusesTheRbacSecurityGroup(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name  string
		mode  dispatchRbacSecurityGroupMode
		args  func() *gcp.DispatchArgs
		group string
		want  string
	}{
		{"beside existingCluster", dispatchRbacDefaultMode, existingClusterArgs, exampleRbacSecurityGroup,
			"rbacSecurityGroup configures the cluster the component makes, which existingCluster replaces with a cluster the component does not make"},
		{"another group's address", dispatchRbacDefaultMode, dispatchArgs, "private-acme-members@example.com",
			`rbacSecurityGroup "private-acme-members@example.com" must be gke-security-groups@ followed by a lowercase domain name`},
		{"the prefix with no domain", dispatchRbacDefaultMode, dispatchArgs, "gke-security-groups@",
			`rbacSecurityGroup "gke-security-groups@" must be gke-security-groups@ followed by a lowercase domain name`},
		{"a domain of one label", dispatchRbacDefaultMode, dispatchArgs, "gke-security-groups@example",
			`rbacSecurityGroup "gke-security-groups@example" must be gke-security-groups@ followed by a lowercase domain name`},
		{"an uppercase domain", dispatchRbacDefaultMode, dispatchArgs, "gke-security-groups@Example.com",
			`rbacSecurityGroup "gke-security-groups@Example.com" must be gke-security-groups@ followed by a lowercase domain name`},
		{"a trailing space", dispatchRbacDefaultMode, dispatchArgs, "gke-security-groups@example.com ",
			`rbacSecurityGroup "gke-security-groups@example.com " must be gke-security-groups@ followed by a lowercase domain name`},
		{"another group's address under clusterOnly", dispatchRbacClusterOnlyMode, dispatchClusterOnlyArgs, "private-acme-members@example.com",
			`rbacSecurityGroup "private-acme-members@example.com" must be gke-security-groups@ followed by a lowercase domain name`},
	} {
		t.Run(row.name, func(t *testing.T) {
			args := row.args()
			args.RbacSecurityGroup = pulumi.StringRef(row.group)
			_, err := gcp.ResolveDispatch(args)
			require.ErrorContains(t, err, row.want)
			requireInputError(t, err, "rbacSecurityGroup")
			m, err := row.mode.run(t, args)
			require.ErrorContains(t, err, "envoy-infra:gcp:Dispatch example-dispatch: "+row.want)
			require.ElementsMatch(t, row.mode.providers, m.Types(), "the program's own providers registered and nothing of the component's")
		})
	}
}

// Unset, rbacSecurityGroup puts no authenticatorGroupsConfig in the Cluster's inputs at all, in
// either mode, rather than an empty one.
func TestDispatchRendersNoRbacSecurityGroupWhenUnset(t *testing.T) {
	t.Parallel()
	for _, mode := range dispatchRbacModes {
		t.Run(mode.name, func(t *testing.T) {
			m, err := mode.run(t, mode.args())
			require.NoError(t, err)
			_, ok := m.One(t, clusterType).Inputs["authenticatorGroupsConfig"]
			require.False(t, ok, "the cluster carries authenticatorGroupsConfig with rbacSecurityGroup unset")
		})
	}
}

// A stack whose cluster exists sets rbacSecurityGroup: the component's own Cluster is the one
// registration that changes, in authenticatorGroupsConfig alone, and every other registration of
// either run is the same, the program's own providers, the network half and, in the default mode,
// the database half and every Kubernetes object among them, so nothing is created or deleted. The
// Cluster differs in propertyDependencies.authenticatorGroupsConfig beside the input, since the
// SDK sends a dependency list, here an empty one, for every input it sends. A changed step is an
// update or a replace to the derivation (deriveDispatchPlan), which runs no provider's diff. Both
// modes make the cluster, so both are held.
func TestDispatchRbacSecurityGroupChangesOnlyTheCluster(t *testing.T) {
	t.Parallel()
	cluster := dispatchPlanKey{clusterType, "example-dispatch", dispatchURN}
	want := dispatchPlanStep{op: stepChanged, differ: []string{"inputs.authenticatorGroupsConfig", "propertyDependencies.authenticatorGroupsConfig"}}
	for _, mode := range dispatchRbacModes {
		t.Run(mode.name, func(t *testing.T) {
			before, after := mode.args(), mode.args()
			after.RbacSecurityGroup = pulumi.StringRef(exampleRbacSecurityGroup)
			plan := deriveDispatchPlan(t, before, after)
			lines := plan.lines()
			for _, line := range lines {
				t.Log(line)
			}
			printed := strings.Join(lines, "\n")
			require.Equal(t, want, plan[cluster], "the Cluster's step; the derived plan, by type, name and parent:\n%s", printed)
			for key, step := range plan {
				if key != cluster {
					require.Equal(t, stepSame, step.op, "%s %s parent=%s; the derived plan, by type, name and parent:\n%s", key.typ, key.name, key.parent, printed)
				}
			}
		})
	}
}
