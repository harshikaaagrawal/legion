package gcp_test

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/pulumi/pulumi/sdk/v3/go/property"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/infra/gcp"
	"github.com/sjawhar/envoy/infra/internal/pulumitest"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/conflicts/conflictstest"
)

// The merge-group cancel's fixture: a cancel App whose ids, Secret and key all differ from the
// App's (setApp, setConstructApp), so a variable rendered from the wrong App fails, and two
// workflows, the second with a repository in capitals and a .yml file, which render as given.
const (
	dispatchCancelAppClientID  = "example-cancel-app-client-id"
	dispatchCancelAppID        = "654321"
	dispatchCancelAppKeySecret = "example-cancel-app-key"
	dispatchCancelAppKeyKey    = "private-key.pem"
)

var dispatchMergeGroupCancels = []string{"acme/widgets/ci.yaml", "Acme/Gadgets/merge-queue.yml"}

// dispatchCancelAppGroup is the cancel App's four inputs, each set to the fixture's value, in the
// order the resolver names them.
var dispatchCancelAppGroup = []dispatchInput{
	{"cancelAppClientId", func(a *gcp.DispatchArgs) { a.CancelAppClientId = dispatchCancelAppClientID }},
	{"cancelAppId", func(a *gcp.DispatchArgs) { a.CancelAppId = dispatchCancelAppID }},
	{"cancelAppPrivateKeySecretName", func(a *gcp.DispatchArgs) { a.CancelAppPrivateKeySecretName = dispatchCancelAppKeySecret }},
	{"cancelAppPrivateKeySecretKey", func(a *gcp.DispatchArgs) { a.CancelAppPrivateKeySecretKey = dispatchCancelAppKeyKey }},
}

// setMergeGroupCancel sets mergeGroupCancels and the cancel App's four inputs.
func setMergeGroupCancel(a *gcp.DispatchArgs) {
	a.MergeGroupCancels = slices.Clone(dispatchMergeGroupCancels)
	for _, in := range dispatchCancelAppGroup {
		in.set(a)
	}
}

// setConstructMergeGroupCancel is setMergeGroupCancel as Construct inputs, under their schema
// names.
func setConstructMergeGroupCancel(inputs map[string]property.Value) {
	inputs["mergeGroupCancels"] = stringArray(dispatchMergeGroupCancels...)
	inputs["cancelAppClientId"] = property.New(dispatchCancelAppClientID)
	inputs["cancelAppId"] = property.New(dispatchCancelAppID)
	inputs["cancelAppPrivateKeySecretName"] = property.New(dispatchCancelAppKeySecret)
	inputs["cancelAppPrivateKeySecretKey"] = property.New(dispatchCancelAppKeyKey)
}

// dispatchCancelEnv is what the fixture's merge-group cancel renders, as containerEnv indexes it:
// the list joined with commas, in order and as given, the cancel App's two ids, and its key as a
// reference to the Secret's key, never a value.
var dispatchCancelEnv = map[string]any{
	"DISPATCH_MERGE_GROUP_CANCELS":  "acme/widgets/ci.yaml,Acme/Gadgets/merge-queue.yml",
	"DISPATCH_CANCEL_APP_CLIENT_ID": dispatchCancelAppClientID,
	"DISPATCH_CANCEL_APP_ID":        dispatchCancelAppID,
	"DISPATCH_CANCEL_APP_PEM_B64":   map[string]any{"name": dispatchCancelAppKeySecret, "key": dispatchCancelAppKeyKey},
}

// dispatchAppEnv is what the App's own inputs render as setConstructApp sets them.
var dispatchAppEnv = map[string]any{
	"DISPATCH_APP_CLIENT_ID": "example-app-client-id",
	"DISPATCH_APP_ID":        "123456",
	"DISPATCH_APP_PEM_B64":   map[string]any{"name": "example-app-key", "key": "private-key.b64"},
}

// isCancelEnv reports whether name is one of the merge-group cancel's variables.
func isCancelEnv(name string) bool {
	_, ok := dispatchCancelEnv[name]
	return ok
}

func TestDispatchRendersMergeGroupCancelCredentials(t *testing.T) {
	t.Parallel()
	render := func(t *testing.T, edits ...func(map[string]property.Value)) *pulumitest.Mocks {
		t.Helper()
		inputs := dispatchConstructBaseInputs()
		for _, edit := range edits {
			edit(inputs)
		}
		m, _, err := constructDispatch(t, inputs, false)
		require.NoError(t, err)
		return m
	}
	requireEnv := func(t *testing.T, env, want map[string]any) {
		t.Helper()
		for name, value := range want {
			require.Equal(t, value, env[name], name)
		}
	}
	without := render(t, setConstructApp)

	t.Run("unset", func(t *testing.T) {
		env := appEnv(t, without)
		for name := range dispatchCancelEnv {
			require.NotContains(t, env, name)
		}
		requireEnv(t, env, dispatchAppEnv)
	})

	t.Run("set beside the App", func(t *testing.T) {
		with := render(t, setConstructApp, setConstructMergeGroupCancel)
		env := appEnv(t, with)
		requireEnv(t, env, dispatchCancelEnv)
		requireEnv(t, env, dispatchAppEnv)

		requireRightAfter(t, with, "DISPATCH_APP_PEM_B64", "DISPATCH_MERGE_GROUP_CANCELS")
		requireRightAfter(t, with, "DISPATCH_MERGE_GROUP_CANCELS", "DISPATCH_CANCEL_APP_CLIENT_ID")
		requireRightAfter(t, with, "DISPATCH_CANCEL_APP_CLIENT_ID", "DISPATCH_CANCEL_APP_ID")
		requireRightAfter(t, with, "DISPATCH_CANCEL_APP_ID", "DISPATCH_CANCEL_APP_PEM_B64")
		require.Equal(t, appEnvNames(t, without), slices.DeleteFunc(appEnvNames(t, with), isCancelEnv),
			"no other variable moves")
		maps.DeleteFunc(env, func(name string, _ any) bool { return isCancelEnv(name) })
		require.Equal(t, appEnv(t, without), env, "no other variable changes")

		// No other container of any workload carries one of the four.
		for _, r := range registrationsOf(with, deploymentType) {
			for name, container := range podProbes(t, with, r.Name) {
				if r.Name == "example-dispatch" && name == "envoy-dispatch" {
					continue
				}
				variables, _ := container["env"].([]any)
				for _, variable := range variables {
					carried := variable.(map[string]any)["name"].(string)
					require.False(t, isCancelEnv(carried), "%s's container %s carries %s", r.Name, name, carried)
				}
			}
		}

		// The key is the consumer's Secret's alone: the component registers nothing more and its own
		// Secret keeps its four keys.
		registered := func(m *pulumitest.Mocks) []string {
			var out []string
			for _, r := range m.Registrations() {
				out = append(out, r.Type+"::"+r.Name)
			}
			return out
		}
		require.ElementsMatch(t, registered(without), registered(with))
		require.ElementsMatch(t, []string{
			"DATABASE_URL", "DISPATCH_AGENT_TOKEN", "DISPATCH_SIGNING_KEY", "DISPATCH_SIGNIN_CLIENT_SECRET",
		}, secretDataKeys(dispatchSecretData(t, with)))
	})

	t.Run("set without the App", func(t *testing.T) {
		env := appEnv(t, render(t, setConstructMergeGroupCancel))
		requireEnv(t, env, dispatchCancelEnv)
		for name := range dispatchAppEnv {
			require.NotContains(t, env, name)
		}
	})

	t.Run("the cancel App without a list", func(t *testing.T) {
		m := render(t, setConstructApp, setConstructMergeGroupCancel, func(inputs map[string]property.Value) {
			delete(inputs, "mergeGroupCancels")
		})
		env := appEnv(t, m)
		require.NotContains(t, env, "DISPATCH_MERGE_GROUP_CANCELS")
		want := maps.Clone(dispatchCancelEnv)
		delete(want, "DISPATCH_MERGE_GROUP_CANCELS")
		requireEnv(t, env, want)
		requireEnv(t, env, dispatchAppEnv)

		requireRightAfter(t, m, "DISPATCH_APP_PEM_B64", "DISPATCH_CANCEL_APP_CLIENT_ID")
		requireRightAfter(t, m, "DISPATCH_CANCEL_APP_CLIENT_ID", "DISPATCH_CANCEL_APP_ID")
		requireRightAfter(t, m, "DISPATCH_CANCEL_APP_ID", "DISPATCH_CANCEL_APP_PEM_B64")
	})
}

func TestDispatchRefusesInvalidMergeGroupCancels(t *testing.T) {
	t.Parallel()
	type row struct {
		name, input string
		edit        func(*gcp.DispatchArgs)
		err         []string
	}
	const together = "cancelAppClientId, cancelAppId, cancelAppPrivateKeySecretName and cancelAppPrivateKeySecretKey are set together or not at all"
	var rows []row
	for _, listed := range []bool{true, false} {
		for mask := 1; mask < (1<<len(dispatchCancelAppGroup))-1; mask++ {
			var given []dispatchInput
			var set, missing []string
			for i, in := range dispatchCancelAppGroup {
				if mask&(1<<i) != 0 {
					given = append(given, in)
					set = append(set, in.input)
				} else {
					missing = append(missing, in.input)
				}
			}
			name := "the cancel App with only " + strings.Join(set, ", ")
			if !listed {
				name += ", without a list"
			}
			rows = append(rows, row{
				name:  name,
				input: missing[0],
				edit: func(a *gcp.DispatchArgs) {
					if listed {
						a.MergeGroupCancels = slices.Clone(dispatchMergeGroupCancels)
					}
					for _, in := range given {
						in.set(a)
					}
				},
				err: []string{strings.Join(missing, ", ") + " required when " + set[0] + " is set: " + together},
			})
		}
	}
	// withCancel is the whole cancel, then edit; entries is the whole cancel with list as its list.
	withCancel := func(edit func(*gcp.DispatchArgs)) func(*gcp.DispatchArgs) {
		return func(a *gcp.DispatchArgs) {
			setMergeGroupCancel(a)
			edit(a)
		}
	}
	entries := func(list ...string) func(*gcp.DispatchArgs) {
		return withCancel(func(a *gcp.DispatchArgs) { a.MergeGroupCancels = list })
	}
	const notEntry = "must be <owner>/<repo>/<workflow file>, such as acme/widgets/ci.yaml"
	const notRepository = "must be a GitHub owner/name (owner up to 39 characters, name up to 100)"
	const notWorkflow = `must be a file name ending in .yaml or .yml, of letters, digits, "_", "." and "-", starting with neither "." nor "-", with at most 251 characters before that ending`
	// blank is whitespace alone, which Dispatch reads as an unset value.
	const blank = " \t"
	tooLong := strings.Repeat("a", 252) + ".yaml"
	rows = append(rows, []row{
		{name: "a list without the cancel App", input: "mergeGroupCancels", edit: func(a *gcp.DispatchArgs) {
			a.MergeGroupCancels = slices.Clone(dispatchMergeGroupCancels)
		}, err: []string{"mergeGroupCancels needs the cancel App", "set cancelAppClientId, cancelAppId, cancelAppPrivateKeySecretName and cancelAppPrivateKeySecretKey, or leave mergeGroupCancels out"}},
		{name: "a cancel App client ID of whitespace", input: "cancelAppClientId", edit: withCancel(func(a *gcp.DispatchArgs) { a.CancelAppClientId = blank }),
			err: []string{"cancelAppClientId required when cancelAppId is set: " + together}},
		{name: "a cancel App ID of whitespace", input: "cancelAppId", edit: withCancel(func(a *gcp.DispatchArgs) { a.CancelAppId = blank }),
			err: []string{"cancelAppId required when cancelAppClientId is set: " + together}},
		{name: "a cancel App private key secret name of whitespace", input: "cancelAppPrivateKeySecretName", edit: withCancel(func(a *gcp.DispatchArgs) { a.CancelAppPrivateKeySecretName = blank }),
			err: []string{"cancelAppPrivateKeySecretName required when cancelAppClientId is set: " + together}},
		{name: "a cancel App private key secret key of whitespace", input: "cancelAppPrivateKeySecretKey", edit: withCancel(func(a *gcp.DispatchArgs) { a.CancelAppPrivateKeySecretKey = blank }),
			err: []string{"cancelAppPrivateKeySecretKey required when cancelAppClientId is set: " + together}},
		{name: "a list beside a cancel App of whitespace", input: "mergeGroupCancels", edit: withCancel(func(a *gcp.DispatchArgs) {
			a.CancelAppClientId, a.CancelAppId, a.CancelAppPrivateKeySecretName, a.CancelAppPrivateKeySecretKey = blank, blank, blank, blank
		}), err: []string{"mergeGroupCancels needs the cancel App"}},
		{name: "a non-numeric cancel App ID", input: "cancelAppId", edit: withCancel(func(a *gcp.DispatchArgs) { a.CancelAppId = "12ab" }),
			err: []string{"cancelAppId must be the cancel GitHub App's numeric ID: a decimal number from 1 to 9223372036854775807, as Dispatch reads DISPATCH_CANCEL_APP_ID (not echoed)"}},
		{name: "a zero cancel App ID", input: "cancelAppId", edit: withCancel(func(a *gcp.DispatchArgs) { a.CancelAppId = "0" }), err: []string{"cancelAppId", "numeric"}},
		{name: "a negative cancel App ID", input: "cancelAppId", edit: withCancel(func(a *gcp.DispatchArgs) { a.CancelAppId = "-1" }), err: []string{"cancelAppId", "numeric"}},
		{name: "a cancel App ID past a signed 64-bit integer", input: "cancelAppId", edit: withCancel(func(a *gcp.DispatchArgs) { a.CancelAppId = "9223372036854775808" }),
			err: []string{"cancelAppId", "numeric"}},
		{name: "a cancel App ID with a fraction", input: "cancelAppId", edit: withCancel(func(a *gcp.DispatchArgs) { a.CancelAppId = "1.0" }), err: []string{"cancelAppId", "numeric"}},
		{name: "an invalid cancel App private key secret name", input: "cancelAppPrivateKeySecretName", edit: withCancel(func(a *gcp.DispatchArgs) { a.CancelAppPrivateKeySecretName = "Example_Key" }),
			err: []string{`cancelAppPrivateKeySecretName "Example_Key" must be a DNS subdomain`}},
		{name: "an invalid cancel App private key secret key", input: "cancelAppPrivateKeySecretKey", edit: withCancel(func(a *gcp.DispatchArgs) { a.CancelAppPrivateKeySecretKey = "bad/key" }),
			err: []string{`cancelAppPrivateKeySecretKey "bad/key" must match a Secret's key`}},
		{name: "a cancel App private key secret key of two dots", input: "cancelAppPrivateKeySecretKey", edit: withCancel(func(a *gcp.DispatchArgs) { a.CancelAppPrivateKeySecretKey = ".." }),
			err: []string{`cancelAppPrivateKeySecretKey ".." must match`}},
		{name: "a blank entry", input: "mergeGroupCancels", edit: entries("acme/widgets/ci.yaml", ""), err: []string{"mergeGroupCancels[1] is blank"}},
		{name: "an entry of whitespace", input: "mergeGroupCancels", edit: entries(" "), err: []string{"mergeGroupCancels[0] is blank"}},
		{name: "an entry without its workflow", input: "mergeGroupCancels", edit: entries("acme/widgets"), err: []string{`mergeGroupCancels[0] "acme/widgets" ` + notEntry}},
		{name: "an entry naming the workflow's path", input: "mergeGroupCancels", edit: entries("acme/widgets/.github/workflows/ci.yaml"),
			err: []string{`mergeGroupCancels[0] "acme/widgets/.github/workflows/ci.yaml" ` + notEntry}},
		{name: "two entries joined by a comma", input: "mergeGroupCancels", edit: entries("acme/widgets/ci.yaml,acme/gadgets/ci.yaml"),
			err: []string{`mergeGroupCancels[0] "acme/widgets/ci.yaml,acme/gadgets/ci.yaml" ` + notEntry}},
		{name: "an entry whose repository starts with a dot", input: "mergeGroupCancels", edit: entries("acme/widgets/ci.yaml", "acme/.github/ci.yaml"),
			err: []string{`mergeGroupCancels[1] "acme/.github/ci.yaml": repository "acme/.github" ` + notRepository}},
		{name: "an entry without an owner", input: "mergeGroupCancels", edit: entries("/widgets/ci.yaml"), err: []string{`mergeGroupCancels[0] "/widgets/ci.yaml": repository "/widgets" ` + notRepository}},
		{name: "an entry whose workflow is no YAML file", input: "mergeGroupCancels", edit: entries("acme/widgets/ci.json"),
			err: []string{`mergeGroupCancels[0] "acme/widgets/ci.json": workflow "ci.json" ` + notWorkflow}},
		{name: "an entry whose workflow starts with a dot", input: "mergeGroupCancels", edit: entries("acme/widgets/.ci.yaml"), err: []string{`workflow ".ci.yaml" ` + notWorkflow}},
		{name: "an entry whose workflow is the suffix alone", input: "mergeGroupCancels", edit: entries("acme/widgets/.yml"), err: []string{`workflow ".yml" ` + notWorkflow}},
		{name: "an entry whose workflow holds a comma", input: "mergeGroupCancels", edit: entries("acme/widgets/ci.yaml,merge.yaml"), err: []string{`workflow "ci.yaml,merge.yaml" ` + notWorkflow}},
		{name: "an entry whose workflow is one character past the bound", input: "mergeGroupCancels", edit: entries("acme/widgets/" + tooLong),
			err: []string{`mergeGroupCancels[0] "acme/widgets/` + tooLong + `": workflow "` + tooLong + `" ` + notWorkflow}},
	}...)
	for _, c := range rows {
		t.Run(c.name, func(t *testing.T) {
			args := dispatchArgs()
			c.edit(args)
			_, err := gcp.ResolveDispatch(args)
			require.Error(t, err)
			for _, want := range c.err {
				require.ErrorContains(t, err, want)
			}
			requireInputError(t, err, c.input)
		})
	}
}

// Dispatch's boot takes each of these (cmd/dispatch's mergeGroupCancels and cancelApp), so the
// component takes it too.
func TestDispatchTakesMergeGroupCancelsTheBootTakes(t *testing.T) {
	t.Parallel()
	longest := "acme/widgets/" + strings.Repeat("a", 251)
	entries := func(list ...string) func(*gcp.DispatchArgs) {
		return func(a *gcp.DispatchArgs) { a.MergeGroupCancels = list }
	}
	appID := func(id string) func(*gcp.DispatchArgs) {
		return func(a *gcp.DispatchArgs) { a.CancelAppId = id }
	}
	for _, row := range []struct {
		name string
		edit func(*gcp.DispatchArgs)
	}{
		{"two files of one repository", entries("acme/widgets/ci.yaml", "acme/widgets/merge-queue.yaml")},
		{"one file in two repositories", entries("acme/widgets/ci.yaml", "acme/gadgets/ci.yaml")},
		{"ci.yml beside ci.yaml", entries("acme/widgets/ci.yaml", "acme/widgets/ci.yml")},
		{"a file name in another case", entries("acme/widgets/ci.yaml", "acme/widgets/CI.yaml")},
		{"a repeated entry", entries("acme/widgets/ci.yaml", "acme/gadgets/ci.yaml", "acme/widgets/ci.yaml")},
		{"an entry repeated with its repository in capitals", entries("acme/widgets/ci.yaml", "Acme/Widgets/ci.yaml")},
		{"entries with whitespace around them", entries(" acme/widgets/ci.yaml\t", "acme/gadgets/ci.yaml ")},
		{"the longest workflow file names", entries(longest+".yaml", longest+".yml")},
		{"the cancel App without a list", entries()},
		{"the cancel App beside an empty list", entries([]string{}...)},
		{"a cancel App client ID with whitespace around it", func(a *gcp.DispatchArgs) { a.CancelAppClientId = " " + dispatchCancelAppClientID + "\t" }},
		{"a cancel App ID of 1", appID("1")},
		{"a cancel App ID with a leading zero", appID("01")},
		{"a cancel App ID with a plus sign", appID("+" + dispatchCancelAppID)},
		{"a cancel App ID with whitespace around it", appID(" " + dispatchCancelAppID + "\t")},
		{"the largest cancel App ID", appID("9223372036854775807")},
	} {
		t.Run(row.name, func(t *testing.T) {
			args := dispatchArgs()
			setMergeGroupCancel(args)
			row.edit(args)
			_, err := gcp.ResolveDispatch(args)
			require.NoError(t, err)
		})
	}
}

// An entry's repository is held to the rule mergeWindowRepos is held to, on the lowercased name,
// over the same table as TestMergeWindowRepositoryRule.
func TestDispatchMergeGroupCancelRepositoryRule(t *testing.T) {
	t.Parallel()
	conflictstest.RepositoryRule(t, func(t *testing.T, repo, want string) {
		args := dispatchArgs()
		setMergeGroupCancel(args)
		args.MergeGroupCancels = []string{repo + "/ci.yaml"}
		_, err := gcp.ResolveDispatch(args)
		if want == "" {
			require.ErrorContains(t, err, "mergeGroupCancels[0]")
			requireInputError(t, err, "mergeGroupCancels")
			return
		}
		require.NoError(t, err)
	})
}
