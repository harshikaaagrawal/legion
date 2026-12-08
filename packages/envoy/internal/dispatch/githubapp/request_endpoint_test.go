package githubapp

import "testing"

func TestRequestEndpointTemplates(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		path, template string
		installation   int64
	}{
		{"/app", "/app", 0},
		{"/repos/acme/widgets", "/repos/{owner}/{repo}", 0},
		{"/repos/another/private-repo", "/repos/{owner}/{repo}", 0},
		{"/repos/acme/widgets/check-runs", "/repos/{owner}/{repo}/check-runs", 0},
		{"/repos/acme/widgets/check-runs/42", "/repos/{owner}/{repo}/check-runs/{id}", 0},
		{"/repos/another/private-repo/check-runs/987", "/repos/{owner}/{repo}/check-runs/{id}", 0},
		{"/repos/acme/widgets/commits/abc123/check-runs", "/repos/{owner}/{repo}/commits/{ref}/check-runs", 0},
		{"/repos/acme/widgets/commits/feature%2Fprivate/check-runs", "/repos/{owner}/{repo}/commits/{ref}/check-runs", 0},
		{"/repos/acme/widgets/installation", "/repos/{owner}/{repo}/installation", 0},
		{"/repos/acme/widgets/pulls/17", "/repos/{owner}/{repo}/pulls/{number}", 0},
		{"/app/installations/73/access_tokens", "/app/installations/{installation}/access_tokens", 73},
		{"/repos/acme/web/actions/workflows/ci.yaml/runs", "/repos/{owner}/{repo}/actions/workflows/{workflow}/runs", 0},
		{"/repos/acme/web/actions/workflows/1234/runs", "/repos/{owner}/{repo}/actions/workflows/{workflow}/runs", 0},
		{"/repos/acme/web/actions/runs/9876543210", "/repos/{owner}/{repo}/actions/runs/{id}", 0},
		{"/repos/acme/web/actions/runs/9876543210/force-cancel", "/repos/{owner}/{repo}/actions/runs/{id}/force-cancel", 0},
		{"/repos/acme/web/git/ref/heads/gh-readonly-queue%2Fmain%2Fpr-17-0123456789abcdef0123456789abcdef01234567", "/repos/{owner}/{repo}/git/ref/heads/{branch}", 0},
		{"/repos/acme/web/git/ref/heads/gh-readonly-queue/main/pr-17-0123456789abcdef0123456789abcdef01234567", "/repos/{owner}/{repo}/git/ref/heads/{branch}", 0},
		{"/repos/acme/web/compare/0123456789abcdef0123456789abcdef01234567...main", "/repos/{owner}/{repo}/compare/{range}", 0},
		{"/repos/acme/widgets/commits/abc123/unknown", "/{other}", 0},
		{"/repos/acme/widgets/check-runs/42/unknown", "/{other}", 0},
		{"/repos/acme/web/actions/workflows/ci.yaml", "/{other}", 0},
		{"/repos/acme/web/actions/workflows/ci.yaml/runs/7", "/{other}", 0},
		{"/repos/acme/web/actions/runs/", "/{other}", 0},
		{"/repos/acme/web/actions/runs/42/cancel", "/{other}", 0},
		{"/repos/acme/web/actions/runs/42/jobs", "/{other}", 0},
		{"/repos/acme/web/git/ref/heads/", "/{other}", 0},
		{"/repos/acme/web/compare/", "/{other}", 0},
	} {
		t.Run(row.path, func(t *testing.T) {
			template, installation := requestEndpoint(row.path)
			if template != row.template || installation != row.installation {
				t.Fatalf("requestEndpoint(%q) = %q, %d; want %q, %d", row.path, template, installation, row.template, row.installation)
			}
		})
	}
}
