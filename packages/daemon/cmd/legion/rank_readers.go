package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/sjawhar/legion/daemon/internal/config"
)

func newRankReadersCommand(stdout io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "rank-readers --since <RFC3339>",
		Short: "check which project daemons have recorded delivery rank since the reader release deployed",
		Long: `Read the latest admission blocks Dispatch stores for projects with a Legion setting.
Use a Dispatch bearer token that can list all projects. This command changes nothing.
Exit 0 for CLEAR, 1 when it lists projects that need checking, 3 for UNKNOWN, or 2 for invalid usage.`,
		Args: noArguments,
	}
	sinceText := cmd.Flags().String("since", "", "reader release deploy time in RFC3339")
	configPath := cmd.Flags().String("config", defaultConfigPath, "path to legion.yaml for Dispatch defaults")
	dispatchURL := cmd.Flags().String("dispatch-url", "", "Dispatch service base URL (default from legion.yaml)")
	tokenFile := cmd.Flags().String("dispatch-token-file", "", "file holding a Dispatch bearer token (default from legion.yaml)")
	cmd.RunE = runs(func(ctx context.Context, _ []string) int {
		since, err := time.Parse(time.RFC3339, *sinceText)
		if err != nil {
			return refuse(cmd, "--since must give the deploy time in RFC3339")
		}
		base, file := *dispatchURL, *tokenFile
		if base == "" || file == "" {
			cfg, err := config.LoadForValidation(*configPath, nil)
			if err != nil {
				return refuse(cmd, "cannot load Dispatch defaults from legion.yaml; check the configuration or supply both Dispatch flags")
			}
			if base == "" {
				base = cfg.DispatchURL
			}
			if file == "" {
				file = cfg.DispatchTokenFile
			}
		}
		endpoint, err := url.Parse(base)
		if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Host == "" ||
			endpoint.User != nil || endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" {
			return refuse(cmd, "--dispatch-url must give an HTTP or HTTPS service base URL without credentials, a query or a fragment")
		}
		if file == "" {
			return refuse(cmd, "--dispatch-token-file must name a Dispatch bearer token file")
		}
		token, err := config.ReadSecretPointer("--dispatch-token-file", file)
		if err != nil {
			return refuse(cmd, "cannot read a nonempty bearer token from --dispatch-token-file")
		}
		return runRankReaders(ctx, endpoint.JoinPath("/api/v2/legion/admission-blocks").String(), token, since, *sinceText, stdout)
	})
	return cmd
}

// rankReaderProject reads only the presence of the admission and rank objects and the stored time.
type rankReaderProject struct {
	Project   string `json:"project"`
	Admission *struct {
		Rank *struct{} `json:"rank"`
	} `json:"admission"`
	ObservedAt *time.Time `json:"observed_at"`
}

var dispatchRefusalCode = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)

func runRankReaders(ctx context.Context, endpoint, token string, since time.Time, sinceText string, stdout io.Writer) int {
	unknown := func(why string) int {
		fmt.Fprintln(stdout, "UNKNOWN: "+why)
		return 3
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return unknown("cannot make the Dispatch request")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := http.Client{
		Timeout: 15 * time.Second,
		// The check makes one read. Do not send the bearer to a redirect target.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		return unknown("Dispatch did not answer the admission block read")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var refusal struct {
			Code string `json:"code"`
		}
		why := fmt.Sprintf("Dispatch returned HTTP %d", resp.StatusCode)
		if err := json.NewDecoder(resp.Body).Decode(&refusal); err == nil && dispatchRefusalCode.MatchString(refusal.Code) && !strings.Contains(refusal.Code, token) {
			why += " " + refusal.Code
		}
		return unknown(why)
	}
	var answer struct {
		Projects []rankReaderProject `json:"projects"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		return unknown("Dispatch returned an unreadable admission block list")
	}
	blocks := 0
	for _, project := range answer.Projects {
		if project.Admission != nil {
			blocks++
		}
	}
	fmt.Fprintf(stdout, "listed %d projects with a Legion setting; read %d admission blocks; deploy time %s\n", len(answer.Projects), blocks, sinceText)
	if len(answer.Projects) == 0 {
		return unknown("Dispatch listed no projects with a Legion setting")
	}
	named := 0
	for _, project := range answer.Projects {
		var why string
		switch {
		case project.Admission == nil:
			why = "no admission block"
		case project.Admission.Rank == nil:
			why = "its admission block holds no rank object"
		case project.ObservedAt == nil:
			return unknown("Dispatch did not give the storage time of an admission block")
		case project.ObservedAt.Before(since):
			why = fmt.Sprintf("its admission block was stored at %s, before %s", project.ObservedAt.Format(time.RFC3339Nano), sinceText)
		default:
			continue
		}
		fmt.Fprintf(stdout, "%s: %s\n", project.Project, why)
		named++
	}
	if named == 0 {
		fmt.Fprintln(stdout, "CLEAR")
		return 0
	}
	fmt.Fprintf(stdout, "NAMED %d\n", named)
	return 1
}
