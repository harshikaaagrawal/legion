package routes

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
)

const (
	rumForwardPath = "/api/v2/rum/forward"
	rumIntakePath  = "/api/v2/rum"

	// The uncompressed SDK batch (browser-core/src/transport/{batch,flushController}.ts)
	// holds an event under 256 Ki UTF-16 code units, possibly with a pending batch under
	// 16 Ki code units and up to 49 newlines. A UTF-16 code unit costs at most 3 UTF-8 bytes.
	maxRUMBodyBytes = 3*(256+16)*1024 + 49
)

// RUMConfig holds the runtime browser settings and the boot-selected intake origin.
type RUMConfig struct {
	ApplicationID string  `json:"applicationId"`
	ClientToken   string  `json:"clientToken"`
	Site          string  `json:"site"`
	Env           string  `json:"env"`
	IntakeOrigin  url.URL `json:"-"`
}

var rumClient = &http.Client{
	Timeout: 5 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

func (r *router) forwardRUM(w http.ResponseWriter, req *http.Request) {
	if _, ok := r.login(w, req); !ok {
		return
	}
	intake := r.ctx.rumIntakeURL
	if intake.Host == "" {
		writeCodeError(w, http.StatusServiceUnavailable, "RUM is not configured", "RUM_DISABLED")
		return
	}

	query, err := url.ParseQuery(req.URL.RawQuery)
	forward := query["ddforward"]
	if err != nil || len(forward) != 1 {
		refuseRUMTarget(w)
		return
	}
	target, err := url.Parse(forward[0])
	if err != nil || target.IsAbs() || target.Host != "" || target.User != nil ||
		target.EscapedPath() != rumIntakePath || strings.Contains(forward[0], "#") {
		refuseRUMTarget(w)
		return
	}
	intake.RawQuery, intake.ForceQuery = target.RawQuery, target.ForceQuery

	if req.ContentLength > maxRUMBodyBytes {
		refuseRUMSize(w)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, req.Body, maxRUMBodyBytes))
	if err != nil {
		if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
			refuseRUMSize(w)
		} else {
			writeCodeError(w, apicode.RequestBodyUnreadable.Status(), "could not read RUM request body", apicode.RequestBodyUnreadable.Name())
		}
		return
	}

	// A browser disconnect must not interrupt forwarding once Dispatch has read the whole batch.
	// The intake client's timeout still applies.
	ctx := context.WithoutCancel(req.Context())

	// Build a fresh request so no browser credentials, headers naming the caller, or
	// forwarded address can reach Datadog. The SDK sends an uncompressed body.
	out, err := http.NewRequestWithContext(ctx, http.MethodPost, intake.String(), bytes.NewReader(body))
	if err == nil {
		if contentType := req.Header.Get("Content-Type"); contentType != "" {
			out.Header.Set("Content-Type", contentType)
		}
		if response, err := rumClient.Do(out); err == nil {
			// Only the intake status is forwarded. A close error cannot change it.
			defer func() { _ = response.Body.Close() }()
			w.WriteHeader(response.StatusCode)
			return
		}
	}
	// The transport error can contain the intake URL, including the SDK's token.
	writeCodeError(w, http.StatusBadGateway, "could not reach RUM intake", "RUM_INTAKE_UNAVAILABLE")
}

func refuseRUMTarget(w http.ResponseWriter) {
	writeCodeError(w, apicode.InvalidQuery.Status(), "ddforward must name /api/v2/rum exactly once, with no origin or fragment", apicode.InvalidQuery.Name())
}

func refuseRUMSize(w http.ResponseWriter) {
	writeCodeError(w, apicode.RequestTooLarge.Status(), fmt.Sprintf("RUM request body exceeds %d bytes", maxRUMBodyBytes), apicode.RequestTooLarge.Name())
}
