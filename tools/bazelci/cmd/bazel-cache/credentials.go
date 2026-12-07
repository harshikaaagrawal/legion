package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/github"
)

// printCredentials prints the issuer, audience and expiry of a GitHub ID token the upload requests
// for its audience (the token aws-actions/configure-aws-credentials exchanged for the writer
// role's session is the same kind, for the same audience), and when that session's credentials
// expire, as the action gave it (--credential-expiry), so a reader of the job's log can check that
// the writer's credential expires within the hour. It prints no token's or key's value, and a
// failure to read either is printed, not fatal: the writes do not depend on it.
func (u *uploader) printCredentials(ctx context.Context) {
	requestURL, requestToken := os.Getenv("ACTIONS_ID_TOKEN_REQUEST_URL"), os.Getenv("ACTIONS_ID_TOKEN_REQUEST_TOKEN")
	switch {
	case requestURL == "" || requestToken == "":
		var unset []string
		if requestURL == "" {
			unset = append(unset, "ACTIONS_ID_TOKEN_REQUEST_URL")
		}
		if requestToken == "" {
			unset = append(unset, "ACTIONS_ID_TOKEN_REQUEST_TOKEN")
		}
		u.logf("GitHub ID token: this job may request none (no %s)", strings.Join(unset, " and no "))
	case u.o.audience == "":
		u.logf("GitHub ID token: no --id-token-audience to request one for")
	default:
		iss, aud, exp, err := idTokenClaims(ctx, requestURL, requestToken, u.o.audience)
		if err != nil {
			u.logf("GitHub ID token: %v", err)
		} else {
			u.logf("GitHub ID token: issuer %s, audience %s, expires %s", iss, aud, github.Stamp(exp))
		}
	}
	if u.o.credentialExpiry == "" {
		u.logf("AWS credentials: no --credential-expiry says when they expire")
		return
	}
	// The action writes the session's expiry as a JSON value, a quoted RFC 3339 time.
	text := strings.Trim(u.o.credentialExpiry, `"`)
	exp, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		u.logf("AWS credentials: --credential-expiry %q is no RFC 3339 time", text)
		return
	}
	u.logf("AWS credentials: expire %s, %s after the upload started", github.Stamp(exp), exp.Sub(u.now).Round(time.Second))
}

// getJSON reads a JSON answer, with an error that names neither the address's query nor a header.
func getJSON(ctx context.Context, address, authorization string, v any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return errors.New("the address does not parse")
	}
	req.Header.Set("Authorization", authorization)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		var u *url.Error
		if errors.As(err, &u) {
			err = u.Err
		}
		return fmt.Errorf("GET %s: %v", req.URL.Host+req.URL.Path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s", req.URL.Host+req.URL.Path, resp.Status)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(v)
}

// idTokenClaims requests an ID token from the Actions runtime and reads its claims; it verifies
// nothing, since it prints them and trusts none.
func idTokenClaims(ctx context.Context, requestURL, requestToken, audience string) (iss, aud string, exp time.Time, err error) {
	sep := "?"
	if strings.Contains(requestURL, "?") {
		sep = "&"
	}
	var answer struct {
		Value string `json:"value"`
	}
	if err := getJSON(ctx, requestURL+sep+"audience="+url.QueryEscape(audience), "Bearer "+requestToken, &answer); err != nil {
		return "", "", time.Time{}, err
	}
	parts := strings.Split(answer.Value, ".")
	if len(parts) != 3 {
		return "", "", time.Time{}, errors.New("the token is no JWT")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", "", time.Time{}, errors.New("the token's payload is no base64url")
	}
	var claims struct {
		Iss string          `json:"iss"`
		Aud json.RawMessage `json:"aud"`
		Exp int64           `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return "", "", time.Time{}, errors.New("the token's payload is no JSON object")
	}
	var one string
	var many []string
	switch {
	case json.Unmarshal(claims.Aud, &one) == nil:
		aud = one
	case json.Unmarshal(claims.Aud, &many) == nil:
		aud = strings.Join(many, " ")
	}
	return claims.Iss, aud, time.Unix(claims.Exp, 0).UTC(), nil
}
