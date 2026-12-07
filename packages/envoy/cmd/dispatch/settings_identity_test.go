package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/routes"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/oidc/oidctest"
)

var _ = declareSettingReaderCases(map[string]func(t *testing.T){
	"DISPATCH_AGENT_TOKEN": func(t *testing.T) {
		refusedWith(t, map[string]string{"DISPATCH_AGENT_TOKEN": ""}, "DISPATCH_AGENT_TOKEN required")
		refusedWith(t, map[string]string{"DISPATCH_AGENT_TOKEN": " \n "}, "DISPATCH_AGENT_TOKEN required")
		// A refusal names the entry by its position and never by its value: the boot log
		// carries it.
		for setting, naming := range map[string]string{
			"new-token  old-token":          "DISPATCH_AGENT_TOKEN entry 2 of 3 is empty",
			"new-token\r\nold-token":        "DISPATCH_AGENT_TOKEN entry 2 of 3 is empty",
			"new-token old-token new-token": "DISPATCH_AGENT_TOKEN entry 3 of 3 repeats entry 1",
		} {
			_, err := resolveBootConfig(bootEnvironment(map[string]string{"DISPATCH_AGENT_TOKEN": setting}))
			if err == nil || !strings.Contains(err.Error(), naming) || strings.Contains(err.Error(), "new-token") || strings.Contains(err.Error(), "old-token") {
				t.Errorf("DISPATCH_AGENT_TOKEN=%q: err = %v, want a refusal naming %q and no value", setting, err, naming)
			}
		}
		// One value is the shared token as it always was, the whitespace around it trimmed:
		// the router takes that bearer as the shared token, and looks any other up as a
		// personal token, which the store does not hold.
		t.Run("one value", func(t *testing.T) {
			handler := routerFor(t, resolveWith(t, map[string]string{"DISPATCH_AGENT_TOKEN": " table-token "}), routes.AppContextOptions{Store: storetest.Open(t)})
			if response := whoamiAs(handler, "table-token", ""); !answersSharedToken(response) {
				t.Errorf("DISPATCH_AGENT_TOKEN=' table-token ': GET /api/v1/whoami with table-token answered %d %s, want 200 naming the shared token (an agent with no owner)", response.Code, response.Body.String())
			}
			if response := whoamiAs(handler, "other-token", ""); response.Code != http.StatusUnauthorized {
				t.Errorf("DISPATCH_AGENT_TOKEN=' table-token ': GET /api/v1/whoami with other-token answered %d %s, want 401", response.Code, response.Body.String())
			}
		})
		t.Run("several values", sharedAgentTokenListReachesTheAPI)
	},
	"DISPATCH_IDENTITY": func(t *testing.T) {
		header, err := resolveBootConfig(envGetter(headerIdentityEnvironment(map[string]string{"DISPATCH_IDENTITY": " header:X-Dispatch-User "})))
		if err != nil || header.IdentityHeader != "X-Dispatch-User" {
			t.Errorf("header: IdentityHeader = %q, %v", header.IdentityHeader, err)
		}
		if boot := resolveWith(t, nil); boot.IdentityHeader != "" {
			t.Errorf("unset: IdentityHeader = %q, want cookie identity", boot.IdentityHeader)
		}
		refusedWith(t, map[string]string{"DISPATCH_IDENTITY": "basic"}, "DISPATCH_IDENTITY")
		if iap, err := resolveBootConfig(envGetter(iapIdentityEnvironment(nil))); err != nil || iap.IAPAudience != testIAPAudience {
			t.Errorf("iap: IAPAudience = %q, %v", iap.IAPAudience, err)
		}
		// The identity main builds for the router: a header server names the person the
		// header names, lowercased, and records them.
		t.Run("router", func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, "/auth/whoami", nil)
			request.Header.Set("X-Dispatch-User", "Alice@Example.com")
			response := httptest.NewRecorder()
			routerFor(t, header, routes.AppContextOptions{People: peopleStore(t), Store: storetest.Open(t)}).ServeHTTP(response, request)
			if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"login":"alice@example.com"`) {
				t.Errorf("DISPATCH_IDENTITY=header:X-Dispatch-User: GET /auth/whoami answered %d %s, want alice@example.com", response.Code, response.Body.String())
			}
		})
		// An IAP server names the person of a verified assertion IAP signed for its audience,
		// lowercased, admits only an account of DISPATCH_SIGNIN_DOMAIN, records the member,
		// and never takes IAP's unsigned email header for a person.
		t.Run("iap router", func(t *testing.T) {
			keys, signing := iapKeySet(t)
			people := peopleStore(t)
			handler := routerFor(t, iapBoot(t, keys, nil), routes.AppContextOptions{People: people, Store: storetest.Open(t)})
			member := iapWhoami(handler, iapAssertion(t, keys, signing, testIAPAudience, "example.com"), nil)
			if member.Code != http.StatusOK || !strings.Contains(member.Body.String(), `"login":"a.person@example.com"`) {
				t.Errorf("DISPATCH_IDENTITY=iap: a member's assertion: GET /auth/whoami answered %d %s, want a.person@example.com", member.Code, member.Body.String())
			}
			if _, found, err := people.Membership(context.Background(), "a.person@example.com"); err != nil || !found {
				t.Errorf("DISPATCH_IDENTITY=iap: the member was not recorded: found %t, %v", found, err)
			}
			for name, response := range map[string]*httptest.ResponseRecorder{
				"an account of another domain": iapWhoami(handler, iapAssertion(t, keys, signing, testIAPAudience, "other.example"), nil),
				"a forged assertion":           iapWhoami(handler, iapAssertion(t, keys, oidctest.NewES256Key(t, signing.KeyID()), testIAPAudience, "example.com"), nil),
				"IAP's unsigned email header":  iapWhoami(handler, "", map[string]string{"X-Goog-Authenticated-User-Email": "accounts.google.com:a.person@example.com"}),
			} {
				if response.Code != http.StatusUnauthorized {
					t.Errorf("DISPATCH_IDENTITY=iap: %s: GET /auth/whoami answered %d %s, want 401", name, response.Code, response.Body.String())
				}
			}
		})
	},
	"DISPATCH_IAP_AUDIENCE": func(t *testing.T) {
		iap, err := resolveBootConfig(envGetter(iapIdentityEnvironment(map[string]string{"DISPATCH_IAP_AUDIENCE": " " + testIAPAudience + " "})))
		if err != nil || iap.IAPAudience != testIAPAudience {
			t.Errorf("IAPAudience = %q, %v", iap.IAPAudience, err)
		}
		refusedWith(t, map[string]string{"DISPATCH_IAP_AUDIENCE": testIAPAudience}, "DISPATCH_IAP_AUDIENCE is read only with DISPATCH_IDENTITY=iap")
		// The audience the router's identity holds each assertion to: one IAP signed for
		// another backend service is refused, the same assertion for this one admitted.
		t.Run("router", func(t *testing.T) {
			keys, signing := iapKeySet(t)
			handler := routerFor(t, iapBoot(t, keys, nil), routes.AppContextOptions{People: peopleStore(t), Store: storetest.Open(t)})
			if response := iapWhoami(handler, iapAssertion(t, keys, signing, "/projects/123456789012/global/backendServices/1", "example.com"), nil); response.Code != http.StatusUnauthorized {
				t.Errorf("an assertion for another audience: GET /auth/whoami answered %d %s, want 401", response.Code, response.Body.String())
			}
			if response := iapWhoami(handler, iapAssertion(t, keys, signing, testIAPAudience, "example.com"), nil); response.Code != http.StatusOK {
				t.Errorf("the same assertion for DISPATCH_IAP_AUDIENCE: GET /auth/whoami answered %d %s, want 200", response.Code, response.Body.String())
			}
		})
	},
	"DISPATCH_SIGNIN_ISSUER": func(t *testing.T) {
		pool := signInPool(t, "dispatch-client", "client-secret")
		boot := resolveWith(t, map[string]string{"DISPATCH_SIGNIN_ISSUER": " " + pool.URL() + " "})
		if boot.SignInIssuer != pool.URL() {
			t.Errorf("SignInIssuer = %q", boot.SignInIssuer)
		}
		refusedWith(t, map[string]string{"DISPATCH_SIGNIN_ISSUER": ""}, "DISPATCH_SIGNIN_ISSUER missing")
		// The pool main builds the code flow for: /auth/start sends the browser to its
		// authorization endpoint. A pool whose discovery fails does not stop the router being
		// built: /auth/start answers 503 SIGNIN_UNAVAILABLE until the pool answers.
		t.Run("router", func(t *testing.T) {
			if location := startSignIn(t, signInRouter(t, boot, peopleStore(t))).Header().Get("Location"); !strings.HasPrefix(location, pool.URL()+"/") {
				t.Errorf("DISPATCH_SIGNIN_ISSUER=%s: GET /auth/start redirected to %q, want the pool's authorization endpoint", pool.URL(), location)
			}
			pool.FailDiscovery(http.StatusServiceUnavailable)
			response := httptest.NewRecorder()
			signInRouter(t, boot, peopleStore(t)).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "http://dispatch.test/auth/start", nil))
			if response.Code != http.StatusServiceUnavailable || errorCode(response) != "SIGNIN_UNAVAILABLE" {
				t.Errorf("a pool whose discovery fails: GET /auth/start answered %d %s, want 503 SIGNIN_UNAVAILABLE", response.Code, response.Body.String())
			}
		})
	},
	"DISPATCH_SIGNIN_CLIENT_ID": func(t *testing.T) {
		pool := signInPool(t, "table-client", "client-secret")
		boot := resolveWith(t, map[string]string{"DISPATCH_SIGNIN_ISSUER": pool.URL(), "DISPATCH_SIGNIN_CLIENT_ID": " table-client "})
		if boot.SignInClientID != "table-client" {
			t.Errorf("SignInClientID = %q", boot.SignInClientID)
		}
		refusedWith(t, map[string]string{"DISPATCH_SIGNIN_CLIENT_ID": ""}, "DISPATCH_SIGNIN_CLIENT_ID missing")
		// The client the router's sign-in names to the pool.
		t.Run("router", func(t *testing.T) {
			location, err := url.Parse(startSignIn(t, signInRouter(t, boot, peopleStore(t))).Header().Get("Location"))
			if err != nil || location.Query().Get("client_id") != "table-client" {
				t.Errorf("DISPATCH_SIGNIN_CLIENT_ID=table-client: GET /auth/start redirected to %v (%v), want client_id table-client", location, err)
			}
		})
	},
	"DISPATCH_SIGNIN_CLIENT_SECRET": func(t *testing.T) {
		secret := "table-" + "secret"
		pool := signInPool(t, "dispatch-client", secret)
		boot := resolveWith(t, map[string]string{"DISPATCH_SIGNIN_ISSUER": pool.URL(), "DISPATCH_SIGNIN_CLIENT_SECRET": " " + secret + " "})
		if boot.SignInClientSecret != secret {
			t.Errorf("SignInClientSecret = %q", boot.SignInClientSecret)
		}
		refusedWith(t, map[string]string{"DISPATCH_SIGNIN_CLIENT_SECRET": ""}, "DISPATCH_SIGNIN_CLIENT_SECRET missing")
		// The secret the router's code exchange authenticates with: the pool refuses any other.
		t.Run("router", func(t *testing.T) {
			if response := poolSignIn(t, signInRouter(t, boot, peopleStore(t)), pool, "dispatch-members"); response.Code != http.StatusFound || !sessionCookieSet(response) {
				t.Errorf("%s%s: the callback answered %d %s, want a signed-in redirect", "DISPATCH_SIGNIN_CLIENT_SECRET", "="+secret, response.Code, response.Body.String())
			}
			wrongValues := map[string]string{"DISPATCH_SIGNIN_ISSUER": pool.URL()}
			wrongValues["DISPATCH_SIGNIN_CLIENT_SECRET"] = "another-" + "secret"
			wrong := resolveWith(t, wrongValues)
			if response := poolSignIn(t, signInRouter(t, wrong, peopleStore(t)), pool, "dispatch-members"); response.Code != http.StatusBadGateway || sessionCookieSet(response) {
				t.Errorf("a secret the pool does not hold: the callback answered %d %s, want 502 and no session", response.Code, response.Body.String())
			}
		})
	},
	"DISPATCH_SIGNIN_GROUP": func(t *testing.T) {
		pool := signInPool(t, "dispatch-client", "client-secret")
		boot := resolveWith(t, map[string]string{"DISPATCH_SIGNIN_ISSUER": pool.URL(), "DISPATCH_SIGNIN_GROUP": " table-group "})
		if boot.SignInGroup != "table-group" {
			t.Errorf("SignInGroup = %q", boot.SignInGroup)
		}
		refusedWith(t, map[string]string{"DISPATCH_SIGNIN_GROUP": ""}, "DISPATCH_SIGNIN_GROUP and DISPATCH_SIGNIN_DOMAIN missing")
		// The group the router's sign-in admits: a member signs in, anyone else is refused. Past
		// the hour, the membership check main attaches to cookie identity renews the member's
		// sign-in with the pool against the same group, and signs out a person the pool no
		// longer puts in it.
		t.Run("router", func(t *testing.T) {
			people := peopleStore(t)
			handler := signInRouter(t, boot, people)
			member := poolSignIn(t, handler, pool, "other-group", "table-group")
			if member.Code != http.StatusFound || !sessionCookieSet(member) {
				t.Fatalf("a member of table-group: the callback answered %d %s, want a signed-in redirect", member.Code, member.Body.String())
			}
			if response := poolSignIn(t, handler, pool, "dispatch-members"); response.Code != http.StatusForbidden || sessionCookieSet(response) {
				t.Errorf("a person outside table-group: the callback answered %d %s, want 403 and no session", response.Code, response.Body.String())
			}
			ageConfirmation(t, people, "alice@example.com")
			if response := whoamiAfter(handler, member); response.Code != http.StatusOK || pool.Refreshes() != 1 {
				t.Errorf("a member of table-group past the hour: whoami answered %d %s after %d refreshes, want 200 after one refresh", response.Code, response.Body.String(), pool.Refreshes())
			}
			ageConfirmation(t, people, "alice@example.com")
			pool.UpdateGrants(func(claims map[string]any) { claims["cognito:groups"] = []string{"other-group"} })
			if response := whoamiAfter(handler, member); response.Code != http.StatusUnauthorized {
				t.Errorf("a member the pool dropped from table-group, past the hour: whoami answered %d %s, want 401", response.Code, response.Body.String())
			}
		})
	},
	"DISPATCH_SIGNIN_DOMAIN": func(t *testing.T) {
		google := map[string]string{"DISPATCH_SIGNIN_ISSUER": "https://accounts.google.com", "DISPATCH_SIGNIN_GROUP": ""}
		domain := func(value string) map[string]string {
			overrides := map[string]string{"DISPATCH_SIGNIN_DOMAIN": value}
			for name, value := range google {
				overrides[name] = value
			}
			return overrides
		}
		boot := resolveWith(t, domain(" example.com "))
		if boot.SignInDomain != "example.com" || boot.SignInGroup != "" {
			t.Errorf("SignInDomain = %q, SignInGroup = %q", boot.SignInDomain, boot.SignInGroup)
		}
		refusedWith(t, domain("Example.com"), "DISPATCH_SIGNIN_DOMAIN must be a lowercase domain name such as example.com; got a value of 11 characters")
		refusedWith(t, map[string]string{"DISPATCH_SIGNIN_DOMAIN": "example.com"}, "DISPATCH_SIGNIN_GROUP and DISPATCH_SIGNIN_DOMAIN are both set")
		// The domain the code flow main discovers names to Google and the router's sign-in
		// admits, against a fake issuer in Google's place so no test calls Google: the domain
		// resolved under Google's issuer. An account of the domain signs in, anyone else is
		// refused, and past the hour the membership check main attaches to cookie identity
		// renews the member's sign-in against the same domain, and signs out an account that
		// left it.
		pool := signInPool(t, "dispatch-client", "client-secret")
		boot.SignInIssuer = pool.URL()
		t.Run("router", func(t *testing.T) {
			people := peopleStore(t)
			handler := signInRouter(t, boot, people)
			location, err := url.Parse(startSignIn(t, handler).Header().Get("Location"))
			if err != nil || location.Query().Get("hd") != "example.com" || location.Query().Get("access_type") != "offline" {
				t.Errorf("DISPATCH_SIGNIN_DOMAIN=example.com: GET /auth/start redirected to %v (%v), want hd example.com with offline access", location, err)
			}
			member := googleSignIn(t, handler, pool, "example.com")
			if member.Code != http.StatusFound || !sessionCookieSet(member) {
				t.Fatalf("an account of example.com: the callback answered %d %s, want a signed-in redirect", member.Code, member.Body.String())
			}
			if response := googleSignIn(t, handler, pool, "other.example"); response.Code != http.StatusForbidden || sessionCookieSet(response) {
				t.Errorf("an account of other.example: the callback answered %d %s, want 403 and no session", response.Code, response.Body.String())
			}
			ageConfirmation(t, people, "alice@example.com")
			if response := whoamiAfter(handler, member); response.Code != http.StatusOK || pool.Refreshes() != 1 {
				t.Errorf("an account of example.com past the hour: whoami answered %d %s after %d refreshes, want 200 after one refresh", response.Code, response.Body.String(), pool.Refreshes())
			}
			ageConfirmation(t, people, "alice@example.com")
			pool.UpdateGrants(func(claims map[string]any) { claims["hd"] = "other.example" })
			if response := whoamiAfter(handler, member); response.Code != http.StatusUnauthorized {
				t.Errorf("an account that left example.com, past the hour: whoami answered %d %s, want 401", response.Code, response.Body.String())
			}
		})
	},
	"DISPATCH_IDENTITY_HEADER_TRUSTED": func(t *testing.T) {
		for _, value := range []string{"", "true"} {
			if _, err := resolveBootConfig(envGetter(headerIdentityEnvironment(map[string]string{"DISPATCH_IDENTITY_HEADER_TRUSTED": value}))); err == nil || !strings.Contains(err.Error(), "DISPATCH_IDENTITY_HEADER_TRUSTED=1") {
				t.Errorf("header identity with DISPATCH_IDENTITY_HEADER_TRUSTED=%q: err = %v, want a refusal naming it", value, err)
			}
		}
		if _, err := resolveBootConfig(envGetter(headerIdentityEnvironment(nil))); err != nil {
			t.Errorf("header identity with DISPATCH_IDENTITY_HEADER_TRUSTED=1: %v", err)
		}
	},
})
