package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/identity"
	"github.com/sjawhar/envoy/internal/dispatch/routes"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// twoBuildsSigningKey is what the routers below sign cookies with. No test here holds a cookie: a
// caller that signs in names itself in identity.UserHeader, and the key is there because
// BuildAppContext requires one.
var twoBuildsSigningKey = auth.SingleSigningKey("two-builds-asset-test-key")

// newAssetRouter is a Dispatch process serving the build at distDir, with assets behind it for a
// file that build does not hold: routes.AppContext's WebDistDir and AssetStore, as cmd/dispatch
// wires them (startup_services.go) after it publishes its own build (startup_database.go). A
// caller signs in by naming itself in identity.UserHeader (identity.HeaderIdentity), which
// records the person.
func newAssetRouter(t *testing.T, pool *store.Pool, distDir string, assets routes.AssetStore) http.Handler {
	t.Helper()
	people := store.NewPgPeopleStore(pool, twoBuildsSigningKey, nil)
	caller := identity.HeaderIdentity{People: people}
	broker := events.NewBroker()
	// BuildAppContext requires a document service, which the test shuts down once the router's
	// background work has ended; nothing here reads a document.
	documents := docs.New(docs.Deps{Events: broker, Identity: caller})
	t.Cleanup(func() {
		if err := documents.Shutdown(context.Background()); err != nil {
			t.Errorf("shut the document service down: %v", err)
		}
	})
	ctx, err := routes.BuildAppContext(routes.AppContextOptions{
		SigningKey: twoBuildsSigningKey,
		WebDistDir: distDir,
		AssetStore: assets,
		People:     people,
		Identity:   caller,
		Docs:       documents,
		Events:     broker,
		Lifetime:   t.Context(),
	})
	if err != nil {
		t.Fatalf("build app context for %s: %v", distDir, err)
	}
	handler, background := routes.New(ctx)
	t.Cleanup(background.Wait)
	return handler
}

// A file of either build answers 200 with its own bytes from either process, whichever build that
// process serves: the one that holds the file on disk reads it there, and the one that does not
// reads it from the store both published into. That is what a rolling update or a rollback leaves
// a reader with - a page one process served, asking another for the chunks of its own build - and
// it is the claim the browser suite's two-process row used to make over two live servers
// (two-builds.multiprocess.e2e.ts), made here at the seam that answers it: routes.staticHandler
// (routes/router.go) over WebDistDir, falling back to the AssetStore (routes/assets.go) that
// dashboard.Publish fills at boot (INFRA-1404).
func TestEveryAssetOfBothBuildsAnswersFromEitherProcess(t *testing.T) {
	pool := storetest.Open(t).Pool
	ctx := context.Background()
	// Vite hashes every asset name, so two builds share a name only where the bytes are the same.
	// Of the names below, every asset carries its build's marker but two: the shared runtime
	// chunk, the one path both builds publish, and the font, which the first build holds alone.
	// index.html and the favicon stand outside assets/ and source-maps/, which Publish stores
	// (listAssets), and the rows below read only assets/.
	shared := []byte("export const shared = true")
	firstFiles := map[string][]byte{
		"index.html":               page("/assets/index-a1.js", "a1"),
		"assets/index-a1.js":       []byte("import './lib-a1.js'"),
		"assets/lib-a1.js":         bytes.Repeat([]byte("export const a = 1;\n"), 1_000),
		"assets/styles-a1.css":     []byte("body{margin:0}"),
		"assets/fonts/inter.woff2": {0x77, 0x4f, 0x46, 0x32, 0x00, 0xff, 0x00},
		"assets/shared-0.js":       shared,
		"favicon.svg":              []byte("<svg/>"),
	}
	secondFiles := map[string][]byte{
		"index.html":           page("/assets/index-b2.js", "b2"),
		"assets/index-b2.js":   []byte("import './lib-b2.js'"),
		"assets/lib-b2.js":     bytes.Repeat([]byte("export const b = 2;\n"), 1_000),
		"assets/styles-b2.css": []byte("body{margin:1px}"),
		"assets/shared-0.js":   shared,
		"favicon.svg":          []byte("<svg/>"),
	}
	firstDist, secondDist := writeDist(t, firstFiles), writeDist(t, secondFiles)
	for _, dist := range []string{firstDist, secondDist} {
		if _, err := Publish(ctx, pool, dist, ""); err != nil {
			t.Fatalf("publish %s: %v", dist, err)
		}
	}

	assets := NewStore(pool)
	processes := []struct {
		name    string
		dist    string
		files   map[string][]byte
		handler http.Handler
	}{
		{
			name:    "the process serving the first build",
			dist:    firstDist,
			files:   firstFiles,
			handler: newAssetRouter(t, pool, firstDist, assets),
		},
		{
			name:    "the process serving the second build",
			dist:    secondDist,
			files:   secondFiles,
			handler: newAssetRouter(t, pool, secondDist, assets),
		},
	}
	builds := []struct {
		name  string
		files map[string][]byte
	}{
		{name: "the first build", files: firstFiles},
		{name: "the second build", files: secondFiles},
	}

	for _, build := range builds {
		for path, want := range build.files {
			if !strings.HasPrefix(path, "assets/") {
				continue
			}
			for _, process := range processes {
				t.Run(build.name+"'s "+path+" from "+process.name, func(t *testing.T) {
					// What the row is for: where the file is not the serving build's own, that
					// process's dist must not hold it, so the 200 below can only have come from
					// the asset store - routes.staticHandler (routes/router.go) reads WebDistDir
					// first and falls back to the AssetStore (routes/assets.go) for what it
					// lacks. The shared runtime chunk is in both dists, and both processes read
					// it from their own.
					if _, own := process.files[path]; !own {
						local := filepath.Join(process.dist, filepath.FromSlash(path))
						if _, err := os.Stat(local); !errors.Is(err, fs.ErrNotExist) {
							t.Fatalf("%s holds %s in its own dist (stat %s: %v), so this row would answer from the file and prove nothing of the asset store",
								process.name, path, local, err)
						}
					}
					server := httptest.NewServer(process.handler)
					defer server.Close()
					response, err := server.Client().Get(server.URL + "/" + path)
					if err != nil {
						t.Fatalf("GET /%s: %v", path, err)
					}
					defer response.Body.Close()
					got, err := io.ReadAll(response.Body)
					if err != nil {
						t.Fatalf("read /%s: %v", path, err)
					}
					if response.StatusCode != http.StatusOK || !bytes.Equal(got, want) {
						t.Fatalf("GET /%s: status %d, %d bytes; want 200 and the %d bytes %s holds",
							path, response.StatusCode, len(got), len(want), build.name)
					}
				})
			}
		}
	}
}

// Each build's source map answers 200 with its own bytes from either process, whichever build that
// process serves, to a signed-in caller: GET /api/v2/source-maps/{file} reads it from the store both
// builds published into (Publish, NewStore), through the router's adapter of that store (apiAssets
// in routes.BuildAppContext), and never from the process's own dist, which holds its own build's
// map alone. A well-formed name no build stored is 404 SOURCE_MAP_NOT_FOUND, the store's miss
// (routes.ErrAssetNotFound) as that adapter answers it to the API, and a request with no credential
// is 401 NO_IDENTITY.
func TestEverySourceMapOfBothBuildsAnswersFromEitherProcess(t *testing.T) {
	pool := storetest.Open(t).Pool
	ctx := context.Background()
	maps := map[string][]byte{
		"index-a1.js.map": []byte(`{"version":3,"file":"index-a1.js","sources":["packages/dispatch/web/src/main.tsx"],"mappings":"AAAA"}`),
		"index-b2.js.map": []byte(`{"version":3,"file":"index-b2.js","sources":["packages/dispatch/web/src/main.tsx"],"mappings":";AAAA"}`),
	}
	firstDist := writeDist(t, map[string][]byte{
		"index.html":                  page("/assets/index-a1.js", "a1"),
		"assets/index-a1.js":          []byte("console.log('a1')"),
		"source-maps/index-a1.js.map": maps["index-a1.js.map"],
	})
	secondDist := writeDist(t, map[string][]byte{
		"index.html":                  page("/assets/index-b2.js", "b2"),
		"assets/index-b2.js":          []byte("console.log('b2')"),
		"source-maps/index-b2.js.map": maps["index-b2.js.map"],
	})
	for _, dist := range []string{firstDist, secondDist} {
		if _, err := Publish(ctx, pool, dist, ""); err != nil {
			t.Fatalf("publish %s: %v", dist, err)
		}
	}

	assets := NewStore(pool)
	// serve is a process serving the build at dist, behind a server the test closes as it ends.
	serve := func(dist string) *httptest.Server {
		server := httptest.NewServer(newAssetRouter(t, pool, dist, assets))
		t.Cleanup(server.Close)
		return server
	}
	processes := []struct {
		name   string
		server *httptest.Server
	}{
		{name: "the process serving the first build", server: serve(firstDist)},
		{name: "the process serving the second build", server: serve(secondDist)},
	}
	// get reads GET /api/v2/source-maps/<file> from server, signed in as a person where signedIn
	// says so and with no credential otherwise.
	get := func(t *testing.T, server *httptest.Server, file string, signedIn bool) (*http.Response, []byte) {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/v2/source-maps/"+file, nil)
		if err != nil {
			t.Fatal(err)
		}
		if signedIn {
			request.Header.Set(identity.UserHeader, "sami@d.example")
		}
		response, err := server.Client().Do(request)
		if err != nil {
			t.Fatalf("GET /api/v2/source-maps/%s: %v", file, err)
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatalf("read /api/v2/source-maps/%s: %v", file, err)
		}
		return response, body
	}
	// requireRefusal fails unless response is status with the refusal code.
	requireRefusal := func(t *testing.T, what string, response *http.Response, body []byte, status int, code string) {
		t.Helper()
		var refusal struct {
			Code string `json:"code"`
		}
		if err := json.Unmarshal(body, &refusal); err != nil || response.StatusCode != status || refusal.Code != code {
			t.Errorf("%s: answered %d %s, want %d %s", what, response.StatusCode, body, status, code)
		}
	}

	for _, process := range processes {
		for file, want := range maps {
			response, got := get(t, process.server, file, true)
			if response.StatusCode != http.StatusOK || !bytes.Equal(got, want) {
				t.Errorf("%s, GET /api/v2/source-maps/%s: status %d, %d bytes; want 200 and the %d bytes its build stored",
					process.name, file, response.StatusCode, len(got), len(want))
			}
			if contentType := response.Header.Get("Content-Type"); contentType != "application/json" {
				t.Errorf("%s, GET /api/v2/source-maps/%s: Content-Type %q, want application/json", process.name, file, contentType)
			}
		}
		response, body := get(t, process.server, "index-ffffff.js.map", true)
		requireRefusal(t, process.name+", a map no build stored", response, body, http.StatusNotFound, "SOURCE_MAP_NOT_FOUND")
		response, body = get(t, process.server, "index-a1.js.map", false)
		requireRefusal(t, process.name+", a map read with no credential", response, body, http.StatusUnauthorized, "NO_IDENTITY")
	}
}
