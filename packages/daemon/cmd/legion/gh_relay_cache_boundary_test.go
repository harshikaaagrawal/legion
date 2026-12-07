package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func ghCacheBoundary(t *testing.T) *ghRelayCache {
	t.Helper()
	cache := newGhRelayCache()
	cache.dir = filepath.Join(t.TempDir(), "legion-gh")
	cache.now = func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }
	return cache
}

func ghCacheBoundaryRequest(t *testing.T, uri string) *http.Request {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet, "https://api.github.com"+uri, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "token fixture-cache-boundary-token")
	return request
}

func ghCacheBoundaryStore(t *testing.T, cache *ghRelayCache, uri, body string) string {
	t.Helper()
	request := ghCacheBoundaryRequest(t, uri)
	read := cache.request(request, func() { t.Error("unexpected cache error") })
	response := &http.Response{StatusCode: http.StatusOK, Header: ghRelayOK().Headers,
		ContentLength: int64(len(body)), Body: io.NopCloser(strings.NewReader(body))}
	_, capture := read.response(response)
	if capture == nil {
		t.Fatal("eligible response has no capture")
	}
	if _, err := io.Copy(capture, response.Body); err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	capture.store()
	return filepath.Join(cache.dir, ghCacheKey(request))
}

// ghCacheBoundaryPublished stores another call's answer for uri and returns the entry's path and
// its sealed bytes. The other call seals its answer under the same token, beside this cache.
func ghCacheBoundaryPublished(t *testing.T, uri, body string) (published string, sealed []byte) {
	t.Helper()
	published = ghCacheBoundaryStore(t, ghCacheBoundary(t), uri, body)
	sealed, err := os.ReadFile(published)
	if err != nil {
		t.Fatal(err)
	}
	return published, sealed
}

func ghCacheBoundaryHit(t *testing.T, cache *ghRelayCache, uri, body string) {
	t.Helper()
	request := ghCacheBoundaryRequest(t, uri)
	read := cache.request(request, func() { t.Error("unexpected cache error") })
	if read == nil || read.entry == nil || request.Header.Get("If-None-Match") != ghRelayETag {
		t.Fatal("stored answer supplied no validator")
	}
	response, capture := read.response(&http.Response{StatusCode: http.StatusNotModified,
		Header: http.Header{"Etag": {`"not-the-stored-etag"`}}, Body: http.NoBody})
	defer response.Body.Close()
	got, err := io.ReadAll(response.Body)
	if err != nil || string(got) != body || response.StatusCode != http.StatusOK || capture != nil ||
		response.Header.Get("ETag") != ghRelayETag || response.Header.Get("Content-Length") != strconv.Itoa(len(body)) {
		t.Fatalf("revalidation changed the stored answer: status=%d headers=%v body=%q error=%v", response.StatusCode, response.Header, got, err)
	}
}

func ghCacheBoundaryTotal(t *testing.T, cache *ghRelayCache) int64 {
	t.Helper()
	files, err := os.ReadDir(cache.dir)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, file := range files {
		if strings.HasPrefix(file.Name(), ".") {
			continue
		}
		info, err := file.Info()
		if err != nil {
			t.Fatal(err)
		}
		total += info.Size()
	}
	if total > cache.totalBound {
		t.Errorf("stored bytes=%d exceed total bound=%d", total, cache.totalBound)
	}
	recorded, known, err := cache.total()
	if err != nil || !known || recorded < total {
		t.Errorf("recorded total=%d known=%t error=%v, actual=%d", recorded, known, err, total)
	}
	return total
}

func TestTheCacheDropsTheLeastRecentlyUsedPastItsTotal(t *testing.T) {
	t.Parallel()
	cache := ghCacheBoundary(t)
	now := cache.now()
	cache.now = func() time.Time { return now }
	body := strings.Repeat("x", 1024)
	first := ghCacheBoundaryStore(t, cache, "/first", body)
	cache.totalBound = 2 * ghCacheBoundaryTotal(t, cache)
	now = now.Add(time.Minute)
	second := ghCacheBoundaryStore(t, cache, "/second", body)
	ghCacheBoundaryTotal(t, cache)
	now = now.Add(time.Minute)
	before, err := os.ReadFile(first)
	if err != nil {
		t.Fatal(err)
	}
	ghCacheBoundaryHit(t, cache, "/first", body)
	after, err := os.ReadFile(first)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("a 304 rewrote the sealed answer")
	}
	now = now.Add(time.Minute)
	third := ghCacheBoundaryStore(t, cache, "/third", body)
	ghCacheBoundaryTotal(t, cache)
	if _, err := os.Stat(second); !os.IsNotExist(err) {
		t.Errorf("least recently used answer remains: %v", err)
	}
	for _, path := range []string{first, third} {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("recent answer was evicted: %v", err)
		}
	}
	now = now.Add(time.Minute)
	_ = ghCacheBoundaryStore(t, cache, "/fourth", body)
	ghCacheBoundaryTotal(t, cache)
	if _, err := os.Stat(first); !os.IsNotExist(err) {
		t.Errorf("next least recently used answer remains: %v", err)
	}
}

func TestAnEntryExpiresByItsStoredTimeNotItsLastUse(t *testing.T) {
	t.Parallel()
	cache := ghCacheBoundary(t)
	stored := cache.now()
	now := stored
	cache.now = func() time.Time { return now }
	path := ghCacheBoundaryStore(t, cache, "/expires", ghRelayBody)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for minute := 1; minute < 60; minute++ {
		now = stored.Add(time.Duration(minute) * time.Minute)
		ghCacheBoundaryHit(t, cache, "/expires", ghRelayBody)
		info, err := os.Stat(path)
		if err != nil || !info.ModTime().Equal(now) {
			t.Fatalf("hit did not update last use: info=%v error=%v", info, err)
		}
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("hits changed the stored timestamp or sealed answer")
	}
	// Even an mtime in the future cannot extend the authenticated storage lifetime.
	if err := os.Chtimes(path, now.Add(time.Hour), now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	now = stored.Add(time.Hour)
	request := ghCacheBoundaryRequest(t, "/expires")
	read := cache.request(request, func() { t.Error("expiry was counted as a cache error") })
	if read == nil || read.entry != nil || request.Header.Get("If-None-Match") != "" {
		t.Error("an answer used every minute survived its storage lifetime")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("expired entry remains: %v", err)
	}
}

func TestTheCacheAuthenticatesItsClearHeader(t *testing.T) {
	t.Parallel()
	for name, offset := range map[string]int{"version": 0, "stored time": 8, "nonce": 9} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cache := ghCacheBoundary(t)
			path := ghCacheBoundaryStore(t, cache, "/changed-header", ghRelayBody)
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			data[offset] ^= 1
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
			var cacheErrors int
			request := ghCacheBoundaryRequest(t, "/changed-header")
			read := cache.request(request, func() { cacheErrors++ })
			if read == nil || read.entry != nil || request.Header.Get("If-None-Match") != "" || cacheErrors == 0 {
				t.Errorf("changed header was not a counted miss: errors=%d validator=%q", cacheErrors, request.Header.Get("If-None-Match"))
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Errorf("changed entry remains: %v", err)
			}
		})
	}
}

func TestTheCacheStreamsKnownAndUnknownLengthsAcrossItsBound(t *testing.T) {
	t.Parallel()
	const bound = 64 << 10
	for _, known := range []bool{false, true} {
		for _, size := range []int{bound - 1, bound, bound + 1} {
			t.Run(strconv.FormatBool(known)+"/"+strconv.Itoa(size), func(t *testing.T) {
				t.Parallel()
				cache := ghCacheBoundary(t)
				cache.answerBound = bound
				request := ghCacheBoundaryRequest(t, "/bounded")
				read := cache.request(request, func() { t.Error("a bound was counted as a cache error") })
				header := ghRelayOK().Headers
				metadata, err := ghCacheEncodeAnswer(ghCacheAnswer{Status: http.StatusOK, Header: header})
				if err != nil || metadata == nil || len(metadata)+4 > size {
					t.Fatalf("cannot size the complete answer: metadata=%d error=%v", len(metadata), err)
				}
				body := strings.Repeat("x", size-len(metadata)-4)
				length := int64(-1)
				if known {
					length = int64(len(body))
				}
				response, capture := read.response(&http.Response{StatusCode: http.StatusOK, Header: header,
					ContentLength: length, Body: io.NopCloser(strings.NewReader(body))})
				defer response.Body.Close()
				maxCapacity := bound + ghCacheHeaderSize + ghCacheTagSize
				if capture != nil && cap(capture.data) > maxCapacity {
					t.Fatalf("initial buffer capacity=%d exceeds bound=%d", cap(capture.data), maxCapacity)
				}
				var received bytes.Buffer
				var writer io.Writer = &received
				if capture != nil {
					writer = io.MultiWriter(writer, capture)
				}
				if _, err := io.Copy(writer, response.Body); err != nil {
					t.Fatal(err)
				}
				capture.store()
				if received.String() != body {
					t.Fatal("crossing the bound truncated the caller's answer")
				}
				if size > bound && capture != nil && capture.data != nil {
					t.Fatal("oversized stream retained its body buffer")
				}
				if capture != nil && cap(capture.data) > maxCapacity {
					t.Fatalf("grown buffer capacity=%d exceeds bound=%d", cap(capture.data), maxCapacity)
				}
				info, err := os.Stat(filepath.Join(cache.dir, ghCacheKey(request)))
				if size <= bound {
					if err != nil {
						t.Fatal(err)
					}
					if want := int64(size + ghCacheHeaderSize + ghCacheTagSize); info.Size() != want {
						t.Errorf("stored bytes=%d, want complete answer plus fixed envelope=%d", info.Size(), want)
					}
				} else if !os.IsNotExist(err) {
					t.Errorf("oversized complete answer was stored: info=%v error=%v", info, err)
				}
				read = cache.request(ghCacheBoundaryRequest(t, "/bounded"), func() { t.Error("unexpected cache error") })
				if (read.entry != nil) != (size <= bound) {
					t.Errorf("stored=%t for %d complete-answer bytes with bound %d", read.entry != nil, size, bound)
				}
			})
		}
	}
}

func TestTheCacheIncludesHeadersAndEOFTrailersInItsAnswerBound(t *testing.T) {
	t.Parallel()
	for _, field := range []string{"header", "trailer"} {
		for _, body := range []string{"", ghRelayBody} {
			for _, margin := range []int{-1, 0, 1} {
				t.Run(field+"/"+strconv.Itoa(len(body))+"/"+strconv.Itoa(margin), func(t *testing.T) {
					t.Parallel()
					cache := ghCacheBoundary(t)
					header := ghRelayOK().Headers
					const value = "metadata learned from the upstream"
					large := strings.Repeat(value, 8)
					answer := ghCacheAnswer{Status: http.StatusOK, Header: header}
					var trailer http.Header
					if field == "header" {
						header.Set("X-Large", large)
					} else {
						trailer = http.Header{"X-Large": nil}
						answer.Trailer = http.Header{"X-Large": {large}}
					}
					metadata, err := ghCacheEncodeAnswer(answer)
					if err != nil || metadata == nil {
						t.Fatalf("cannot size response metadata: %v", err)
					}
					size := len(body) + len(metadata) + 4
					cache.answerBound = int64(size + margin)
					request := ghCacheBoundaryRequest(t, "/metadata-bound")
					read := cache.request(request, func() { t.Error("a bound was counted as a cache error") })
					response, capture := read.response(&http.Response{
						StatusCode: http.StatusOK, Header: header, Trailer: trailer,
						ContentLength: -1, Body: io.NopCloser(strings.NewReader(body)),
					})
					defer response.Body.Close()
					var received bytes.Buffer
					var writer io.Writer = &received
					if capture != nil {
						writer = io.MultiWriter(writer, capture)
					}
					if _, err := io.Copy(writer, response.Body); err != nil {
						t.Fatal(err)
					}
					if field == "trailer" {
						if capture == nil || capture.data == nil {
							t.Fatal("body was not captured before the transport learned its trailer")
						}
						response.Trailer.Set("X-Large", large)
					}
					capture.store()
					if received.String() != body || response.Header.Get("X-Large")+response.Trailer.Get("X-Large") != large {
						t.Fatal("the cache bound changed the caller's body or metadata")
					}
					if margin < 0 && capture != nil && capture.data != nil {
						t.Fatal("oversized metadata retained its body buffer")
					}
					info, err := os.Stat(filepath.Join(cache.dir, ghCacheKey(request)))
					if margin >= 0 {
						if err != nil {
							t.Fatal(err)
						}
						if want := int64(size + ghCacheHeaderSize + ghCacheTagSize); info.Size() != want {
							t.Errorf("stored bytes=%d, want complete answer plus fixed envelope=%d", info.Size(), want)
						}
					} else if !os.IsNotExist(err) {
						t.Errorf("oversized metadata was stored: info=%v error=%v", info, err)
					}
					read = cache.request(ghCacheBoundaryRequest(t, "/metadata-bound"), func() { t.Error("unexpected cache error") })
					if (read.entry != nil) != (margin >= 0) {
						t.Fatalf("stored=%t for %d complete-answer bytes with bound %d", read.entry != nil, size, cache.answerBound)
					}
					if read.entry != nil && (string(read.entry.body) != body ||
						read.entry.answer.Header.Get("X-Large")+read.entry.answer.Trailer.Get("X-Large") != large) {
						t.Error("stored body or metadata changed")
					}
				})
			}
		}
	}
}

func TestTheCacheRejectsStoredAnswersOverItsCompleteBound(t *testing.T) {
	t.Parallel()
	cache := ghCacheBoundary(t)
	path := ghCacheBoundaryStore(t, cache, "/load-bound", ghRelayBody)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	cache.answerBound = info.Size() - ghCacheHeaderSize - ghCacheTagSize - 1
	if int64(len(ghRelayBody)) >= cache.answerBound {
		t.Fatal("fixture body alone exceeds the injected bound")
	}
	var cacheErrors int
	request := ghCacheBoundaryRequest(t, "/load-bound")
	read := cache.request(request, func() { cacheErrors++ })
	if read == nil || read.entry != nil || request.Header.Get("If-None-Match") != "" || cacheErrors == 0 {
		t.Errorf("oversized complete answer was not a counted miss: errors=%d validator=%q", cacheErrors, request.Header.Get("If-None-Match"))
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("oversized complete answer remains: %v", err)
	}
}

func TestTheCacheKeepsItsMetadataGuardWithinTheAnswerBound(t *testing.T) {
	t.Parallel()
	for _, field := range []string{"header", "trailer"} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			cache := ghCacheBoundary(t)
			request := ghCacheBoundaryRequest(t, "/metadata-guard")
			read := cache.request(request, func() { t.Error("a bound was counted as a cache error") })
			large := strings.Repeat("x", ghCacheMetadataBound)
			upstream := &http.Response{StatusCode: http.StatusOK, Header: ghRelayOK().Headers,
				ContentLength: -1, Body: io.NopCloser(strings.NewReader(ghRelayBody))}
			if field == "header" {
				upstream.Header.Set("X-Large", large)
			} else {
				upstream.Trailer = http.Header{"X-Large": nil}
			}
			response, capture := read.response(upstream)
			defer response.Body.Close()
			if field == "header" && capture != nil {
				t.Fatal("metadata above its own guard allocated a body buffer")
			}
			var stream io.Reader = response.Body
			if capture != nil {
				stream = io.TeeReader(stream, capture)
			}
			received, err := io.ReadAll(stream)
			if err != nil {
				t.Fatal(err)
			}
			if field == "trailer" {
				if capture == nil || capture.data == nil {
					t.Fatal("body was not captured before the transport learned its trailer")
				}
				response.Trailer.Set("X-Large", large)
			}
			capture.store()
			if string(received) != ghRelayBody || response.Header.Get("X-Large")+response.Trailer.Get("X-Large") != large {
				t.Fatal("the metadata guard changed the caller's body or metadata")
			}
			if capture != nil && capture.data != nil {
				t.Fatal("metadata above its own guard retained its body buffer")
			}
			if info, err := os.Stat(filepath.Join(cache.dir, ghCacheKey(request))); !os.IsNotExist(err) {
				t.Errorf("metadata above its own guard was stored: info=%v error=%v", info, err)
			}
		})
	}
}

func TestTheCacheTreatsMissingStorageAsANonfatalMiss(t *testing.T) {
	t.Parallel()
	for _, removeDirectory := range []bool{false, true} {
		t.Run(strconv.FormatBool(removeDirectory), func(t *testing.T) {
			t.Parallel()
			env, proxy := ghRelayRig(t)
			const uri = "/repos/acme/widgets/commits/main"
			proxy.relayReplies("api.github.com", "GET", uri, ghRelayOK())
			first := ghRelayRun(t, env, "api", "repos/acme/widgets/commits/main")
			if first.code != 0 {
				t.Fatalf("initial read failed: %s", first.stderr)
			}
			entries := ghRelayEntryFiles(t, env)
			if removeDirectory {
				if err := os.RemoveAll(filepath.Join(env["XDG_CACHE_HOME"], "legion-gh")); err != nil {
					t.Fatal(err)
				}
			} else {
				for path := range entries {
					if err := os.Remove(path); err != nil {
						t.Fatal(err)
					}
				}
			}
			_ = proxy.relayTake()
			second := ghRelayRun(t, env, "api", "repos/acme/widgets/commits/main")
			requests := proxy.relayTake()
			if second.code != 0 || second.stdout != ghRelayBody || len(requests) != 1 || requests[0].headers.Get("If-None-Match") != "" {
				t.Errorf("trimmer deletion did not become a nonfatal miss: exit=%d stdout=%q requests=%+v", second.code, second.stdout, requests)
			}
			ghRelayWantTotals(t, second.lines(t), 1, 0, 0)
			for _, line := range second.lines(t) {
				if line["cache_errors"] != float64(0) {
					t.Errorf("missing storage is not a cache error: %v", line)
				}
			}
			_ = ghRelayEntryFiles(t, env)
		})
	}
}

func TestTheCacheCountsUnwritableStorageWithoutFailingTheCall(t *testing.T) {
	t.Parallel()
	for _, obstruction := range []string{"directory", "lock", "size"} {
		t.Run(obstruction, func(t *testing.T) {
			t.Parallel()
			env, proxy := ghRelayRig(t)
			dir := filepath.Join(env["XDG_CACHE_HOME"], "legion-gh")
			if obstruction == "directory" {
				// Unlike chmod, a file in place of the directory also refuses writes as root.
				if err := os.WriteFile(dir, []byte("not a cache directory"), 0o600); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := os.Mkdir(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(filepath.Join(dir, "."+obstruction), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			proxy.relayReplies("api.github.com", "GET", "/repos/acme/widgets/commits/main", ghRelayOK())
			run := ghRelayRun(t, env, "api", "repos/acme/widgets/commits/main")
			if run.code != 0 || run.stdout != ghRelayBody {
				t.Fatalf("cache failure failed the request: exit=%d stdout=%q stderr=%s", run.code, run.stdout, run.stderr)
			}
			var cacheErrors float64
			for _, line := range run.lines(t) {
				cacheErrors += line["cache_errors"].(float64)
			}
			if cacheErrors == 0 {
				t.Error("cache failure was not counted")
			}
			ghRelayWantTotals(t, run.lines(t), 1, 0, 0)
		})
	}
}

func TestAnUnansweredRevalidationKeepsTheStoredAnswer(t *testing.T) {
	t.Parallel()
	env, proxy := ghRelayRig(t)
	const uri = "/repos/acme/widgets/commits/main"
	proxy.relayReplies("api.github.com", "GET", uri, ghRelayOK())
	if run := ghRelayRun(t, env, "api", "repos/acme/widgets/commits/main"); run.code != 0 {
		t.Fatalf("initial read failed: %s", run.stderr)
	}
	entries := ghRelayEntryFiles(t, env)
	proxy.relayReplies("api.github.com", "GET", uri, ghRelayReply{Close: true})
	failed := ghRelayRun(t, env, "api", "repos/acme/widgets/commits/main")
	if failed.code == 0 {
		t.Fatal("unanswered upstream request succeeded")
	}
	ghRelayWantTotals(t, failed.lines(t), 0, 0, 0)
	for path, before := range entries {
		after, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(before, after) {
			t.Error("an unanswered revalidation changed the old entry")
		}
	}
	_ = proxy.relayTake()
	proxy.relayReplies("api.github.com", "GET", uri, ghRelayOK())
	run := ghRelayRun(t, env, "api", "repos/acme/widgets/commits/main")
	requests := proxy.relayTake()
	if run.code != 0 || run.stdout != ghRelayBody || len(requests) != 1 || requests[0].headers.Get("If-None-Match") != ghRelayETag {
		t.Errorf("the cached validator was lost after a failed request: exit=%d stdout=%q requests=%+v", run.code, run.stdout, requests)
	}
	ghRelayWantTotals(t, run.lines(t), 0, 1, 0)
}

// The relay stores an answer only after it has streamed the whole body to gh, under the
// request's context. gh disables keep-alives, so it closes its connection at the last byte of a
// Content-Length answer (GitHub sends one: measured on a page of pulls), net/http then cancels
// that context, and the call's end cancels it too. A complete answer must still be stored: a
// store that waits for the pod-wide cache lock, or starts after gh hung up, otherwise drops it,
// and the next read carries no validator and is charged again.
func TestACompleteAnswerIsStoredAfterGhHangsUp(t *testing.T) {
	t.Parallel()
	for _, contended := range []bool{false, true} {
		t.Run(strconv.FormatBool(contended), func(t *testing.T) {
			t.Parallel()
			cache := ghCacheBoundary(t)
			const uri = "/repos/acme/widgets/pulls"
			body := `{"pad":"` + strings.Repeat("x", 256<<10) + `"}`
			hungUp, hangUp := context.WithCancel(context.Background())
			request := ghCacheBoundaryRequest(t, uri).WithContext(hungUp)
			read := cache.request(request, func() { t.Error("a complete answer was not stored: cache error") })
			response := &http.Response{StatusCode: http.StatusOK, Header: ghRelayOK().Headers,
				ContentLength: int64(len(body)), Body: io.NopCloser(strings.NewReader(body))}
			_, capture := read.response(response)
			if capture == nil {
				t.Fatal("eligible response has no capture")
			}
			if _, err := io.Copy(capture, response.Body); err != nil {
				t.Fatal(err)
			}
			stored := make(chan struct{})
			if contended {
				// Another call of the pod holds the cache lock when this answer has been streamed.
				if !ghStateDir(cache.dir, cache.uid) {
					t.Fatal("cache directory")
				}
				lock, err := os.OpenFile(filepath.Join(cache.dir, ".lock"), os.O_CREATE|os.O_RDONLY, 0o600)
				if err != nil {
					t.Fatal(err)
				}
				defer lock.Close()
				if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
					t.Fatal(err)
				}
				go func() {
					defer close(stored)
					capture.store()
				}()
				time.Sleep(200 * time.Millisecond)
				hangUp() // gh read the last byte and closed its connection while the store waited
				time.Sleep(200 * time.Millisecond)
				_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
			} else {
				hangUp() // gh read the last byte and closed its connection before the store began
				go func() {
					defer close(stored)
					capture.store()
				}()
			}
			<-stored
			ghCacheBoundaryHit(t, cache, uri, body)
		})
	}
}

func TestConcurrentCacheStoresKeepTheirRecordedTotalAndBound(t *testing.T) {
	t.Parallel()
	cache := ghCacheBoundary(t)
	cache.totalBound = 8 << 10
	var stores sync.WaitGroup
	for i := range 20 {
		stores.Add(1)
		go func() {
			defer stores.Done()
			// Two writers of each key exercise replacement under the same flock, too.
			ghCacheBoundaryStore(t, cache, "/parallel/"+strconv.Itoa(i/2), strings.Repeat("x", 1024))
		}()
	}
	stores.Wait()
	ghCacheBoundaryTotal(t, cache)
}

// A lookup tells a miss from a refused entry by its open's answer alone. Another call of the pod
// may publish the key just after that open. The lookup must not count an absent key as a cache
// error, and must not remove the entry published after its open, whether the open found the key
// absent or refused what was there. The cache's openEntry publishes it right after the real open
// answers: no timing decides.
func TestALookupKeepsAnEntryPublishedAfterItsOpen(t *testing.T) {
	t.Parallel()
	for _, found := range []string{"absent", "refused"} {
		t.Run(found, func(t *testing.T) {
			t.Parallel()
			const uri = "/repos/acme/widgets/pulls"
			published, sealed := ghCacheBoundaryPublished(t, uri, ghRelayBody)
			cache := ghCacheBoundary(t)
			request := ghCacheBoundaryRequest(t, uri)
			path := filepath.Join(cache.dir, ghCacheKey(request))
			wantErrors := 0
			if found == "refused" {
				if !ghStateDir(cache.dir, cache.uid) {
					t.Fatal("cache directory")
				}
				if err := os.WriteFile(path, []byte("not a cache entry"), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0o644); err != nil {
					t.Fatal(err)
				}
				wantErrors = 1
			}
			opened := false
			cache.openEntry = func(dir, name string, uid int) (*os.File, os.FileInfo, error) {
				file, info, err := ghOpenPrivate(dir, name, uid)
				if opened {
					return file, info, err
				}
				opened = true
				answered := os.IsNotExist(err)
				if found == "refused" {
					answered = err != nil && !os.IsNotExist(err) && info != nil
				}
				if !answered {
					t.Fatalf("the open answered file=%t info=%v error=%v, want the key %s", file != nil, info, err, found)
				}
				// The other call renames its answer in, as ghReplaceFile publishes one.
				if err := os.Rename(published, filepath.Join(dir, name)); err != nil {
					t.Fatal(err)
				}
				return file, info, err
			}
			var cacheErrors int
			read := cache.request(request, func() { cacheErrors++ })
			if !opened {
				t.Fatal("the lookup never opened its entry")
			}
			if read == nil || read.entry != nil || request.Header.Get("If-None-Match") != "" || cacheErrors != wantErrors {
				t.Errorf("the lookup was no miss with %d cache errors: errors=%d validator=%q", wantErrors, cacheErrors, request.Header.Get("If-None-Match"))
			}
			if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, sealed) {
				t.Fatalf("the lookup removed the entry published after its open: %v", err)
			}
			ghCacheBoundaryHit(t, cache, uri, ghRelayBody)
		})
	}
}

// A lookup that opens an entry another call then replaces, renaming its own answer over the key
// before the open's check reads the path, is a miss: it counts no cache error and leaves the new
// answer at the key, as for a key another call publishes after the open found it absent.
func TestALookupMissesAnEntryReplacedAfterItsOpen(t *testing.T) {
	// Not parallel: it replaces ghOpenAt to rename another answer over the entry it opens.
	const uri = "/repos/acme/widgets/pulls"
	const replacedBody = `{"replaced":true}`
	cache := ghCacheBoundary(t)
	path := ghCacheBoundaryStore(t, cache, uri, ghRelayBody)
	published, sealed := ghCacheBoundaryPublished(t, uri, replacedBody)
	openAt := ghOpenAt
	t.Cleanup(func() { ghOpenAt = openAt })
	replaced := false
	ghOpenAt = func(parent int, name string) (int, error) {
		fd, err := openAt(parent, name)
		if err == nil && name == filepath.Base(path) && !replaced {
			replaced = true
			// The other call renames its answer in, as ghReplaceFile publishes one.
			if err := os.Rename(published, path); err != nil {
				t.Error(err)
			}
		}
		return fd, err
	}
	var cacheErrors int
	request := ghCacheBoundaryRequest(t, uri)
	read := cache.request(request, func() { cacheErrors++ })
	if !replaced {
		t.Fatal("the lookup never opened the stored entry")
	}
	if read == nil || read.entry != nil || request.Header.Get("If-None-Match") != "" || cacheErrors != 0 {
		t.Errorf("the replaced entry was no miss without cache errors: errors=%d validator=%q", cacheErrors, request.Header.Get("If-None-Match"))
	}
	if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, sealed) {
		t.Fatalf("the lookup did not leave the answer renamed over its entry: %v", err)
	}
	ghCacheBoundaryHit(t, cache, uri, replacedBody)
}

func TestTheCachePreservesOpaqueHeaderAndBodyBytes(t *testing.T) {
	t.Parallel()
	cache := ghCacheBoundary(t)
	request := ghCacheBoundaryRequest(t, "/opaque")
	read := cache.request(request, nil)
	const opaque = "\x00\xff\xfe"
	response := &http.Response{StatusCode: http.StatusOK, Header: http.Header{
		"Etag": {ghRelayETag}, "X-Opaque": {"\xff"}, "Content-Length": {"3"},
	}, Trailer: http.Header{"X-Trailer": nil}, ContentLength: int64(len(opaque)), Body: http.NoBody}
	_, capture := read.response(response)
	if capture == nil {
		t.Fatal("eligible response has no capture")
	}
	_, _ = capture.Write([]byte(opaque))
	// The transport learns trailer values only after it has streamed the body.
	response.Trailer.Set("X-Trailer", "\xfe")
	capture.store()
	read = cache.request(ghCacheBoundaryRequest(t, "/opaque"), nil)
	if read == nil || read.entry == nil {
		t.Fatal("opaque response was not stored")
	}
	got, _ := read.response(&http.Response{StatusCode: http.StatusNotModified, Body: http.NoBody})
	body, err := io.ReadAll(got.Body)
	_ = got.Body.Close()
	if err != nil || string(body) != opaque || got.Header.Get("X-Opaque") != "\xff" || got.Trailer.Get("X-Trailer") != "\xfe" {
		t.Errorf("stored bytes changed: body=%q header=%q trailer=%q error=%v", body, got.Header.Get("X-Opaque"), got.Trailer.Get("X-Trailer"), err)
	}
}

func TestEitherCallerValidatorBypassesTheCacheWithoutTouchingIt(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"If-None-Match", "If-Modified-Since"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cache := ghCacheBoundary(t)
			path := ghCacheBoundaryStore(t, cache, "/caller", ghRelayBody)
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			stored, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			now := cache.now().Add(30 * time.Minute)
			cache.now = func() time.Time { return now }
			for _, value := range []string{"", "callers-validator"} {
				request := ghCacheBoundaryRequest(t, "/caller")
				request.Header.Set(name, value)
				read := cache.request(request, func() { t.Error("caller validator touched the cache") })
				upstream := &http.Response{StatusCode: http.StatusNotModified, Header: http.Header{"Etag": {"callers-answer"}}, Body: http.NoBody}
				response, capture := read.response(upstream)
				if read != nil || response != upstream || capture != nil || request.Header.Get(name) != value {
					t.Errorf("caller validator or response changed: validator=%q response=%v", request.Header.Get(name), response)
				}
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatal("caller validator changed the stored answer")
			}
			info, err := os.Stat(path)
			if err != nil || !info.ModTime().Equal(stored.ModTime()) {
				t.Errorf("caller validator touched last use: info=%v error=%v", info, err)
			}
		})
	}
}

func TestTheCacheKeepsDifferentAuthoritiesAndAmbiguousCredentialsApart(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"authority", "authorization"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()
			cache := ghCacheBoundary(t)
			ghCacheBoundaryStore(t, cache, "/identity", "original identity")
			request := ghCacheBoundaryRequest(t, "/identity")
			if change == "authority" {
				request.URL.Host = "api.github.com:8443"
			} else {
				request.Header.Add("Authorization", "token another-identity")
			}
			read := cache.request(request, func() { t.Error("unexpected cache error") })
			if request.Header.Get("If-None-Match") != "" {
				t.Error("a different authority or ambiguous credential reused the original validator")
			}
			response, capture := read.response(&http.Response{
				StatusCode: http.StatusOK, Header: ghRelayOK().Headers,
				ContentLength: 14, Body: io.NopCloser(strings.NewReader("other identity")),
			})
			if capture != nil {
				if _, err := io.Copy(capture, response.Body); err != nil {
					t.Fatal(err)
				}
				capture.store()
			}
			_ = response.Body.Close()
			ghCacheBoundaryHit(t, cache, "/identity", "original identity")
		})
	}
}
