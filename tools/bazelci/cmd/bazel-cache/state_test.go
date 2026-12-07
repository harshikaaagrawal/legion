package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/bucket"
	"github.com/sjawhar/legion/tools/bazelci/bucket/bucketfake"
	"github.com/sjawhar/legion/tools/bazelci/bytehours"
)

// The state of D's entry, a test for each sequence of writes that reaches it, on //:flaky_test's
// one digest D, whose real runs pass (flip-pass) and fail (flip-fail) for D, and fail in the daily
// audit mode (daily-fail) with no digest and the same input key.

// flipRun uploads one fixture of //:flaky_test as attempt of a new merge-group run.
func flipRun(t *testing.T, h *harness, id int64, name string, attempt int) result {
	t.Helper()
	attempts := oneAttempt("success")
	created := t0.Add(10 * time.Minute)
	if attempt == 2 {
		attempts = twoAttempts("failure", "success")
		created = t0.Add(2*time.Hour + 10*time.Minute)
	}
	h.gh.addRun(runSpec{id: id, event: "merge_group", branch: "gh-readonly-queue/main/pr-1-" + strings.Repeat("0", 40), attempts: attempts})
	h.gh.addJob(id, stage(t, uploads, name, id, attempt).job, created)
	return h.upload(id, attempt, "workflow_run")
}

func flipDigest(t *testing.T) string { return digestOf(t, uploads, "flip-pass", "//:flaky_test") }

func flipPassEntry(t *testing.T) []byte {
	return cacheEntry(t, testdata(uploads, "flip-pass", "cache"), "ac", flipDigest(t))
}

// absent, a first attempt passes D: pass.
func TestStatePassFromAbsent(t *testing.T) {
	h := newHarness(t)
	flipRun(t, h, 401, "flip-pass", 1).require(t, 0, "pass "+bucket.Shared.AC(flipDigest(t)))
	h.requirePass(bucket.Shared.AC(flipDigest(t)), flipPassEntry(t))
}

// absent, any attempt fails D: failure.
func TestStateFailureFromAbsent(t *testing.T) {
	for _, attempt := range []int{1, 2} {
		h := newHarness(t)
		flipRun(t, h, 411, "flip-fail", attempt).require(t, 0)
		h.requireFailure(bucket.Shared.AC(flipDigest(t)))
	}
}

// absent, a later attempt passes D: absent.
func TestStateLaterAttemptPassWritesNothing(t *testing.T) {
	h := newHarness(t)
	flipRun(t, h, 421, "flip-pass", 2).require(t, 0)
	h.absent(bucket.Shared.AC(flipDigest(t)))
}

// pass, any attempt fails D: failure.
func TestFailureReplacesAnEarlierPass(t *testing.T) {
	for _, attempt := range []int{1, 2} {
		h := newHarness(t)
		flipRun(t, h, 431, "flip-pass", 1).require(t, 0)
		pass := h.requirePass(bucket.Shared.AC(flipDigest(t)), flipPassEntry(t))
		flipRun(t, h, 432, "flip-fail", attempt).require(t, 0)
		failure := h.requireFailure(bucket.Shared.AC(flipDigest(t)))
		if failure.Seq <= pass.Seq {
			t.Errorf("the failure is write %d, and the pass it replaced %d", failure.Seq, pass.Seq)
		}
	}
}

// pass, a first attempt passes D again: pass, one write.
func TestStatePassOverPassKeepsTheFirst(t *testing.T) {
	h := newHarness(t)
	flipRun(t, h, 441, "flip-pass", 1).require(t, 0)
	first := h.requirePass(bucket.Shared.AC(flipDigest(t)), flipPassEntry(t))
	flipRun(t, h, 442, "flip-pass", 1).require(t, 0, "entry exists")
	again := h.requirePass(bucket.Shared.AC(flipDigest(t)), flipPassEntry(t))
	if again.Seq != first.Seq || again.Metadata[bucket.MetaRun] != "441" {
		t.Errorf("the entry is write %d of run %s, want the first pass's write %d of run 441", again.Seq, again.Metadata[bucket.MetaRun], first.Seq)
	}
}

// midnightAfter is the time S3 deletes an object a rule of days matches, created at created: the
// creation plus the days, rounded up to the next midnight UTC.
func midnightAfter(created time.Time, days int) time.Time {
	t := created.UTC().AddDate(0, 0, days)
	day := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	if day.Equal(t) {
		return day
	}
	return day.AddDate(0, 0, 1)
}

// rowObjects are the bucket's index rows of the digest in the namespace.
func rowObjects(h *harness, ns bucket.Namespace, digest string) []bucketfake.Object {
	var rows []bucketfake.Object
	for _, name := range h.fake.Names() {
		if strings.HasPrefix(name, string(ns)+"index/v1/") && strings.Contains(name, "/"+digest+"/") {
			o, _ := h.fake.Object(name)
			rows = append(rows, o)
		}
	}
	return rows
}

// pass, the lifecycle rule deletes it at 30 days: absent, and its index row stays until 45. The
// rules are lifecycle.json's (bytehours.SpecRules), which count days from an object's
// creation for an object that carries legion-expire=yes.
func TestStateLifecycleLeavesTheRow(t *testing.T) {
	h := newHarness(t)
	flipRun(t, h, 451, "flip-pass", 1).require(t, 0)
	entry := h.requirePass(bucket.Shared.AC(flipDigest(t)), flipPassEntry(t))
	rows := rowObjects(h, bucket.Shared, flipDigest(t))
	if len(rows) != 1 || rows[0].Tags[bucket.ExpireTag] != "yes" {
		t.Fatalf("the pass's index rows are %+v, want one that carries %s=yes", rows, bucket.ExpireTag)
	}
	rules := bytehours.SpecRules()
	entryGone, rowGone := midnightAfter(entry.Created, 30), midnightAfter(rows[0].Created, 45)
	if deleted := h.fake.Lifecycle(rules, entryGone.Add(-time.Second)); len(deleted) != 0 {
		t.Errorf("before 30 days the rules deleted %v", deleted)
	}
	h.fake.Lifecycle(rules, entryGone)
	h.absent(bucket.Shared.AC(flipDigest(t)))
	if len(rowObjects(h, bucket.Shared, flipDigest(t))) != 1 {
		t.Errorf("the index row went with its entry at 30 days")
	}
	h.fake.Lifecycle(rules, rowGone.Add(-time.Second))
	if len(rowObjects(h, bucket.Shared, flipDigest(t))) != 1 {
		t.Errorf("the index row went before 45 days")
	}
	h.fake.Lifecycle(rules, rowGone)
	if len(rowObjects(h, bucket.Shared, flipDigest(t))) != 0 {
		t.Errorf("the index row outlived 45 days")
	}
}

// failure, any attempt fails D again: failure.
func TestStateFailureOverFailure(t *testing.T) {
	h := newHarness(t)
	flipRun(t, h, 461, "flip-fail", 1).require(t, 0)
	flipRun(t, h, 462, "flip-fail", 2).require(t, 0)
	h.requireFailure(bucket.Shared.AC(flipDigest(t)))
}

// failure, a pass upload overlaps the failure record, in either order: failure.
func TestFailureAndPassInBothOrders(t *testing.T) {
	for _, order := range [][]string{{"flip-pass", "flip-fail"}, {"flip-fail", "flip-pass"}} {
		t.Run(strings.Join(order, "-then-"), func(t *testing.T) {
			h := newHarness(t)
			flipRun(t, h, 471, order[0], 1).require(t, 0)
			flipRun(t, h, 472, order[1], 1).require(t, 0)
			h.requireFailure(bucket.Shared.AC(flipDigest(t)))
		})
	}
}

// failure, a pass upload paused between its read of the bucket and its write while the failure
// is recorded: failure. The pass upload read no entry for D, and its create reaches the bucket
// after the failure: the condition refuses it (412), and the failure stays.
func TestPassPausedBetweenReadAndWrite(t *testing.T) {
	h := newHarness(t)
	d := flipDigest(t)
	hold := h.fake.HoldNext(func(name string) bool { return name == bucket.Shared.AC(d) })
	passed := make(chan result, 1)
	h.gh.addRun(runSpec{id: 481, event: "merge_group", branch: "gh-readonly-queue/main/pr-1-" + strings.Repeat("0", 40), attempts: oneAttempt("success")})
	h.gh.addJob(481, stage(t, uploads, "flip-pass", 481, 1).job, t0.Add(10*time.Minute))
	go func() { passed <- h.upload(481, 1, "workflow_run") }()
	select {
	case <-hold.Reached():
	case r := <-passed:
		t.Fatalf("the pass upload ended before its write of %s reached the bucket:\n%s", bucket.Shared.AC(d), r.out)
	case <-time.After(30 * time.Second):
		t.Fatal("the pass upload's write of the entry never reached the bucket")
	}
	flipRun(t, h, 482, "flip-fail", 1).require(t, 0)
	h.requireFailure(bucket.Shared.AC(d))
	hold.Release()
	var r result
	select {
	case r = <-passed:
	case <-time.After(30 * time.Second):
		t.Fatal("the pass upload did not end after its write was released")
	}
	r.require(t, 0, "entry exists")
	h.requireFailure(bucket.Shared.AC(d))
}

// failure, the lifecycle rule: failure, since a failure entry and its row carry no
// legion-expire=yes, which every rule's filter requires.
func TestStateFailureHasNoExpireTag(t *testing.T) {
	h := newHarness(t)
	flipRun(t, h, 491, "flip-fail", 1).require(t, 0)
	h.requireFailure(bucket.Shared.AC(flipDigest(t)))
	for _, o := range rowObjects(h, bucket.Shared, flipDigest(t)) {
		if len(o.Tags) != 0 {
			t.Errorf("the failure's row %s carries the tags %v", o.Name, o.Tags)
		}
	}
	// Ten years on, the rules have deleted the run's passes (its test.xml generation's entry and
	// its blobs) and left the failure and its row.
	h.fake.Lifecycle(bytehours.SpecRules(), time.Now().AddDate(10, 0, 0))
	h.requireFailure(bucket.Shared.AC(flipDigest(t)))
	if rows := rowsOf(t, h, bucket.Shared, flipDigest(t)); len(rows) != 1 || rows[0].Status != statusFailure {
		t.Errorf("after the rules the failure's rows are %+v, want its one row", rows)
	}
	for _, name := range h.fake.Names() {
		if o, _ := h.fake.Object(name); o.Metadata[bucket.MetaKind] == string(bucket.KindPass) || o.Metadata[bucket.MetaKind] == string(bucket.KindBlob) {
			t.Errorf("after the rules the bucket still holds the %s %s", o.Metadata[bucket.MetaKind], name)
		}
	}
}

// An index row the upload writes reads back through the bucket as the row of the executed spawn:
// its input key (execlog's), digest, status, target, shard, run, attempt, job, invocation and head
// commit (the API's).
func TestIndexRowRoundTrip(t *testing.T) {
	h := newHarness(t)
	flipRun(t, h, 501, "flip-fail", 1).require(t, 0)
	s, a := testSpawn(t, uploads, "flip-fail", "//:flaky_test")
	key, err := a.Log.InputKey(s)
	if err != nil {
		t.Fatal(err)
	}
	name := bucket.Shared.IndexRow(key, s.Digest.Hash, 501, 1, a.Manifest.Origin.BazelUUID, 1)
	data, err := s3Of(h).Read(context.Background(), name)
	if err != nil {
		t.Fatalf("read of %s: %v (the bucket holds %v)", name, err, h.fake.Names())
	}
	got, err := decodeRow(data)
	if err != nil {
		t.Fatal(err)
	}
	want := row{
		Schema: rowSchema, InputKey: key, Digest: s.Digest.Hash, DigestSize: s.Digest.SizeBytes, Status: statusFailure,
		Target: "//:flaky_test", Shard: 1, BazelRun: 1, Run: 501, Attempt: 1, Job: "shard-flip-fail", Invocation: "flip-fail-0000",
		InvocationID: a.Manifest.Origin.BazelUUID, HeadSHA: h.gh.runs[501]["head_sha"].(string),
	}
	if got != want {
		t.Errorf("the row reads back as\n%+v\nwant\n%+v", got, want)
	}
	encoded, err := want.encode()
	if err != nil || !bytes.Equal(encoded, data) {
		t.Errorf("the row's bytes are %s, and its encoding %s (%v)", data, encoded, err)
	}
	if _, err := decodeRow([]byte(strings.Replace(string(data), `"status":"failure"`, `"status":"flaky"`, 1))); err == nil {
		t.Errorf("a row with another status reads")
	}
}

// credentialServers serves an ID token endpoint, as the Actions runtime does for a job with
// id-token: write (ACTIONS_ID_TOKEN_REQUEST_URL and ACTIONS_ID_TOKEN_REQUEST_TOKEN), whose token
// carries the audience asked for and the expiry given, and answers that token and the request's.
func credentialServers(t *testing.T, audience string, idExpiry time.Time) (idToken, request string) {
	t.Helper()
	request = "request-token-value"
	part := func(v any) string {
		data, _ := json.Marshal(v)
		return base64.RawURLEncoding.EncodeToString(data)
	}
	idToken = part(map[string]string{"alg": "RS256", "typ": "JWT"}) + "." +
		part(map[string]any{"iss": "https://token.actions.githubusercontent.com", "aud": audience, "exp": idExpiry.Unix(), "sub": "repo:" + testRepo + ":ref:refs/heads/main"}) +
		".c2lnbmF0dXJl"
	ids := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+request || r.URL.Query().Get("audience") != audience {
			t.Errorf("the ID token request carries %q and the audience %q", r.Header.Get("Authorization"), r.URL.Query().Get("audience"))
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"value": idToken})
	}))
	t.Cleanup(ids.Close)
	t.Setenv("ACTIONS_ID_TOKEN_REQUEST_URL", ids.URL+"/token?api-version=2.0")
	t.Setenv("ACTIONS_ID_TOKEN_REQUEST_TOKEN", request)
	return idToken, request
}
