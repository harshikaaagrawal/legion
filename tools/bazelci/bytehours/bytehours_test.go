package bytehours_test

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/bytehours"
)

// fixture is testdata/storage.json: c-replay's storage fixture, with its charge computed by hand.
type fixture struct {
	Window struct {
		Start time.Time `json:"start"`
		End   time.Time `json:"end"`
	} `json:"window"`
	Price        float64           `json:"price_per_gb_month"`
	StartListing json.RawMessage   `json:"start_listing"`
	Writes       []bytehours.Write `json:"writes"`
	EndListing   json.RawMessage   `json:"end_listing"`
	Want         struct {
		ByteHours float64 `json:"byte_hours"`
		GBMonths  float64 `json:"gb_months"`
		Dollars   float64 `json:"dollars"`
		Objects   int     `json:"objects"`
		Expired   int     `json:"expired"`
	} `json:"want"`
	Wrong map[string]float64 `json:"wrong"`
}

func readFixture(t *testing.T) fixture {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "storage.json"))
	if err != nil {
		t.Fatal(err)
	}
	var f fixture
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

func listing(t *testing.T, raw []byte) []bytehours.Object {
	t.Helper()
	objects, err := bytehours.ParseListing(raw)
	if err != nil {
		t.Fatal(err)
	}
	return objects
}

func near(a, b float64) bool { return math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b)) }

const gib = 1 << 30

func TestTheStorageFixtureChargesWhatWasComputedByHand(t *testing.T) {
	f := readFixture(t)
	r := bytehours.Compute(f.Window.Start, f.Window.End, bytehours.SpecRules(), listing(t, f.StartListing), f.Writes, listing(t, f.EndListing))
	t.Logf("the storage fixture: %.0f byte-hours (%v GiB-hours), %v GB-months, $%v at $%v a GB-month", r.ByteHours, r.ByteHours/gib, r.GBMonths, r.GBMonths*f.Price, f.Price)
	if !near(r.ByteHours, f.Want.ByteHours) || r.Objects != f.Want.Objects || r.Expired != f.Want.Expired {
		t.Errorf("%v byte-hours (%v GiB-hours) over %d objects, %d expired; want %v (%v), %d and %d",
			r.ByteHours, r.ByteHours/gib, r.Objects, r.Expired, f.Want.ByteHours, f.Want.ByteHours/gib, f.Want.Objects, f.Want.Expired)
	}
	if !near(r.GBMonths, f.Want.GBMonths) || !near(r.GBMonths*f.Price, f.Want.Dollars) {
		t.Errorf("%v GB-months, $%v; want %v and $%v", r.GBMonths, r.GBMonths*f.Price, f.Want.GBMonths, f.Want.Dollars)
	}
	if r.Unrecorded != 0 || r.Unexplained != 0 || r.UnknownCopies != 0 || r.Conflicts != 0 {
		t.Errorf("%+v: the fixture's listings and writes agree, and nothing is left unexplained", r)
	}
	// c-replay's negative control: each wrong reading prints another number than the one
	// computed by hand, so a meter that reads the fixture that way fails the rows above.
	if len(f.Wrong) != 4 {
		t.Fatalf("the fixture names %d wrong readings, and the negative control names four", len(f.Wrong))
	}
	for name, wrong := range f.Wrong {
		if near(wrong, f.Want.ByteHours) || near(wrong, r.ByteHours) {
			t.Errorf("%s gives %v byte-hours, which the fixture does not tell from the right reading", name, wrong)
		}
	}
	// One of them is the meter's own reading with no rule: the expired object then runs on.
	if noRules := bytehours.Compute(f.Window.Start, f.Window.End, nil, listing(t, f.StartListing), f.Writes, listing(t, f.EndListing)); !near(noRules.ByteHours, f.Wrong["the expired object held past its expiration"]) {
		t.Errorf("with no rule the meter reads %v byte-hours, and the fixture's wrong reading is %v", noRules.ByteHours, f.Wrong["the expired object held past its expiration"])
	}
}

func object(key, created string, size int64, tagged bool) bytehours.Object {
	o := bytehours.Object{Key: key, Size: size, Created: mustTime(created)}
	if tagged {
		o.Tags = map[string]string{"legion-expire": "yes"}
	}
	return o
}

func mustTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func TestTheListingsFillWhatTheRecordsLack(t *testing.T) {
	start, end := mustTime("2026-11-28T00:00:00Z"), mustTime("2026-12-05T00:00:00Z")
	startListing := []bytehours.Object{
		// Would expire 2026-11-30T00:00Z, but a copy onto itself makes it anew first.
		object("ac/xx/xxxx", "2026-10-30T15:30:00Z", gib, true),
		// Gone at the end, and nothing says why: counted to the window's end.
		object("index/v1/zzzz", "2026-11-01T00:00:00Z", gib, false),
	}
	writes := []bytehours.Write{
		{Op: bytehours.Copy, Key: "ac/xx/xxxx", Source: "ac/xx/xxxx", Time: mustTime("2026-11-29T00:00:00Z")},
		// A copy from an object no listing and no write gives: its size comes from the end listing.
		{Op: bytehours.Copy, Key: "cas/ww/wwww", Source: "cas/vv/vvvv", Time: mustTime("2026-12-01T00:00:00Z")},
		// The same, gone at the end: its size is unknown.
		{Op: bytehours.Copy, Key: "cas/w2/w2w2", Source: "cas/vv/vvvv", Time: mustTime("2026-12-01T00:00:00Z")},
		{Op: bytehours.Put, Key: "scratch/ac/vv", Size: gib, Time: mustTime("2026-12-01T00:00:00Z")},
		{Op: bytehours.Delete, Key: "scratch/ac/vv", Time: mustTime("2026-12-02T00:00:00Z")},
		// The end listing holds an older object than this write: a conflict, and the write stands.
		{Op: bytehours.Put, Key: "ac/uu/uuuu", Size: gib, Time: mustTime("2026-12-03T00:00:00Z")},
	}
	endListing := []bytehours.Object{
		// S3's own time of the copy, 5 s after the request left the job: the same write.
		object("ac/xx/xxxx", "2026-11-29T00:00:05Z", gib, true),
		// Written by a job whose record is gone.
		object("cas/yy/yyyy", "2026-12-03T00:00:00Z", 2*gib, false),
		object("cas/ww/wwww", "2026-12-01T00:00:01Z", gib, true),
		object("ac/uu/uuuu", "2026-12-02T00:00:00Z", gib, false),
	}
	r := bytehours.Compute(start, end, bytehours.SpecRules(), startListing, writes, endListing)
	// ac/xx/xxxx: 1 GiB the whole window, 168; cas/yy/yyyy: 48 h x 2 GiB, 96; index/v1/zzzz: 168;
	// cas/ww/wwww: 96 h x 1 GiB, 96 (less the second between the request and S3's time);
	// cas/w2/w2w2: 0 bytes; scratch/ac/vv: 24 h; ac/uu/uuuu: 48 h.
	want := (168+96+168+96+24+48)*gib - float64(gib)/3600
	if !near(r.ByteHours, want) {
		t.Errorf("%v GiB-hours, want %v", r.ByteHours/gib, want/gib)
	}
	if r.Objects != 8 || r.Expired != 0 || r.Unrecorded != 1 || r.Unexplained != 2 || r.UnknownCopies != 1 || r.Conflicts != 1 {
		t.Errorf("%+v: want 8 objects, none expired, 1 unrecorded (cas/yy), 2 unexplained (index/v1/zzzz, cas/w2), 1 unknown copy (cas/w2) and 1 conflict (ac/uu)", r)
	}
}

func TestAnObjectExpiredBeforeTheWindowCountsNothing(t *testing.T) {
	// S3 removes an expired object some time after its expiration, and charges nothing after it.
	start, end := mustTime("2026-11-28T00:00:00Z"), mustTime("2026-12-05T00:00:00Z")
	old := object("cas/oo/oooo", "2026-10-01T00:00:00Z", gib, true)
	r := bytehours.Compute(start, end, bytehours.SpecRules(), []bytehours.Object{old}, nil, []bytehours.Object{old})
	if r.ByteHours != 0 || r.Objects != 0 || r.Unexplained != 0 {
		t.Errorf("%+v: an object that expired 2026-11-02 counts nothing in the window", r)
	}
}

func TestMonthsIsTheWindowsShareOfEachMonth(t *testing.T) {
	// 72 h of November's 720 and 96 of December's 744.
	got := bytehours.Months(mustTime("2026-11-28T00:00:00Z"), mustTime("2026-12-05T00:00:00Z"))
	if want := 72.0/720 + 96.0/744; !near(got, want) {
		t.Errorf("%v months, want %v", got, want)
	}
}

func TestAListingMustCarryEachObjectsTags(t *testing.T) {
	for name, raw := range map[string]string{
		"no TagSet":        `{"Contents": [{"Key": "ac/aa/aaaa", "LastModified": "2026-11-20T00:00:00Z", "Size": 1}]}`,
		"another class":    `{"Contents": [{"Key": "ac/aa/aaaa", "LastModified": "2026-11-20T00:00:00Z", "Size": 1, "StorageClass": "GLACIER", "TagSet": []}]}`,
		"a key twice":      `{"Contents": [{"Key": "a", "LastModified": "2026-11-20T00:00:00Z", "Size": 1, "TagSet": []}, {"Key": "a", "LastModified": "2026-11-20T00:00:00Z", "Size": 1, "TagSet": []}]}`,
		"no LastModified":  `{"Contents": [{"Key": "a", "Size": 1, "TagSet": []}]}`,
		"not a listing":    `[]`,
		"a negative size":  `{"Contents": [{"Key": "a", "LastModified": "2026-11-20T00:00:00Z", "Size": -1, "TagSet": []}]}`,
		"an object no key": `{"Contents": [{"LastModified": "2026-11-20T00:00:00Z", "Size": 1, "TagSet": []}]}`,
	} {
		if _, err := bytehours.ParseListing([]byte(raw)); err == nil {
			t.Errorf("%s: the listing was taken", name)
		}
	}
	// An empty bucket's listing: the CLI prints no Contents at all.
	if objects, err := bytehours.ParseListing([]byte(`{"RequestCharged": null}`)); err != nil || len(objects) != 0 {
		t.Errorf("an empty bucket's listing: %v, %v", objects, err)
	}
}
