package bytehours_test

import (
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/bucket"
	"github.com/sjawhar/legion/tools/bazelci/bytehours"
)

// someBytes is the size of an object whose size a case does not vary: above 0, so a rule with
// ObjectSizeGreaterThan 0 holds it.
const someBytes = 100

func TestTheSpecLifecycleParses(t *testing.T) {
	rules, err := bytehours.ParseLifecycle(bytehours.SpecLifecycle)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int{"ac/": 30, "cas/": 31, "index/": 45, "scratch/": 7}
	if len(rules) != len(want) {
		t.Fatalf("%d expiration rules, want %d (the multipart rule expires nothing): %+v", len(rules), len(want), rules)
	}
	for _, r := range rules {
		if days, ok := want[r.Prefix]; !ok || r.Days != days || len(r.Tags) != 1 || r.Tags["legion-expire"] != "yes" {
			t.Errorf("rule %+v, want prefix %q with %d days and the tag legion-expire=yes", r, r.Prefix, days)
		}
	}
}

func TestExpiry(t *testing.T) {
	tagged := map[string]string{"legion-expire": "yes"}
	rules := bytehours.SpecRules()
	for _, c := range []struct {
		name, key string
		tags      map[string]string
		created   string
		want      string // "" for none
	}{
		{"a pass entry: its creation plus 30 days, rounded up to midnight", "ac/ee/eeee", tagged, "2026-10-30T15:30:00Z", "2026-11-30T00:00:00Z"},
		{"a time that is already midnight stays", "ac/ee/eeee", tagged, "2026-11-01T00:00:00Z", "2026-12-01T00:00:00Z"},
		{"a failure entry has no tag", "ac/ee/eeee", nil, "2026-10-30T15:30:00Z", ""},
		{"another tag value", "ac/ee/eeee", map[string]string{"legion-expire": "no"}, "2026-10-30T15:30:00Z", ""},
		{"a blob: 31 days", "cas/ab/abcd", tagged, "2026-11-20T08:00:00Z", "2026-12-22T00:00:00Z"},
		{"an index row: 45 days", "index/v1/k/d/r.json", tagged, "2026-11-20T08:00:00Z", "2027-01-05T00:00:00Z"},
		{"a drill's entry: the scratch/ rule alone", "scratch/ac/ab/abcd", tagged, "2026-11-20T08:00:00Z", "2026-11-28T00:00:00Z"},
		{"a marker matches no prefix", "uploads/1-1", tagged, "2026-11-20T08:00:00Z", ""},
		{"a time in another zone is read in UTC", "ac/ee/eeee", tagged, "2026-10-30T23:30:00-02:00", "2026-12-01T00:00:00Z"},
	} {
		got, ok := bytehours.Expiry(rules, c.key, someBytes, c.tags, mustTime(c.created))
		switch {
		case c.want == "" && ok:
			t.Errorf("%s: expires %s, want never", c.name, got)
		case c.want != "" && (!ok || !got.Equal(mustTime(c.want))):
			t.Errorf("%s: expires %s (%v), want %s", c.name, got, ok, c.want)
		}
	}
}

// lifecycle.json's rules expire each object the upload writes by the name the bucket package
// gives it (bucket.Namespace) and the tag it sets (bucket.ExpireTag): a pass entry 30 days after
// its creation, a blob 31, the index row of a pass 45, and an object of the drills' scratch/ namespace
// 7, whatever other tag it carries; an object without the tag (a failure entry, the row of a
// failure) and the marker, whose prefix no rule names, never. TestExpiry holds the rules on keys
// of its own; this holds them to the names the upload writes.
func TestTheSpecRulesExpireTheUploadsNames(t *testing.T) {
	expire := map[string]string{bucket.ExpireTag: "yes"}
	digest, key := strings.Repeat("ab", 32), strings.Repeat("1", 64)
	created := time.Date(2026, 12, 6, 10, 30, 0, 0, time.UTC)
	rules := bytehours.SpecRules()
	for _, c := range []struct {
		name string
		tags map[string]string
		days int // 0 for never
	}{
		{bucket.Shared.AC(digest), expire, 30},
		{bucket.Shared.CAS(digest), expire, 31},
		{bucket.Shared.IndexRow(key, digest, 1, 1, "u", 0), expire, 45},
		{bucket.Scratch.AC(digest), expire, 7},
		{bucket.Scratch.CAS(digest), map[string]string{bucket.ExpireTag: "yes", "other": "x"}, 7},
		{bucket.Shared.AC(digest), nil, 0},
		{bucket.Shared.IndexRow(key, digest, 1, 1, "u", 0), map[string]string{bucket.ExpireTag: "no"}, 0},
		{bucket.Scratch.AC(digest), nil, 0},
		{bucket.Shared.Marker(1, 1), expire, 0},
	} {
		at, ok := bytehours.Expiry(rules, c.name, someBytes, c.tags, created)
		switch {
		case c.days == 0 && ok:
			t.Errorf("%s with tags %v expires at %s, and no rule matches it", c.name, c.tags, at)
		case c.days == 0:
		case !ok:
			t.Errorf("%s with tags %v never expires, want %d days", c.name, c.tags, c.days)
		case !at.Equal(time.Date(2026, 12, 7+c.days, 0, 0, 0, 0, time.UTC)):
			t.Errorf("%s expires at %s, want midnight after %d days from %s", c.name, at, c.days, created)
		}
	}
}

func TestTheEarliestMatchingRuleWins(t *testing.T) {
	rules := []bytehours.Rule{{Prefix: "ac/", Days: 30}, {Prefix: "ac/x", Days: 2}}
	got, ok := bytehours.Expiry(rules, "ac/xy", someBytes, nil, mustTime("2026-11-01T12:00:00Z"))
	if want := mustTime("2026-11-04T00:00:00Z"); !ok || !got.Equal(want) {
		t.Errorf("expires %s, want %s", got, want)
	}
}

func TestParseLifecycleReadsWhatS3Answers(t *testing.T) {
	// get-bucket-lifecycle-configuration's answer adds TransitionDefaultMinimumObjectSize; a rule
	// that is disabled expires nothing; a Tag filter alone and the deprecated Prefix both read.
	rules, err := bytehours.ParseLifecycle([]byte(`{"TransitionDefaultMinimumObjectSize": "all_storage_classes_128K", "Rules": [
		{"ID": "off", "Filter": {"Prefix": "ac/"}, "Status": "Disabled", "Expiration": {"Days": 1}},
		{"ID": "tag", "Filter": {"Tag": {"Key": "k", "Value": "v"}}, "Status": "Enabled", "Expiration": {"Days": 3}},
		{"ID": "old", "Prefix": "logs/", "Status": "Enabled", "Expiration": {"Days": 9}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(rules) != 2 || rules[0].Tags["k"] != "v" || rules[0].Prefix != "" || rules[0].Days != 3 || rules[1].Prefix != "logs/" || rules[1].Days != 9 {
		t.Errorf("%+v", rules)
	}
	if _, ok := bytehours.Expiry(rules, "ac/x", someBytes, nil, time.Now()); ok {
		t.Error("a disabled rule expired an object")
	}
}

// The bucket's applied rules, as get-bucket-lifecycle-configuration answers them: lifecycle.json's,
// with "ObjectSizeGreaterThan": 0 inside each Filter.And, which the AWS provider of the owner's
// stack adds. They read as lifecycle.json's rules with that size, so a tagged object of 0 bytes
// never expires under them and one of a byte expires on its rule's day; lifecycle.json itself,
// which the package embeds, names no size, so under it the empty object expires too. A size
// alone as a filter reads the same way.
func TestParseLifecycleReadsTheAppliedSizeFilter(t *testing.T) {
	applied, err := bytehours.ParseLifecycle([]byte(`{"TransitionDefaultMinimumObjectSize": "all_storage_classes_128K", "Rules": [
		{"Expiration": {"Days": 30}, "ID": "expire-ac-pass", "Filter": {"And": {"Prefix": "ac/", "Tags": [{"Key": "legion-expire", "Value": "yes"}], "ObjectSizeGreaterThan": 0}}, "Status": "Enabled"},
		{"Expiration": {"Days": 31}, "ID": "expire-cas", "Filter": {"And": {"Prefix": "cas/", "Tags": [{"Key": "legion-expire", "Value": "yes"}], "ObjectSizeGreaterThan": 0}}, "Status": "Enabled"},
		{"Expiration": {"Days": 45}, "ID": "expire-index-pass", "Filter": {"And": {"Prefix": "index/", "Tags": [{"Key": "legion-expire", "Value": "yes"}], "ObjectSizeGreaterThan": 0}}, "Status": "Enabled"},
		{"Expiration": {"Days": 7}, "ID": "expire-scratch", "Filter": {"And": {"Prefix": "scratch/", "Tags": [{"Key": "legion-expire", "Value": "yes"}], "ObjectSizeGreaterThan": 0}}, "Status": "Enabled"},
		{"ID": "abort-multipart", "Filter": {"Prefix": ""}, "Status": "Enabled", "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	spec := bytehours.SpecRules()
	if len(applied) != len(spec) {
		t.Fatalf("%d applied rules, want lifecycle.json's %d: %+v", len(applied), len(spec), applied)
	}
	for i, r := range applied {
		s := spec[i]
		if r.ID != s.ID || r.Prefix != s.Prefix || r.Days != s.Days || !maps.Equal(r.Tags, s.Tags) || r.SizeGreaterThan == nil || *r.SizeGreaterThan != 0 {
			t.Errorf("applied rule %+v, want lifecycle.json's %+v with a size above 0", r, s)
		}
		if s.SizeGreaterThan != nil {
			t.Errorf("lifecycle.json's rule %s reads with a size above %d, and lifecycle.json names none", s.ID, *s.SizeGreaterThan)
		}
	}
	tagged := map[string]string{"legion-expire": "yes"}
	created, want := mustTime("2026-11-01T12:00:00Z"), mustTime("2026-12-03T00:00:00Z")
	if at, ok := bytehours.Expiry(applied, "cas/ab/abcd", 0, tagged, created); ok {
		t.Errorf("an empty blob expires at %s under the applied rules, which keep an object of 0 bytes", at)
	}
	if at, ok := bytehours.Expiry(applied, "cas/ab/abcd", 1, tagged, created); !ok || !at.Equal(want) {
		t.Errorf("a blob of a byte expires at %s (%v) under the applied rules, want %s", at, ok, want)
	}
	if at, ok := bytehours.Expiry(spec, "cas/ab/abcd", 0, tagged, created); !ok || !at.Equal(want) {
		t.Errorf("an empty blob expires at %s (%v) under lifecycle.json, want %s", at, ok, want)
	}
	alone, err := bytehours.ParseLifecycle([]byte(`{"Rules": [{"ID": "big", "Filter": {"ObjectSizeGreaterThan": 10}, "Status": "Enabled", "Expiration": {"Days": 1}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := bytehours.Expiry(alone, "logs/x", 10, nil, created); ok {
		t.Error("an object of 10 bytes expired under a rule for objects above 10")
	}
	if _, ok := bytehours.Expiry(alone, "logs/x", 11, nil, created); !ok {
		t.Error("an object of 11 bytes did not expire under a rule for objects above 10")
	}
}

func TestParseLifecycleRefusesWhatItDoesNotMeter(t *testing.T) {
	for name, raw := range map[string]string{
		"a transition":         `{"Rules": [{"ID": "t", "Filter": {"Prefix": ""}, "Status": "Enabled", "Transitions": [{"Days": 30, "StorageClass": "GLACIER"}]}]}`,
		"an expiration date":   `{"Rules": [{"ID": "d", "Filter": {"Prefix": ""}, "Status": "Enabled", "Expiration": {"Date": "2027-01-01T00:00:00Z"}}]}`,
		"a largest size":       `{"Rules": [{"ID": "s", "Filter": {"And": {"Prefix": "a/", "ObjectSizeLessThan": 10}}, "Status": "Enabled", "Expiration": {"Days": 1}}]}`,
		"a largest size alone": `{"Rules": [{"ID": "l", "Filter": {"ObjectSizeLessThan": 10}, "Status": "Enabled", "Expiration": {"Days": 1}}]}`,
		"a size below 0":       `{"Rules": [{"ID": "b", "Filter": {"And": {"Prefix": "a/", "ObjectSizeGreaterThan": -1}}, "Status": "Enabled", "Expiration": {"Days": 1}}]}`,
		"a size beside Prefix": `{"Rules": [{"ID": "x", "Filter": {"Prefix": "a/", "ObjectSizeGreaterThan": 0}, "Status": "Enabled", "Expiration": {"Days": 1}}]}`,
		"no days":              `{"Rules": [{"ID": "z", "Filter": {"Prefix": ""}, "Status": "Enabled", "Expiration": {"Days": 0}}]}`,
		"an unknown status":    `{"Rules": [{"ID": "u", "Filter": {"Prefix": ""}, "Status": "enabled", "Expiration": {"Days": 1}}]}`,
		"Prefix and Filter":    `{"Rules": [{"ID": "p", "Prefix": "a/", "Filter": {"Prefix": "b/"}, "Status": "Enabled", "Expiration": {"Days": 1}}]}`,
		"noncurrent versions":  `{"Rules": [{"ID": "n", "Filter": {"Prefix": ""}, "Status": "Enabled", "NoncurrentVersionExpiration": {"NoncurrentDays": 1}}]}`,
		"two JSON values":      `{"Rules": []} {"Rules": []}`,
		"delete markers alone": `{"Rules": [{"ID": "m", "Filter": {"Prefix": ""}, "Status": "Enabled", "Expiration": {"ExpiredObjectDeleteMarker": true}}]}`,
	} {
		if rules, err := bytehours.ParseLifecycle([]byte(raw)); err == nil {
			t.Errorf("%s: read as %+v", name, rules)
		}
	}
}
