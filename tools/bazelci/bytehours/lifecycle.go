package bytehours

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// SpecLifecycle is the bucket's lifecycle configuration, the file the bucket's owner hands
// `aws s3api put-bucket-lifecycle-configuration --lifecycle-configuration file://lifecycle.json`.
//
//go:embed lifecycle.json
var SpecLifecycle []byte

// Rule is an enabled lifecycle rule that expires objects: an object whose key starts with Prefix,
// whose tags hold each of Tags and whose size is above SizeGreaterThan, where that is set, expires
// Days after its creation, rounded up to the next midnight UTC (Expiry).
type Rule struct {
	ID     string
	Prefix string
	Tags   map[string]string
	// SizeGreaterThan is the filter's ObjectSizeGreaterThan in bytes; nil where it has none.
	SizeGreaterThan *int64
	Days            int
}

// specRules is SpecLifecycle parsed once; TestTheSpecLifecycleParses holds that it parses.
var specRules = mustParse(SpecLifecycle)

func mustParse(data []byte) []Rule {
	rules, err := ParseLifecycle(data)
	if err != nil {
		panic(fmt.Sprintf("bytehours: the embedded lifecycle.json: %v", err))
	}
	return rules
}

// SpecRules returns the expiration rules of SpecLifecycle.
func SpecRules() []Rule {
	return slices.Clone(specRules)
}

// The lifecycle configuration as put-bucket-lifecycle-configuration takes it and
// get-bucket-lifecycle-configuration answers it
// (https://docs.aws.amazon.com/AmazonS3/latest/API/API_LifecycleRule.html). A field the meter
// does not know is refused, so a rule it cannot read never passes as one that expires nothing.
type lifecycleConfiguration struct {
	Rules []lifecycleRule `json:"Rules"`
	// TransitionDefaultMinimumObjectSize is in the answer of a read; it bears on transitions
	// alone, which no rule may hold here.
	TransitionDefaultMinimumObjectSize string `json:"TransitionDefaultMinimumObjectSize"`
}

type lifecycleRule struct {
	ID string `json:"ID"`
	// Prefix is the rule's filter in the form S3 deprecated, a rule with no Filter.
	Prefix *string          `json:"Prefix"`
	Filter *lifecycleFilter `json:"Filter"`
	Status string           `json:"Status"`
	// Expiration's Date and ExpiredObjectDeleteMarker are known so that they are refused by name.
	Expiration *struct {
		Days                      int     `json:"Days"`
		Date                      *string `json:"Date"`
		ExpiredObjectDeleteMarker *bool   `json:"ExpiredObjectDeleteMarker"`
	} `json:"Expiration"`
	// AbortIncompleteMultipartUpload stops the storage of parts, which no upload makes: the upload
	// program writes each object in one request.
	AbortIncompleteMultipartUpload *struct {
		DaysAfterInitiation int `json:"DaysAfterInitiation"`
	} `json:"AbortIncompleteMultipartUpload"`
}

// lifecycleFilter is a rule's Filter. Of its size keys, the reader models ObjectSizeGreaterThan
// and refuses ObjectSizeLessThan: the bucket's applied rules carry "ObjectSizeGreaterThan": 0
// inside each Filter.And, which the AWS provider of the owner's stack adds to lifecycle.json's
// rules, and get-bucket-lifecycle-configuration answers them so. That key keeps a rule from
// expiring an object of 0 bytes, so refusing it would refuse the bucket's own configuration, and
// dropping it would expire what S3 keeps; no rule here limits an object's largest size.
type lifecycleFilter struct {
	Prefix *string `json:"Prefix"`
	Tag    *tag    `json:"Tag"`
	And    *struct {
		Prefix                *string `json:"Prefix"`
		Tags                  []tag   `json:"Tags"`
		ObjectSizeGreaterThan *int64  `json:"ObjectSizeGreaterThan"`
		ObjectSizeLessThan    *int64  `json:"ObjectSizeLessThan"`
	} `json:"And"`
	ObjectSizeGreaterThan *int64 `json:"ObjectSizeGreaterThan"`
	ObjectSizeLessThan    *int64 `json:"ObjectSizeLessThan"`
}

type tag struct {
	Key   string `json:"Key"`
	Value string `json:"Value"`
}

// ParseLifecycle reads a lifecycle configuration and returns its enabled expiration rules. It
// refuses what it does not meter: a filter by an object's largest size (ObjectSizeLessThan), an
// expiration by date or of delete markers, and any field it does not know (a transition, a
// noncurrent version's expiration).
func ParseLifecycle(data []byte) ([]Rule, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var c lifecycleConfiguration
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("lifecycle configuration: %w", err)
	}
	if dec.More() {
		return nil, errors.New("lifecycle configuration: more than one JSON value")
	}
	var rules []Rule
	for i, lr := range c.Rules {
		name := lr.ID
		if name == "" {
			name = fmt.Sprintf("#%d", i+1)
		}
		r, expires, err := lr.rule()
		if err != nil {
			return nil, fmt.Errorf("lifecycle rule %s: %w", name, err)
		}
		switch lr.Status {
		case "Enabled":
		case "Disabled":
			continue
		default:
			return nil, fmt.Errorf("lifecycle rule %s: status %q, neither Enabled nor Disabled", name, lr.Status)
		}
		if expires {
			rules = append(rules, r)
		}
	}
	return rules, nil
}

// rule reads one rule's filter and expiration; expires is false for a rule that expires nothing.
func (lr lifecycleRule) rule() (r Rule, expires bool, err error) {
	r.ID = lr.ID
	switch f := lr.Filter; {
	case f != nil && lr.Prefix != nil:
		return r, false, errors.New("both Prefix and Filter")
	case f == nil:
		if lr.Prefix != nil {
			r.Prefix = *lr.Prefix
		}
	case f.ObjectSizeLessThan != nil || (f.And != nil && f.And.ObjectSizeLessThan != nil):
		return r, false, errors.New("a filter by an object's largest size, which the meter does not implement")
	case f.And != nil:
		if f.Prefix != nil || f.Tag != nil || f.ObjectSizeGreaterThan != nil {
			return r, false, errors.New("a filter with And beside Prefix, Tag or ObjectSizeGreaterThan")
		}
		if f.And.Prefix != nil {
			r.Prefix = *f.And.Prefix
		}
		for _, t := range f.And.Tags {
			r.addTag(t)
		}
		r.SizeGreaterThan = f.And.ObjectSizeGreaterThan
	case f.Prefix != nil && f.Tag != nil, f.ObjectSizeGreaterThan != nil && (f.Prefix != nil || f.Tag != nil):
		return r, false, errors.New("a filter with more than one of Prefix, Tag and ObjectSizeGreaterThan outside And")
	case f.Prefix != nil:
		r.Prefix = *f.Prefix
	case f.Tag != nil:
		r.addTag(*f.Tag)
	case f.ObjectSizeGreaterThan != nil:
		r.SizeGreaterThan = f.ObjectSizeGreaterThan
	}
	if r.SizeGreaterThan != nil && *r.SizeGreaterThan < 0 {
		return r, false, fmt.Errorf("ObjectSizeGreaterThan %d, below 0", *r.SizeGreaterThan)
	}
	e := lr.Expiration
	switch {
	case e == nil:
		return r, false, nil
	case e.Date != nil:
		return r, false, errors.New("an expiration by date, which the meter does not implement")
	case e.ExpiredObjectDeleteMarker != nil:
		return r, false, errors.New("an expiration of delete markers, which an unversioned bucket has none of")
	case e.Days <= 0:
		return r, false, fmt.Errorf("an expiration after %d days", e.Days)
	}
	r.Days = e.Days
	return r, true, nil
}

func (r *Rule) addTag(t tag) {
	if r.Tags == nil {
		r.Tags = map[string]string{}
	}
	r.Tags[t.Key] = t.Value
}

// matches says whether the rule's filter holds an object with this key, size and tags.
func (r Rule) matches(key string, size int64, tags map[string]string) bool {
	if !strings.HasPrefix(key, r.Prefix) || (r.SizeGreaterThan != nil && size <= *r.SizeGreaterThan) {
		return false
	}
	for k, v := range r.Tags {
		if got, ok := tags[k]; !ok || got != v {
			return false
		}
	}
	return true
}

// Expiry is when the rules expire an object with this key, this size in bytes and these tags,
// created at created: its creation plus a matching rule's days, rounded up to the next midnight
// UTC, as S3 computes it (https://docs.aws.amazon.com/AmazonS3/latest/userguide/intro-lifecycle-rules.html,
// "Days"); a time that is already midnight stays. Where several rules match, the earliest
// expiration wins, since S3 applies the least costly action. It answers false where no rule
// matches: an object with no tag, such as a failure entry, matches none of lifecycle.json's rules,
// and an object of 0 bytes none of the applied rules, whose filters hold ObjectSizeGreaterThan 0.
func Expiry(rules []Rule, key string, size int64, tags map[string]string, created time.Time) (time.Time, bool) {
	var at time.Time
	found := false
	for _, r := range rules {
		if !r.matches(key, size, tags) {
			continue
		}
		t := nextMidnight(created.UTC().AddDate(0, 0, r.Days))
		if !found || t.Before(at) {
			at, found = t, true
		}
	}
	return at, found
}

// nextMidnight is t, a UTC time, rounded up to a midnight UTC.
func nextMidnight(t time.Time) time.Time {
	day := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	if day.Equal(t) {
		return t
	}
	return day.AddDate(0, 0, 1)
}
