// Package bytehours meters a bucket's storage over a window in byte-hours, as S3 meters it
// (TimedStorage-ByteHrs, https://docs.aws.amazon.com/AmazonS3/latest/userguide/aws-usage-report-understand.html):
// each object counts its bytes from its write, or the window's start, to its overwrite, its
// deletion, its expiration or the window's end. An object that a lifecycle rule expires counts
// until its expiration time, its creation plus the rule's days rounded up to the next midnight
// UTC (Expiry), because S3 charges no storage after that time, however late it removes the object
// (https://docs.aws.amazon.com/AmazonS3/latest/userguide/lifecycle-expire-general-considerations.html).
// The bucket keeps no versions (its versioning is off), so an overwrite ends the object it
// replaces.
//
// It reads three things: the objects the bucket held at the window's start (a listing, each
// object with its tags), the writes of the window (the upload jobs' request records,
// tools/bazelci/s3record), and the objects it held at the window's end. The
// end listing fills what the records lack: an object it holds that no write gives was written by a
// job whose record is gone (Unrecorded), and an object that is live at the end by the writes and
// the rules but that it lacks was deleted by something no record holds (Unexplained), and counts
// to the window's end, the most it can have cost.
//
// The replay (tools/bazelci/cmd/bazel-replay) hands it its simulated writes, with no object at the
// start and every written object at the end.
package bytehours

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

// GB is S3's GB of storage and of transfer: "1 GB / 1,073,741,824 bytes", as the S3 FAQs'
// conversion of byte-hours to GB-months writes it (https://aws.amazon.com/s3/faqs/).
const GB = 1 << 30

// Object is one object as a listing gives it: its key, its size, its creation (S3's LastModified,
// which an overwrite or a copy sets anew) and its tags.
type Object struct {
	Key     string
	Size    int64
	Created time.Time
	Tags    map[string]string
}

// listedObject is one entry of a listing file: ListObjectsV2's Contents entry as
// `aws s3api list-objects-v2` prints it, with the object's TagSet, as GetObjectTagging answers it,
// added beside its fields.
type listedObject struct {
	Key          *string    `json:"Key"`
	LastModified *time.Time `json:"LastModified"`
	Size         *int64     `json:"Size"`
	StorageClass string     `json:"StorageClass"`
	TagSet       *[]tag     `json:"TagSet"`
}

// ParseListing reads a listing: `{"Contents": [...]}`, each entry with Key, LastModified, Size and
// TagSet ([] for an object with no tag). It refuses an entry with no TagSet, since a listing read
// without tags would make every object one that no rule expires, and an object of another storage
// class than Standard, which the meter does not price.
func ParseListing(data []byte) ([]Object, error) {
	var l struct {
		Contents []listedObject `json:"Contents"`
	}
	if err := json.NewDecoder(bytes.NewReader(data)).Decode(&l); err != nil {
		return nil, fmt.Errorf("listing: %w", err)
	}
	seen := map[string]bool{}
	out := make([]Object, 0, len(l.Contents))
	for i, e := range l.Contents {
		switch {
		case e.Key == nil || *e.Key == "":
			return nil, fmt.Errorf("listing: entry %d has no Key", i+1)
		case e.LastModified == nil:
			return nil, fmt.Errorf("listing: %s has no LastModified", *e.Key)
		case e.Size == nil || *e.Size < 0:
			return nil, fmt.Errorf("listing: %s has no size", *e.Key)
		case e.TagSet == nil:
			return nil, fmt.Errorf("listing: %s has no TagSet: each object's tags (GetObjectTagging) go beside it", *e.Key)
		case e.StorageClass != "" && e.StorageClass != "STANDARD":
			return nil, fmt.Errorf("listing: %s is in the storage class %s, and the meter prices Standard alone", *e.Key, e.StorageClass)
		case seen[*e.Key]:
			return nil, fmt.Errorf("listing: %s is listed twice", *e.Key)
		}
		seen[*e.Key] = true
		o := Object{Key: *e.Key, Size: *e.Size, Created: e.LastModified.UTC()}
		for _, t := range *e.TagSet {
			if o.Tags == nil {
				o.Tags = map[string]string{}
			}
			o.Tags[t.Key] = t.Value
		}
		out = append(out, o)
	}
	return out, nil
}

// Op is what a write does to its key.
type Op int

const (
	// Put writes an object whole: created at Time, of Size bytes, with Tags.
	Put Op = iota
	// Copy copies Source's object onto Key at Time: of its size and with its tags, unless
	// ReplaceTags gives Tags in their place (a tagging directive of REPLACE). A copy of an
	// object onto itself makes it anew, which starts its rule's days again.
	Copy
	// Delete deletes Key's object at Time.
	Delete
)

var opNames = map[Op]string{Put: "put", Copy: "copy", Delete: "delete"}

func (o Op) String() string { return opNames[o] }

// MarshalText writes the op's name.
func (o Op) MarshalText() ([]byte, error) {
	if name, ok := opNames[o]; ok {
		return []byte(name), nil
	}
	return nil, fmt.Errorf("op %d", int(o))
}

// UnmarshalText reads an op's name.
func (o *Op) UnmarshalText(b []byte) error {
	for op, name := range opNames {
		if string(b) == name {
			*o = op
			return nil
		}
	}
	return fmt.Errorf("op %q, neither put, copy nor delete", b)
}

// Write is one write of the window that the bucket answered with success.
type Write struct {
	Op          Op                `json:"op"`
	Key         string            `json:"key"`
	Time        time.Time         `json:"time"`
	Size        int64             `json:"size,omitempty"`
	Tags        map[string]string `json:"tags,omitempty"`
	Source      string            `json:"source,omitempty"`
	ReplaceTags bool              `json:"replace_tags,omitempty"`
}

// Reading is a window's storage.
type Reading struct {
	// ByteHours is the bytes of each object times the hours it was held inside the window.
	ByteHours float64
	// GBMonths is ByteHours as S3 bills it: each hour's bytes over a GB and over the hours of
	// that hour's calendar month (UTC).
	GBMonths float64
	// Objects counts the objects held inside the window, each overwrite a new one.
	Objects int
	// Expired counts the objects a rule expired inside the window.
	Expired int
	// Unrecorded counts the objects of the end listing that no write and no start listing give.
	Unrecorded int
	// Unexplained counts the objects live at the end by the writes and the rules that the end
	// listing lacks; each counts to the window's end.
	Unexplained int
	// UnknownCopies counts the copies whose source no listing and no write gives, and whose size
	// no end listing gives either: each counts 0 bytes.
	UnknownCopies int
	// Conflicts counts the objects of the end listing older than the last write of their key,
	// beyond the margin of one write; the write stands.
	Conflicts int
}

// sameWrite is the most that a write's record and S3's own time of that write (LastModified) can
// differ: the record holds when the request left the runner, whose clock SigV4 holds within 15
// minutes of S3's, and one upload takes a few minutes at most.
const sameWrite = 20 * time.Minute

func within(a, b time.Time) bool {
	d := a.Sub(b)
	return d <= sameWrite && d >= -sameWrite
}

// version is one object of a key's timeline, or a deletion of the key.
type version struct {
	created time.Time
	size    int64
	tags    map[string]string
	delete  bool
	// A copy takes its size and tags (unless replaceTags) from source's object at created;
	// resolved says they are known.
	source      string
	replaceTags bool
	resolved    bool
	// unclaimed marks a start listing's object created inside the window that no write of the
	// window has been matched to yet.
	unclaimed bool
}

// listed is a listing's object; its time, size and tags are S3's own.
func listed(o Object) *version {
	return &version{created: o.Created.UTC(), size: o.Size, tags: o.Tags, resolved: true}
}

// Compute reads the window [start, end) under the rules.
func Compute(start, end time.Time, rules []Rule, startListing []Object, writes []Write, endListing []Object) Reading {
	start, end = start.UTC(), end.UTC()
	var r Reading
	timelines := map[string][]*version{}
	for _, o := range startListing {
		v := listed(o)
		v.unclaimed = !v.created.Before(start)
		timelines[o.Key] = []*version{v}
	}
	sorted := slices.Clone(writes)
	slices.SortStableFunc(sorted, func(a, b Write) int { return a.Time.Compare(b.Time) })
	var copies []*version
	for _, w := range sorted {
		vs := timelines[w.Key]
		t := w.Time.UTC()
		// A start listing read after the window began can hold the object of the key's first write.
		if len(vs) == 1 && vs[0].unclaimed && w.Op != Delete && within(vs[0].created, t) {
			vs[0].unclaimed = false
			continue
		}
		v := &version{created: t}
		switch w.Op {
		case Put:
			v.size, v.tags, v.resolved = w.Size, w.Tags, true
		case Copy:
			v.source, v.replaceTags, v.tags = w.Source, w.ReplaceTags, w.Tags
			copies = append(copies, v)
		case Delete:
			v.delete = true
		}
		timelines[w.Key] = append(vs, v)
	}
	// The copies in time order, so a copy of a copy finds its source resolved.
	for _, c := range copies {
		src := liveAt(timelines[c.source], c)
		if src == nil || !src.resolved {
			continue
		}
		c.size, c.resolved = src.size, true
		if !c.replaceTags {
			c.tags = src.tags
		}
	}
	inEnd := make(map[string]bool, len(endListing))
	for _, e := range endListing {
		inEnd[e.Key] = true
		vs := timelines[e.Key]
		var last *version
		if len(vs) > 0 {
			last = vs[len(vs)-1]
		}
		switch {
		case last != nil && !last.delete && within(last.created, e.Created):
			// The same object: S3's time, size and tags stand.
			last.created, last.size, last.tags, last.resolved = e.Created.UTC(), e.Size, e.Tags, true
		case last == nil,
			last.delete && e.Created.After(last.created.Add(-sameWrite)),
			!last.delete && e.Created.After(last.created.Add(sameWrite)):
			timelines[e.Key] = append(vs, listed(e))
			r.Unrecorded++
		default:
			r.Conflicts++
		}
	}
	for _, c := range copies {
		if !c.resolved {
			r.UnknownCopies++
		}
	}
	for key, vs := range timelines {
		slices.SortStableFunc(vs, func(a, b *version) int { return a.created.Compare(b.created) })
		for i, v := range vs {
			if v.delete {
				continue
			}
			stop := end
			if i+1 < len(vs) && vs[i+1].created.Before(stop) {
				stop = vs[i+1].created
			}
			expired := false
			if exp, ok := Expiry(rules, key, v.size, v.tags, v.created); ok && exp.Before(stop) {
				stop, expired = exp, true
				if exp.After(start) {
					r.Expired++
				}
			}
			from := v.created
			if from.Before(start) {
				from = start
			}
			if !stop.After(from) {
				continue
			}
			r.Objects++
			r.add(v.size, from, stop)
			if i == len(vs)-1 && !expired && !inEnd[key] {
				r.Unexplained++
			}
		}
	}
	return r
}

// liveAt is the object of timeline vs that c, a copy, reads: the latest one before c, or, for a
// copy from another key, the latest one created no later than c; nil where the key has none then.
func liveAt(vs []*version, c *version) *version {
	var live *version
	for _, v := range vs {
		if v == c || v.created.After(c.created) {
			break
		}
		live = v
		if v.delete {
			live = nil
		}
	}
	return live
}

// add counts size bytes held over [from, to), split at each month's start.
func (r *Reading) add(size int64, from, to time.Time) {
	monthSpans(from, to, func(hours, hoursOfMonth float64) {
		bh := float64(size) * hours
		r.ByteHours += bh
		r.GBMonths += bh / GB / hoursOfMonth
	})
}

// monthSpans calls f, in order, for each part of [from, to) that one calendar month (UTC) holds,
// with the part's hours and the hours of its month.
func monthSpans(from, to time.Time, f func(hours, hoursOfMonth float64)) {
	to = to.UTC()
	for t := from.UTC(); t.Before(to); {
		next := monthStart(t).AddDate(0, 1, 0)
		if next.After(to) {
			next = to
		}
		f(next.Sub(t).Hours(), monthHours(t))
		t = next
	}
}

func monthStart(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
}

func monthHours(t time.Time) float64 {
	m := monthStart(t)
	return m.AddDate(0, 1, 0).Sub(m).Hours()
}

// Months is the window [start, end) in months, each hour counted as a share of its calendar
// month (UTC): the share of a monthly allowance that the window takes.
func Months(start, end time.Time) float64 {
	months := 0.0
	monthSpans(start, end, func(hours, hoursOfMonth float64) { months += hours / hoursOfMonth })
	return months
}
