package storetest

import (
	"fmt"
	"io"
	"slices"
	"sync"
	"time"
)

// cloneTiming covers the per-test database alone, from its first admin Acquire through
// store.Open (or through the JIT statement for Empty, which opens no pool). Where Open's template
// was resolved again, its interval starts at the first admin Acquire after that, so the rebuild
// stays out (createTestDatabase); its wait and create still count every admin statement it ran.
type cloneTiming struct {
	start, end         time.Time
	wait, create, open time.Duration
}

type cloneInterval struct{ start, end time.Time }

type cloneStats struct {
	sync.Mutex
	intervals                              []cloneInterval
	wait, waitMax, create, createMax, open time.Duration
}

var clones cloneStats

func (s *cloneStats) record(c *cloneTiming) {
	if c.end.IsZero() {
		return // The create statement never ran.
	}
	s.Lock()
	defer s.Unlock()
	s.intervals = append(s.intervals, cloneInterval{c.start, c.end})
	s.wait += c.wait
	s.waitMax = max(s.waitMax, c.wait)
	s.create += c.create
	s.createMax = max(s.createMax, c.create)
	s.open += c.open
}

// cloneWall merges intervals in start order so parallel clones count only once against the wall.
func cloneWall(intervals []cloneInterval) time.Duration {
	slices.SortFunc(intervals, func(a, b cloneInterval) int { return a.start.Compare(b.start) })
	var wall time.Duration
	var end time.Time
	for _, interval := range intervals {
		start := interval.start
		if start.Before(end) {
			start = end
		}
		if interval.end.After(start) {
			wall += interval.end.Sub(start)
			end = interval.end
		}
	}
	return wall
}

func (s *cloneStats) print(w io.Writer, tests time.Duration) {
	s.Lock()
	defer s.Unlock()
	if len(s.intervals) == 0 {
		tests = 0 // A run that made no clones reports an all-zero summary.
	}
	fmt.Fprintf(w, "storetest clones: n=%d wait_s=%.3f wait_max_s=%.3f create_s=%.3f create_max_s=%.3f open_s=%.3f in_progress_s=%.3f tests_s=%.3f\n",
		len(s.intervals), s.wait.Seconds(), s.waitMax.Seconds(), s.create.Seconds(), s.createMax.Seconds(),
		s.open.Seconds(), cloneWall(s.intervals).Seconds(), tests.Seconds())
}
