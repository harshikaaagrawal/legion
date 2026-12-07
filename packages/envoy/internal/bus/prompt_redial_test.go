package bus

import (
	"log/slog"
	"math"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// The waits of WithPromptReconnect, pass by pass of an outage's redials: the first within the
// 50 ms jitter, at once; then each drawn across the whole of [b/2, b), where b starts at 250 ms and
// doubles each pass up to the 2 s cap, which every later pass keeps, however many there are. Each
// row reads the wait at the lowest and the highest draw, and the width the draw was asked for.
func TestPromptRedialWaitsDoubleFromAQuarterSecondToTheCap(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		pass     int
		low, top time.Duration
	}{
		{1, 0, 50 * time.Millisecond},
		{2, 125 * time.Millisecond, 250 * time.Millisecond},
		{3, 250 * time.Millisecond, 500 * time.Millisecond},
		{4, 500 * time.Millisecond, time.Second},
		{5, time.Second, 2 * time.Second},
		{6, time.Second, 2 * time.Second},
		{7, time.Second, 2 * time.Second},
		{64, time.Second, 2 * time.Second},
		{math.MaxInt, time.Second, 2 * time.Second},
	} {
		var width int64
		lowest := promptRedialWait(row.pass, func(n int64) int64 { width = n; return 0 })
		highest := promptRedialWait(row.pass, func(n int64) int64 { return n - 1 })
		if lowest != row.low || highest != row.top-1 || time.Duration(width) != row.top-row.low {
			t.Errorf("pass %d waits [%s, %s] drawn over %s, want [%s, %s) drawn over %s",
				row.pass, lowest, highest, time.Duration(width), row.low, row.top, row.top-row.low)
		}
	}
}

// WithPromptReconnect hands nats.go its waits (CustomReconnectDelayCB, which takes precedence over
// ReconnectWait and its jitter), and a connection without it keeps the second every other
// connection waits.
func TestPromptReconnectSetsTheConnectionsRedialWaits(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name   string
		prompt bool
	}{{"prompt", true}, {"default", false}} {
		t.Run(row.name, func(t *testing.T) {
			opts := appliedRedialSettings(t, connectOpts{promptReconnect: row.prompt}, row.prompt)
			if !row.prompt {
				return
			}
			for pass := 1; pass <= 12; pass++ {
				requireDrawnRedialWait(t, pass, opts.CustomReconnectDelayCB(pass))
			}
		})
	}

	const replacement = 7 * time.Hour
	var calls, drawnPass int
	var drawnWait time.Duration
	take := func(pass int, wait time.Duration) time.Duration {
		calls++
		drawnPass, drawnWait = pass, wait
		return replacement
	}
	for _, row := range []struct {
		name    string
		dial    []DialOption
		prompt  bool
		replace bool
	}{
		{"replace the wait", []DialOption{WithPromptReconnect(), WithRedialWait(take)}, true, true},
		{"replace the wait with the options reversed", []DialOption{WithRedialWait(take), WithPromptReconnect()}, true, true},
		{"keep the drawn wait", []DialOption{WithPromptReconnect(), WithRedialWait(nil)}, true, false},
		{"ignore the option without prompt reconnect", []DialOption{WithRedialWait(take)}, false, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			opts := appliedRedialSettings(t, parseConnectOptions(row.dial), row.prompt)
			if !row.prompt {
				return
			}
			for pass := 1; pass <= 12; pass++ {
				before := calls
				wait := opts.CustomReconnectDelayCB(pass)
				if row.replace {
					if wait != replacement || calls != before+1 || drawnPass != pass {
						t.Fatalf("pass %d: wait %s, take called %d times with last pass %d; want %s and one call for this pass",
							pass, wait, calls-before, drawnPass, replacement)
					}
					wait = drawnWait
				}
				requireDrawnRedialWait(t, pass, wait)
			}
		})
	}
}

// appliedRedialSettings is a connection's options with settings applied over the bus's own, and
// fails the test unless they hold a redial callback exactly when prompt is set, and otherwise
// keep the second every other connection waits.
func appliedRedialSettings(t *testing.T, settings connectOpts, prompt bool) nats.Options {
	t.Helper()
	const name = "prompt-redial-test"
	opts := options(newCallbackLines(slog.Default(), name), name, []string{"nats://127.0.0.1:4222"}, connectCallbacks{}, nil)
	if err := settings.connectionSettings(nats.Name(name))(&opts); err != nil {
		t.Fatalf("apply the settings: %v", err)
	}
	if !prompt {
		if opts.CustomReconnectDelayCB != nil || opts.ReconnectWait != time.Second {
			t.Fatalf("a connection without WithPromptReconnect waits %s with a custom delay set %t, want 1s and none",
				opts.ReconnectWait, opts.CustomReconnectDelayCB != nil)
		}
	} else if opts.CustomReconnectDelayCB == nil {
		t.Fatal("WithPromptReconnect set no redial waits")
	}
	return opts
}

// requireDrawnRedialWait fails the test unless wait lies inside the range promptRedialWait draws
// pass's wait from.
func requireDrawnRedialWait(t *testing.T, pass int, wait time.Duration) {
	t.Helper()
	low := promptRedialWait(pass, func(int64) int64 { return 0 })
	top := promptRedialWait(pass, func(n int64) int64 { return n - 1 })
	if wait < low || wait > top {
		t.Errorf("pass %d drew %s, outside [%s, %s]", pass, wait, low, top)
	}
}
