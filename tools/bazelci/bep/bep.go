// Package bep reads Bazel's newline-delimited JSON build-event stream (--build_event_json_file)
// and holds the invocation artifact that each CI job's collector writes from it: the results
// directory's manifest.json and its report associations (artifact.go), and Bundle, the collector
// itself (bundle.go).
//
// The reader follows the messages of Bazel 8.9.0's build_event_stream.proto
// (https://github.com/bazelbuild/bazel/blob/8.9.0/src/main/java/com/google/devtools/build/lib/buildeventstream/proto/build_event_stream.proto)
// in their proto3 JSON form. It keeps BuildStarted, TargetConfigured, TargetCompleted (or its
// Aborted payload), each TestResult whole (its full BuildEventId.TestResultId and every
// testActionOutput reference), TestSummary and BuildFinished, each with the ordinal of its event:
// the event's line in the stream, from 0.
package bep

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Stream is what a build-event stream holds.
type Stream struct {
	// Events is the count of events read.
	Events        int
	Started       *Started
	Configured    []Configured
	Completed     []Completed
	TestResults   []TestResult
	TestSummaries []TestSummary
	Finished      *Finished
	// ActionsStart is BuildMetrics.timingMetrics.actionsExecutionStartInMs: elapsed time
	// from invocation start to first action, including any overlapping analysis.
	// Nil means the stream does not measure it.
	ActionsStart *time.Duration
	// LastMessage says the stream holds the event Bazel marks as its last.
	LastMessage bool
}

// Started is BuildStarted.
type Started struct {
	Event            int
	UUID             string
	Command          string
	BuildToolVersion string
}

// Configured is TargetConfigured.
type Configured struct {
	Event      int
	Label      string
	Aspect     string
	TargetKind string
	TestSize   string
	Tags       []string
}

// Aborted is the payload of an event whose action did not complete.
type Aborted struct {
	Reason      string
	Description string
}

// Completed is TargetCompleted: Success, or Aborted when the target did not complete.
type Completed struct {
	Event         int
	Label         string
	Configuration string
	Aspect        string
	Success       bool
	Aborted       *Aborted
}

// TestSummary is TestSummary.
type TestSummary struct {
	Event          int
	Label          string
	Configuration  string
	OverallStatus  string
	TotalRunCount  int32
	RunCount       int32
	AttemptCount   int32
	ShardCount     int32
	TotalNumCached int32
}

// Finished is BuildFinished.
type Finished struct {
	Event          int
	OverallSuccess bool
	ExitCode       int32
	ExitName       string
}

// ResultID is BuildEventId.TestResultId whole: Bazel's own run, shard and attempt numbers (from
// 1), not a GitHub attempt or matrix index, and the opaque configuration id.
type ResultID struct {
	Label         string `json:"label"`
	Configuration string `json:"configuration"`
	Run           int32  `json:"run"`
	Shard         int32  `json:"shard"`
	Attempt       int32  `json:"attempt"`
}

// ExecutionInfo is TestResult.ExecutionInfo.
type ExecutionInfo struct {
	Strategy       string
	CachedRemotely bool
	ExitCode       int32
	Hostname       string
	TimeoutSeconds int32
}

// TestResult is one TestResult event: one run, shard and attempt of a test.
type TestResult struct {
	Event int
	ID    ResultID
	// Status is the TestStatus name; NO_STATUS where the event has none.
	Status        string
	StatusDetails string
	// CachedLocally says Bazel's persistent local cache served the result.
	CachedLocally bool
	ExecutionInfo ExecutionInfo
	// Start and Duration are the attempt's testAttemptStart and testAttemptDuration, or their
	// testAttemptStartMillisEpoch and testAttemptDurationMillis forms where the event has only
	// those; zero where it has neither.
	Start    time.Time
	Duration time.Duration
	// Outputs are the testActionOutput references, in the event's order.
	Outputs  []File
	Warnings []string
}

// FileKind is which of File's file fields a reference sets.
type FileKind string

// The kinds of File.
const (
	FileNone     FileKind = ""
	FileURI      FileKind = "uri"
	FileContents FileKind = "contents"
	FileSymlink  FileKind = "symlink"
)

// File is a reference to a file (build_event_stream.proto's File): its name, its path prefix,
// one of a URI, inline contents and an unresolved symlink's target, and the digest and length
// Bazel supplies. Its JSON form is the build-event stream's.
type File struct {
	Name              string
	PathPrefix        []string
	Kind              FileKind
	URI               string
	Contents          []byte
	SymlinkTargetPath string
	Digest            string
	Length            int64
}

// Equal says f and g are the same reference, field for field.
func (f File) Equal(g File) bool {
	return f.Name == g.Name && slices.Equal(f.PathPrefix, g.PathPrefix) && f.Kind == g.Kind && f.URI == g.URI &&
		bytes.Equal(f.Contents, g.Contents) && f.SymlinkTargetPath == g.SymlinkTargetPath && f.Digest == g.Digest && f.Length == g.Length
}

type fileJSON struct {
	Name              string    `json:"name,omitempty"`
	PathPrefix        []string  `json:"pathPrefix,omitempty"`
	URI               *string   `json:"uri,omitempty"`
	Contents          *[]byte   `json:"contents,omitempty"`
	SymlinkTargetPath *string   `json:"symlinkTargetPath,omitempty"`
	Digest            string    `json:"digest,omitempty"`
	Length            int64Text `json:"length,omitempty"`
}

// MarshalJSON writes the reference as the build-event stream does (proto3 JSON).
func (f File) MarshalJSON() ([]byte, error) {
	j := fileJSON{Name: f.Name, PathPrefix: f.PathPrefix, Digest: f.Digest, Length: int64Text(f.Length)}
	switch f.Kind {
	case FileURI:
		j.URI = &f.URI
	case FileContents:
		contents := f.Contents
		if contents == nil {
			contents = []byte{}
		}
		j.Contents = &contents
	case FileSymlink:
		j.SymlinkTargetPath = &f.SymlinkTargetPath
	case FileNone:
	default:
		return nil, fmt.Errorf("a reference of kind %q", f.Kind)
	}
	return json.Marshal(j)
}

// UnmarshalJSON reads the build-event stream's form of a reference.
func (f *File) UnmarshalJSON(data []byte) error {
	var j fileJSON
	if err := json.Unmarshal(data, &j); err != nil {
		return err
	}
	*f = File{Name: j.Name, PathPrefix: j.PathPrefix, Digest: j.Digest, Length: int64(j.Length)}
	set := 0
	if j.URI != nil {
		f.Kind, f.URI = FileURI, *j.URI
		set++
	}
	if j.Contents != nil {
		f.Kind, f.Contents = FileContents, *j.Contents
		if f.Contents == nil {
			f.Contents = []byte{}
		}
		set++
	}
	if j.SymlinkTargetPath != nil {
		f.Kind, f.SymlinkTargetPath = FileSymlink, *j.SymlinkTargetPath
		set++
	}
	if set > 1 {
		return fmt.Errorf("the reference %q sets more than one of uri, contents and symlinkTargetPath", j.Name)
	}
	return nil
}

// int64Text is an int64 that proto3 JSON writes as a string; it reads a number too.
type int64Text int64

func (n int64Text) MarshalJSON() ([]byte, error) {
	return json.Marshal(strconv.FormatInt(int64(n), 10))
}

func (n *int64Text) UnmarshalJSON(data []byte) error {
	s := string(data)
	if unquoted, err := strconv.Unquote(s); err == nil {
		s = unquoted
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return fmt.Errorf("an int64 of %s: %w", data, err)
	}
	*n = int64Text(v)
	return nil
}

type configurationJSON struct {
	ID string `json:"id"`
}

func (c *configurationJSON) id() string {
	if c == nil {
		return ""
	}
	return c.ID
}

type eventJSON struct {
	ID struct {
		Started          *struct{} `json:"started"`
		TargetConfigured *struct {
			Label  string `json:"label"`
			Aspect string `json:"aspect"`
		} `json:"targetConfigured"`
		TargetCompleted *struct {
			Label         string             `json:"label"`
			Configuration *configurationJSON `json:"configuration"`
			Aspect        string             `json:"aspect"`
		} `json:"targetCompleted"`
		TestResult *struct {
			Label         string             `json:"label"`
			Configuration *configurationJSON `json:"configuration"`
			Run           int32              `json:"run"`
			Shard         int32              `json:"shard"`
			Attempt       int32              `json:"attempt"`
		} `json:"testResult"`
		TestSummary *struct {
			Label         string             `json:"label"`
			Configuration *configurationJSON `json:"configuration"`
		} `json:"testSummary"`
		BuildFinished *struct{} `json:"buildFinished"`
		BuildMetrics  *struct{} `json:"buildMetrics"`
	} `json:"id"`
	Started *struct {
		UUID             string `json:"uuid"`
		Command          string `json:"command"`
		BuildToolVersion string `json:"buildToolVersion"`
	} `json:"started"`
	Configured *struct {
		TargetKind string   `json:"targetKind"`
		TestSize   string   `json:"testSize"`
		Tag        []string `json:"tag"`
	} `json:"configured"`
	Completed *struct {
		Success bool `json:"success"`
	} `json:"completed"`
	Aborted *struct {
		Reason      string `json:"reason"`
		Description string `json:"description"`
	} `json:"aborted"`
	TestResult *struct {
		Status                      string    `json:"status"`
		StatusDetails               string    `json:"statusDetails"`
		CachedLocally               bool      `json:"cachedLocally"`
		TestAttemptStart            string    `json:"testAttemptStart"`
		TestAttemptDuration         string    `json:"testAttemptDuration"`
		TestAttemptStartMillisEpoch int64Text `json:"testAttemptStartMillisEpoch"`
		TestAttemptDurationMillis   int64Text `json:"testAttemptDurationMillis"`
		ExecutionInfo               *struct {
			TimeoutSeconds int32  `json:"timeoutSeconds"`
			Strategy       string `json:"strategy"`
			CachedRemotely bool   `json:"cachedRemotely"`
			ExitCode       int32  `json:"exitCode"`
			Hostname       string `json:"hostname"`
		} `json:"executionInfo"`
		TestActionOutput []File   `json:"testActionOutput"`
		Warning          []string `json:"warning"`
	} `json:"testResult"`
	TestSummary *struct {
		OverallStatus  string `json:"overallStatus"`
		TotalRunCount  int32  `json:"totalRunCount"`
		RunCount       int32  `json:"runCount"`
		AttemptCount   int32  `json:"attemptCount"`
		ShardCount     int32  `json:"shardCount"`
		TotalNumCached int32  `json:"totalNumCached"`
	} `json:"testSummary"`
	Finished *struct {
		OverallSuccess bool `json:"overallSuccess"`
		ExitCode       *struct {
			Name string `json:"name"`
			Code int32  `json:"code"`
		} `json:"exitCode"`
	} `json:"finished"`
	BuildMetrics *struct {
		TimingMetrics *struct {
			ActionsStart *int64Text `json:"actionsExecutionStartInMs"`
		} `json:"timingMetrics"`
	} `json:"buildMetrics"`
	LastMessage bool `json:"lastMessage"`
}

// ReadFile reads the build-event stream at path.
func ReadFile(path string) (*Stream, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	s, err := Read(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}

// Read reads a build-event stream: one JSON event per line.
func Read(r io.Reader) (*Stream, error) {
	s := &Stream{}
	in := bufio.NewReader(r)
	for {
		line, err := in.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			if perr := s.event(line); perr != nil {
				return nil, fmt.Errorf("event %d: %w", s.Events, perr)
			}
			s.Events++
		}
		if errors.Is(err, io.EOF) {
			return s, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

func (s *Stream) event(line []byte) error {
	var e eventJSON
	if err := json.Unmarshal(line, &e); err != nil {
		return err
	}
	n := s.Events
	if e.LastMessage {
		s.LastMessage = true
	}
	id := e.ID
	switch {
	case id.Started != nil:
		if e.Started == nil {
			return errors.New("a BuildStarted id with no started payload")
		}
		if s.Started != nil {
			return fmt.Errorf("a second BuildStarted, after event %d", s.Started.Event)
		}
		s.Started = &Started{Event: n, UUID: e.Started.UUID, Command: e.Started.Command, BuildToolVersion: e.Started.BuildToolVersion}
	case id.TargetConfigured != nil:
		c := Configured{Event: n, Label: id.TargetConfigured.Label, Aspect: id.TargetConfigured.Aspect}
		if e.Configured != nil {
			c.TargetKind, c.TestSize, c.Tags = e.Configured.TargetKind, e.Configured.TestSize, e.Configured.Tag
		}
		s.Configured = append(s.Configured, c)
	case id.TargetCompleted != nil:
		c := Completed{Event: n, Label: id.TargetCompleted.Label, Configuration: id.TargetCompleted.Configuration.id(), Aspect: id.TargetCompleted.Aspect}
		if e.Completed != nil {
			c.Success = e.Completed.Success
		}
		if e.Aborted != nil {
			c.Aborted = &Aborted{Reason: e.Aborted.Reason, Description: e.Aborted.Description}
		}
		s.Completed = append(s.Completed, c)
	case id.TestResult != nil:
		tid := id.TestResult
		r := TestResult{Event: n, ID: ResultID{Label: tid.Label, Configuration: tid.Configuration.id(), Run: tid.Run, Shard: tid.Shard, Attempt: tid.Attempt}, Status: "NO_STATUS"}
		if p := e.TestResult; p != nil {
			if p.Status != "" {
				r.Status = p.Status
			}
			r.StatusDetails, r.CachedLocally, r.Outputs, r.Warnings = p.StatusDetails, p.CachedLocally, p.TestActionOutput, p.Warning
			var err error
			if r.Start, r.Duration, err = attemptTime(p.TestAttemptStart, p.TestAttemptDuration, int64(p.TestAttemptStartMillisEpoch), int64(p.TestAttemptDurationMillis)); err != nil {
				return fmt.Errorf("TestResult %+v: %w", r.ID, err)
			}
			if x := p.ExecutionInfo; x != nil {
				r.ExecutionInfo = ExecutionInfo{Strategy: x.Strategy, CachedRemotely: x.CachedRemotely, ExitCode: x.ExitCode, Hostname: x.Hostname, TimeoutSeconds: x.TimeoutSeconds}
			}
		}
		if i := slices.IndexFunc(s.TestResults, func(o TestResult) bool { return o.ID == r.ID }); i >= 0 {
			return fmt.Errorf("a second TestResult for %+v, after event %d", r.ID, s.TestResults[i].Event)
		}
		s.TestResults = append(s.TestResults, r)
	case id.TestSummary != nil:
		t := TestSummary{Event: n, Label: id.TestSummary.Label, Configuration: id.TestSummary.Configuration.id()}
		if p := e.TestSummary; p != nil {
			t.OverallStatus, t.TotalRunCount, t.RunCount, t.AttemptCount, t.ShardCount, t.TotalNumCached = p.OverallStatus, p.TotalRunCount, p.RunCount, p.AttemptCount, p.ShardCount, p.TotalNumCached
		}
		s.TestSummaries = append(s.TestSummaries, t)
	case id.BuildFinished != nil:
		f := &Finished{Event: n}
		if p := e.Finished; p != nil {
			f.OverallSuccess = p.OverallSuccess
			if p.ExitCode != nil {
				f.ExitName, f.ExitCode = p.ExitCode.Name, p.ExitCode.Code
			}
		}
		s.Finished = f
	case id.BuildMetrics != nil:
		if p := e.BuildMetrics; p != nil && p.TimingMetrics != nil && p.TimingMetrics.ActionsStart != nil {
			millis := int64(*p.TimingMetrics.ActionsStart)
			const maxMillis = int64(1<<63-1) / int64(time.Millisecond)
			if millis < 0 || millis > maxMillis {
				return fmt.Errorf("BuildMetrics actionsExecutionStartInMs %d is outside 0..%d milliseconds", millis, maxMillis)
			}
			d := time.Duration(millis) * time.Millisecond
			s.ActionsStart = &d
		}
	}
	return nil
}

// attemptTime reads a TestResult's start (a proto3 JSON Timestamp, RFC 3339) and duration (a
// proto3 JSON Duration, decimal seconds and "s"), each from its millisecond field where the event
// has no Timestamp or Duration form.
func attemptTime(start, duration string, startMillis, durationMillis int64) (time.Time, time.Duration, error) {
	var t time.Time
	switch {
	case start != "":
		var err error
		if t, err = time.Parse(time.RFC3339Nano, start); err != nil {
			return time.Time{}, 0, fmt.Errorf("testAttemptStart: %w", err)
		}
	case startMillis != 0:
		t = time.UnixMilli(startMillis).UTC()
	}
	d := time.Duration(durationMillis) * time.Millisecond
	if duration != "" {
		if !strings.HasSuffix(duration, "s") {
			return time.Time{}, 0, fmt.Errorf("testAttemptDuration %q is no proto3 JSON Duration", duration)
		}
		var err error
		if d, err = time.ParseDuration(duration); err != nil {
			return time.Time{}, 0, fmt.Errorf("testAttemptDuration: %w", err)
		}
	}
	return t, d, nil
}
