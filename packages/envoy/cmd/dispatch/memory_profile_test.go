//go:build memory

package main

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Profiling the cold edit (LEGION-504). Not a bound: a measurement the memory tests' servers take
// when DISPATCH_EDIT_PROFILE_OUT names a directory.

const (
	editProfileOutEnv     = "DISPATCH_EDIT_PROFILE_OUT"
	editProfileRepeatsEnv = "DISPATCH_EDIT_PROFILE_REPEATS"
	editProfileShapesEnv  = "DISPATCH_EDIT_PROFILE_SHAPES"
	// heapProfileDirEnv makes a memory test's server sample its live heap: each time the heap
	// grows a step past what the last collection left, it collects and, where the live heap is the
	// most its phase has seen, writes the heap profile as peak-<phase>.pb.gz. The phase is what
	// the test last wrote to the directory's phase file.
	heapProfileDirEnv = "DISPATCH_MEMORY_PROFILE_DIR"
)

func init() {
	dir := os.Getenv(heapProfileDirEnv)
	if os.Getenv(memoryTestServeEnv) != "1" || dir == "" {
		return
	}
	runtime.MemProfileRate = 16 << 10
	if err := os.WriteFile(filepath.Join(dir, "pid"), []byte(strconv.Itoa(os.Getpid())), 0o644); err != nil {
		panic(err)
	}
	go sampleLiveHeap(dir)
}

// sampleLiveHeap writes timeline.tsv, the live heap after a forced collection each time the heap
// grows a step past what the last one left, and peak-<phase>.pb.gz, the heap profile at the most
// live heap each phase reached.
func sampleLiveHeap(dir string) {
	samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/gc/heap/live:bytes"}}
	timeline, err := os.Create(filepath.Join(dir, "timeline.tsv"))
	if err != nil {
		panic(err)
	}
	started := time.Now()
	peaks := map[string]uint64{}
	phase := "start"
	var floor uint64
	for {
		time.Sleep(time.Millisecond)
		if current := readPhase(dir); current != phase {
			phase = current
			if phase == "final" {
				runtime.GC()
				writeProfile(filepath.Join(dir, "final.pb.gz"), "heap")
			}
		}
		metrics.Read(samples[:1])
		heap := samples[0].Value.Uint64()
		if heap < floor {
			floor = heap
		}
		if heap < floor+max(8<<20, floor/16) {
			continue
		}
		runtime.GC()
		metrics.Read(samples)
		live := samples[1].Value.Uint64()
		floor = live
		fmt.Fprintf(timeline, "%d\t%s\t%d\t%d\n", time.Since(started).Milliseconds(), phase, heap>>20, live>>20)
		if live > peaks[phase] {
			peaks[phase] = live
			writeProfile(filepath.Join(dir, "peak-"+phase+".pb.gz"), "heap")
			fmt.Fprintf(timeline, "#peak %s %d MiB\n", phase, live>>20)
		}
	}
}

func readPhase(dir string) string {
	phase, err := os.ReadFile(filepath.Join(dir, "phase"))
	if err != nil {
		return "start"
	}
	return strings.TrimSpace(string(phase))
}

func writeProfile(path, name string) {
	file, err := os.Create(path + ".tmp")
	if err != nil {
		panic(err)
	}
	if err := pprof.Lookup(name).WriteTo(file, 0); err != nil {
		panic(err)
	}
	if err := file.Close(); err != nil {
		panic(err)
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		panic(err)
	}
}

// TestProfileTheColdEditOfTheHeaviestDocuments clones the stored copies of the heaviest
// documents the element limit admits and uploads the repository's documents on separate clones.
// Each row makes a same-length one-word edit on servers that have not loaded its document:
// repeats of the edit and its settlement, each peak logged above idle, then one run that samples
// the server's live heap.
// DISPATCH_EDIT_PROFILE_REPEATS sets the repeats (3), and DISPATCH_EDIT_PROFILE_SHAPES, a comma-
// separated list of names, keeps only those documents.
func TestProfileTheColdEditOfTheHeaviestDocuments(t *testing.T) {
	t.Parallel()
	out := os.Getenv(editProfileOutEnv)
	if out == "" {
		t.Skip(editProfileOutEnv + " names where the profiles go")
	}
	repeats := 3
	if value := os.Getenv(editProfileRepeatsEnv); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			t.Fatal(err)
		}
		repeats = parsed
	}
	only := map[string]bool{}
	for name := range strings.SplitSeq(os.Getenv(editProfileShapesEnv), ",") {
		if name != "" {
			only[name] = true
		}
	}
	profile := func(t *testing.T, memory *memoryHarness, name, artifactID string) {
		words := [2]string{sentinelWord, "wird"}
		edits := 0
		edit := func(server *memoryServer) time.Duration {
			find, with := words[edits%2], words[(edits+1)%2]
			edits++
			started := time.Now()
			answer := server.edit(t, artifactID, map[string]any{"op": "replace", "find": find, "with": with})
			if answer.status != http.StatusOK {
				t.Fatalf("%s: the edit answered %d %.300s", name, answer.status, answer.body)
			}
			return time.Since(started).Round(time.Millisecond)
		}
		for run := range repeats {
			server := memory.start(t)
			var elapsed time.Duration
			editPeak := server.peakAboveIdle(t, func() { elapsed = edit(server) })
			settlePeak := server.peakAboveIdle(t, func() { memory.waitForSettled(t, artifactID) })
			server.stop(t)
			t.Logf("RESULT\t%s\trun %d\tedit %d MiB in %s\tsettlement %d MiB", name, run, editPeak>>20, elapsed, settlePeak>>20)
		}
		dir := filepath.Join(out, strings.NewReplacer("/", "_", " ", "_").Replace(name))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		setPhase := func(phase string) {
			if err := os.WriteFile(filepath.Join(dir, "phase"), []byte(phase), 0o644); err != nil {
				t.Fatal(err)
			}
			time.Sleep(50 * time.Millisecond)
		}
		setPhase("idle")
		memory.env = []string{heapProfileDirEnv + "=" + dir}
		server := memory.start(t)
		memory.env = nil
		time.Sleep(500 * time.Millisecond)
		setPhase("edit")
		elapsed := edit(server)
		setPhase("settle")
		memory.waitForSettled(t, artifactID)
		setPhase("done")
		time.Sleep(2 * time.Second)
		setPhase("final")
		time.Sleep(time.Second)
		server.kill(t)
		t.Logf("PROFILED\t%s\tedit in %s\t%s", name, elapsed, dir)
	}
	for _, shape := range heaviestAdmittedShapes(t) {
		if len(only) > 0 && !only[shape.name] {
			continue
		}
		t.Run(shape.name, func(t *testing.T) {
			t.Parallel()
			memory, artifactID := storedCopyForConsumer(t, shape).open(t)
			profile(t, memory, shape.name, artifactID)
		})
	}
	for _, path := range []string{"docs/superpowers/plans/2026-09-05-dispatch-conversations.md", "scripts/e2e/docs", "packages/envoy/README.md"} {
		if len(only) > 0 && !only[path] {
			continue
		}
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			markdown := readRepositoryMarkdown(t, filepath.Join("..", "..", "..", "..", path)) + "\n\nThe " + sentinelWord + " ends it.\n"
			memory := newMemoryHarness(t)
			writer := memory.start(t)
			upload := writer.upload(t, "json", memory.issue, markdown)
			if upload.status != http.StatusCreated {
				t.Logf("%s: upload answered %d %.300s; not profiled", path, upload.status, upload.body)
				return
			}
			memory.waitForSettlement(t, upload)
			writer.stop(t)
			profile(t, memory, path, upload.artifactID)
		})
	}
}

// readRepositoryMarkdown is the file at path, or, where path is a directory, every Markdown file
// under it in lexical path order, each followed by a newline.
func readRepositoryMarkdown(t *testing.T, path string) string {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !info.IsDir() {
		text, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(text)
	}
	var text strings.Builder
	var readDirectory func(string)
	readDirectory = func(directory string) {
		entries, err := os.ReadDir(directory)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			path := filepath.Join(directory, entry.Name())
			if entry.IsDir() {
				readDirectory(path)
				continue
			}
			if filepath.Ext(path) != ".md" {
				continue
			}
			contents, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			text.Write(contents)
			text.WriteString("\n")
		}
	}
	readDirectory(path)
	if text.Len() == 0 {
		t.Fatalf("%s has no Markdown files", path)
	}
	return text.String()
}
