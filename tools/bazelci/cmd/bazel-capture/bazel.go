package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/sjawhar/legion/tools/bazelci/bep"
)

// The targets most shapes run: two tests of capture-ws that pass (one writes test.xml and an
// undeclared report), the test of the module capture-ext, and a genrule.
var passTargets = []string{"//:pass_test", "//:reports_test", "@ext//:ext_test", "//:gen"}

func newBazel(opts *options, _, stderr io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "bazel",
		Short: "Capture a build-event stream and a compact execution log for each shape, bazel-remote's bucket objects and a deps query",
		Args:  usageArgs(cobra.NoArgs),
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := opts.resolve(); err != nil {
				return err
			}
			return opts.captureBazel(cmd.Context(), stderr)
		},
	}
}

// bazelCommand is a bazel command in capture-ws (bazelCommandIn).
func (o *options) bazelCommand(args ...string) command {
	return o.bazelCommandIn(filepath.Join(o.testdata, "capture-ws"), args...)
}

// bazelCommandIn is a bazel command of --bazel-version in the workspace dir with the startup
// flags of the pod (tools/bazelci/testdata/README.md), in an environment of PATH, HOME, USER and
// TMPDIR alone (and Go's own variables for go run), so the build events' --client_env holds no
// other variable of the machine.
func (o *options) bazelCommandIn(dir string, args ...string) command {
	keep := []string{"PATH", "HOME", "USER", "TMPDIR"}
	argv := []string{o.bazel}
	if o.bazel == "" {
		argv = []string{"go", "run", "github.com/bazelbuild/bazelisk@" + bazeliskVersion}
		keep = append(keep, "GOPATH", "GOMODCACHE", "GOCACHE", "GOPROXY", "GOFLAGS", "GOTOOLCHAIN")
	}
	argv = append(argv, "--output_user_root="+o.outputUserRoot, "--host_jvm_args=-Xmx1536m")
	argv = append(argv, args...)
	return command{
		dir:  dir,
		keep: keep,
		env:  []string{"USE_BAZEL_VERSION=" + o.bazelVersion, "BAZELISK_HOME=" + o.bazeliskHome},
		args: argv,
	}
}

// otherVersionShapes are the shapes another Bazel version than the tree's (--bazel-version) runs.
var otherVersionShapes = map[string]bool{"cold": true, "disk-hit": true, "audit": true, "expanded": true}

// invocationFlags are the flags of every captured invocation: the pod's resources, the report
// carriage of today's CI (--nozip_undeclared_test_outputs), file:// references in the build
// events, and the two native files written into dir.
func invocationFlags(dir string) []string {
	return []string{
		"--lockfile_mode=off",
		"--symlink_prefix=/",
		"--jobs=1",
		"--local_test_jobs=1",
		"--local_resources=cpu=2",
		"--local_resources=memory=2048",
		"--nozip_undeclared_test_outputs",
		"--nobuild_event_json_file_path_conversion",
		"--build_event_json_file=" + filepath.Join(dir, "bep.json"),
		"--execution_log_compact_file=" + filepath.Join(dir, "execution-log.binpb.zst"),
	}
}

// cacheFlags are a CI job's cache settings: a job-local disk cache, the job's bazel-remote, no
// upload of local results, and only the test reports downloaded.
func cacheFlags(diskCache, remote string) []string {
	return []string{
		"--disk_cache=" + diskCache,
		"--remote_cache=" + remote,
		"--remote_upload_local_results=false",
		"--remote_download_minimal",
		"--remote_download_regex=.*testlogs/.*",
	}
}

func testCommand(o *options, dir string, flags []string, targets ...string) command {
	args := append([]string{"test"}, invocationFlags(dir)...)
	args = append(args, flags...)
	args = append(args, targets...)
	return o.bazelCommand(args...)
}

func (o *options) captureBazel(ctx context.Context, stderr io.Writer) (err error) {
	out := filepath.Join(o.testdata, "bazel")
	if o.bazelVersion != defaultBazelVersion {
		out = filepath.Join(o.testdata, "bazel-"+o.bazelVersion)
	}
	scratch := filepath.Join(o.scratch, "bazel-"+o.bazelVersion)
	if err := freshDir(out); err != nil {
		return err
	}
	if err := freshDir(scratch); err != nil {
		return err
	}
	session := &recorder{stderr: stderr}
	defer func() {
		if serr := session.expect(context.WithoutCancel(ctx), o.bazelCommand("shutdown"), 0); err == nil {
			err = serr
		}
		if werr := session.write(out, "Every command of `bazel-capture bazel`, in the order it ran them."); err == nil {
			err = werr
		}
	}()
	br, err := o.startBazelRemote(ctx, session, filepath.Join(scratch, "bazel-remote"), "--storage_mode=uncompressed")
	if err != nil {
		return err
	}
	defer br.stop()

	diskCold := filepath.Join(scratch, "disk-cache")
	markers := filepath.Join(scratch, "markers")
	// shape runs one captured shape: its setup, its bazel test and its checks, then writes its
	// command.txt; every command also goes in the session's record. Another Bazel version than
	// the tree's runs the shapes of otherVersionShapes alone.
	shape := func(name, header string, body func(r *recorder, dir string) error) error {
		if o.bazelVersion != defaultBazelVersion && !otherVersionShapes[name] {
			return nil
		}
		dir := filepath.Join(out, name)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		r := &recorder{stderr: stderr}
		r.note("shape %s with Bazel %s", name, o.bazelVersion)
		berr := body(r, dir)
		session.lines = append(session.lines, r.lines...)
		if berr != nil {
			return fmt.Errorf("shape %s: %w", name, berr)
		}
		return r.write(dir, header)
	}

	steps := []func() error{
		func() error {
			return shape("cold", "A cold run with a CI job's cache flags, the bazel-remote empty and the disk cache new; disk-cache/ is the disk cache it left.", func(r *recorder, dir string) error {
				if err := freshDir(diskCold); err != nil {
					return err
				}
				if err := r.expect(ctx, o.bazelCommand("clean"), 0); err != nil {
					return err
				}
				if err := r.expect(ctx, testCommand(o, dir, cacheFlags(diskCold, br.grpcURL), passTargets...), 0); err != nil {
					return err
				}
				if err := requireResults(dir, func(t bep.TestResult) error { return strategyIsNot(t, "cache hit") }); err != nil {
					return err
				}
				if err := copyTree(diskCold, filepath.Join(dir, "disk-cache")); err != nil {
					return err
				}
				r.note("copy %s to disk-cache/", diskCold)
				if err := listTree(filepath.Join(dir, "disk-cache"), filepath.Join(dir, "disk-cache.txt")); err != nil {
					return err
				}
				return keepTestlogs(r, dir)
			})
		},
		func() error {
			return shape("disk-hit", "The cold run's targets again after bazel clean, served by the cold run's disk cache.", func(r *recorder, dir string) error {
				if err := r.expect(ctx, o.bazelCommand("clean"), 0); err != nil {
					return err
				}
				if err := r.expect(ctx, testCommand(o, dir, cacheFlags(diskCold, br.grpcURL), passTargets...), 0); err != nil {
					return err
				}
				return requireResults(dir, func(t bep.TestResult) error { return strategyIs(t, "disk cache hit", true) })
			})
		},
		func() error {
			return shape("remote-hit", "The cold run's targets after bazel clean, with a new disk cache, served by bazel-remote, which holds the cold run's disk cache.", func(r *recorder, dir string) error {
				if err := br.seed(ctx, r, diskCold); err != nil {
					return err
				}
				diskRemote := filepath.Join(scratch, "disk-cache-remote-hit")
				if err := freshDir(diskRemote); err != nil {
					return err
				}
				if err := r.expect(ctx, o.bazelCommand("clean"), 0); err != nil {
					return err
				}
				if err := r.expect(ctx, testCommand(o, dir, cacheFlags(diskRemote, br.grpcURL), passTargets...), 0); err != nil {
					return err
				}
				return requireResults(dir, func(t bep.TestResult) error { return strategyIs(t, "remote cache hit", true) })
			})
		},
		func() error {
			return shape("failure", "A test that fails.", func(r *recorder, dir string) error {
				return r.expect(ctx, testCommand(o, dir, cacheFlags(diskCold, br.grpcURL), "//:fail_test"), 3)
			})
		},
		func() error {
			return shape("timeout", "A test that sleeps past --test_timeout=3.", func(r *recorder, dir string) error {
				return r.expect(ctx, testCommand(o, dir, append(cacheFlags(diskCold, br.grpcURL), "--test_timeout=3"), "//:timeout_test"), 3)
			})
		},
		func() error {
			return shape("sharded", "A test with shard_count = 2.", func(r *recorder, dir string) error {
				return r.expect(ctx, testCommand(o, dir, cacheFlags(diskCold, br.grpcURL), "//:sharded_test"), 0)
			})
		},
		func() error {
			return shape("flaky", "A test that fails on its first try and passes on its second under --flaky_test_attempts=2.", func(r *recorder, dir string) error {
				if err := freshDir(markers); err != nil {
					return err
				}
				r.note("empty %s", markers)
				flags := append(cacheFlags(diskCold, br.grpcURL), "--flaky_test_attempts=2", "--test_env=CAPTURE_MARKER_DIR="+markers, "--sandbox_writable_path="+markers)
				if err := r.expect(ctx, testCommand(o, dir, flags, "//:flaky_test"), 0); err != nil {
					return err
				}
				return keepTestlogs(r, dir)
			})
		},
		func() error {
			return shape("audit", "The daily audit mode on the cold run's targets after bazel clean: no cached test result and no remote cache read.", func(r *recorder, dir string) error {
				if err := r.expect(ctx, o.bazelCommand("clean"), 0); err != nil {
					return err
				}
				flags := append(cacheFlags(diskCold, br.grpcURL), "--nocache_test_results", "--noremote_accept_cached")
				if err := r.expect(ctx, testCommand(o, dir, flags, passTargets...), 0); err != nil {
					return err
				}
				return requireResults(dir, func(t bep.TestResult) error { return strategyIsNot(t, "cache hit") })
			})
		},
		func() error {
			return shape("action-cache-hit", "The cold run's targets after the audit run and bazel shutdown: Bazel's persistent action cache serves each test (cachedLocally).", func(r *recorder, dir string) error {
				if err := r.expect(ctx, o.bazelCommand("shutdown"), 0); err != nil {
					return err
				}
				if err := r.expect(ctx, testCommand(o, dir, cacheFlags(diskCold, br.grpcURL), passTargets...), 0); err != nil {
					return err
				}
				return requireResults(dir, func(t bep.TestResult) error {
					if !t.CachedLocally {
						return fmt.Errorf("%s: cachedLocally is false", t.ID.Label)
					}
					return nil
				})
			})
		},
		func() error {
			return shape("expanded", "Bazel's own expansion of the same spawns: after bazel clean and with no cache, one run writes the compact log, and a second run, after bazel clean again, writes Bazel's expanded JSON log (execution-log.json; Bazel takes one log format per invocation). The test spawns run the same inputs both times.", func(r *recorder, dir string) error {
				targets := []string{"//:pass_test", "//:reports_test", "@ext//:ext_test", "//:sharded_test", "//:gen"}
				if err := r.expect(ctx, o.bazelCommand("clean"), 0); err != nil {
					return err
				}
				if err := r.expect(ctx, testCommand(o, dir, nil, targets...), 0); err != nil {
					return err
				}
				if err := r.expect(ctx, o.bazelCommand("clean"), 0); err != nil {
					return err
				}
				flags := invocationFlags(dir)
				for i, f := range flags {
					switch {
					case strings.HasPrefix(f, "--build_event_json_file="):
						// The second run's build events are no fixture.
						flags[i] = "--build_event_json_file=" + filepath.Join(scratch, "expanded-json-run.bep.json")
					case strings.HasPrefix(f, "--execution_log_compact_file="):
						flags[i] = "--execution_log_json_file=" + filepath.Join(dir, "execution-log.json")
					}
				}
				args := append(append([]string{"test"}, flags...), targets...)
				return r.expect(ctx, o.bazelCommand(args...), 0)
			})
		},
		func() error {
			return shape("cut", "The cold run's compact execution log cut inside its last spawn entry: what a writer that stopped mid-entry leaves.", func(r *recorder, dir string) error {
				return cutLog(r, filepath.Join(out, "cold", "execution-log.binpb.zst"), filepath.Join(dir, "execution-log.binpb.zst"))
			})
		},
		func() error {
			if o.bazelVersion != defaultBazelVersion {
				return nil
			}
			return o.captureVariants(ctx, session, stderr, out, scratch)
		},
		func() error {
			if o.bazelVersion != defaultBazelVersion {
				return nil
			}
			dir := filepath.Join(out, "query")
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return err
			}
			r := &recorder{stderr: stderr}
			c := o.bazelCommand("query", "--lockfile_mode=off", "deps(//...)", "--output=streamed_jsonproto")
			c.stdout = filepath.Join(dir, "deps.streamed_jsonproto")
			err := r.expect(ctx, c, 0)
			session.lines = append(session.lines, r.lines...)
			if err != nil {
				return err
			}
			return r.write(dir, "bazel query 'deps(//...)' --output=streamed_jsonproto over capture-ws.")
		},
		func() error {
			br.stop()
			if o.bazelVersion != defaultBazelVersion {
				return nil
			}
			return o.captureBucket(ctx, session, stderr, scratch)
		},
	}
	for _, step := range steps {
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}

// captureBucket runs a bazel-remote whose backend is the recording stand-in, uploads one build's
// results through it, and writes each object the stand-in received.
func (o *options) captureBucket(ctx context.Context, session *recorder, stderr io.Writer, scratch string) error {
	dir := filepath.Join(o.testdata, "bazel-remote-bucket")
	if err := freshDir(dir); err != nil {
		return err
	}
	r := &recorder{stderr: stderr}
	defer func() { session.lines = append(session.lines, r.lines...) }()
	backend, err := startRecordingBackend()
	if err != nil {
		return err
	}
	defer backend.stop()
	r.note("the recording stand-in of bazel-remote's HTTP proxy backend listens at %s (bazel-capture's own Go server)", backend.url())
	br, err := o.startBazelRemote(ctx, r, filepath.Join(scratch, "bazel-remote-proxy"), "--storage_mode=uncompressed", "--http_proxy.url="+backend.url())
	if err != nil {
		return err
	}
	defer br.stop()
	if err := r.expect(ctx, o.bazelCommand("clean"), 0); err != nil {
		return err
	}
	run := filepath.Join(scratch, "bucket-run")
	if err := freshDir(run); err != nil {
		return err
	}
	flags := []string{"--remote_cache=" + br.grpcURL, "--remote_upload_local_results=true"}
	if err := r.expect(ctx, testCommand(o, run, flags, "//:pass_test", "//:gen"), 0); err != nil {
		return err
	}
	if err := backend.quiet(ctx, 5*time.Second); err != nil {
		return err
	}
	r.note("wait until the stand-in has had no PUT for 5 s, then stop bazel-remote")
	br.stop()
	if err := backend.write(dir); err != nil {
		return err
	}
	return r.write(dir, "The objects bazel-remote --storage_mode=uncompressed PUT to its HTTP proxy backend for one build's results: objects/<name> holds each object's bytes, objects.json its name, length and SHA-256, requests.txt every request in order.")
}

func strategyIs(t bep.TestResult, strategy string, cachedRemotely bool) error {
	info := t.ExecutionInfo
	if info.Strategy != strategy || info.CachedRemotely != cachedRemotely {
		return fmt.Errorf("%s: strategy %q cachedRemotely %v, and the shape needs %q and %v", t.ID.Label, info.Strategy, info.CachedRemotely, strategy, cachedRemotely)
	}
	return nil
}

func strategyIsNot(t bep.TestResult, part string) error {
	if strings.Contains(t.ExecutionInfo.Strategy, part) || t.CachedLocally {
		return fmt.Errorf("%s: strategy %q cachedLocally %v, and the shape needs an executed test", t.ID.Label, t.ExecutionInfo.Strategy, t.CachedLocally)
	}
	return nil
}

// checkResults fails unless results holds a TestResult and each passes check.
func checkResults(results []bep.TestResult, check func(bep.TestResult) error) error {
	if len(results) == 0 {
		return errors.New("bep.json has no TestResult")
	}
	for _, t := range results {
		if err := check(t); err != nil {
			return err
		}
	}
	return nil
}

// requireResults fails unless dir/bep.json has a TestResult and each passes check.
func requireResults(dir string, check func(bep.TestResult) error) error {
	s, err := bep.ReadFile(filepath.Join(dir, "bep.json"))
	if err != nil {
		return err
	}
	return checkResults(s.TestResults, check)
}

// shardOrRun is a testlogs subdirectory of one shard or one run of a test.
var shardOrRun = regexp.MustCompile(`^(shard|run)_[0-9]+_of_[0-9]+$`)

// keepTestlogs copies the testlogs directory of each test that dir/bep.json reports into
// dir/testlogs/, at its path under Bazel's testlogs directory, symlinks kept as symlinks: the
// directory of each file:// test.log, less a test_attempts, shard or run directory.
func keepTestlogs(r *recorder, dir string) error {
	s, err := bep.ReadFile(filepath.Join(dir, "bep.json"))
	if err != nil {
		return err
	}
	kept := map[string]bool{}
	for _, t := range s.TestResults {
		found := false
		for _, o := range t.Outputs {
			path, ok := strings.CutPrefix(o.URI, "file://")
			if !ok || o.Name != "test.log" {
				continue
			}
			root, rel, ok := strings.Cut(path, "/testlogs/")
			if !ok {
				continue
			}
			found = true
			test := filepath.Dir(rel)
			for filepath.Base(test) == "test_attempts" || shardOrRun.MatchString(filepath.Base(test)) {
				test = filepath.Dir(test)
			}
			if kept[test] {
				break
			}
			src := filepath.Join(root+"/testlogs", test)
			if err := copyTree(src, filepath.Join(dir, "testlogs", test)); err != nil {
				return err
			}
			r.note("copy %s to testlogs/%s (symlinks kept)", src, test)
			kept[test] = true
			break
		}
		if !found {
			return fmt.Errorf("bep.json names no file:// test.log under a testlogs directory for %s", t.ID.Label)
		}
	}
	return nil
}

// listTree writes one line per file of root: its path, its length and its SHA-256.
func listTree(root, list string) error {
	var b strings.Builder
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		sum, n, err := bep.FileDigest(path)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		fmt.Fprintf(&b, "%s %d %s\n", filepath.ToSlash(rel), n, sum)
		return nil
	})
	if err != nil {
		return err
	}
	return os.WriteFile(list, []byte(b.String()), 0o644)
}

// cutLog writes the log at src cut inside its last spawn entry (ExecLogEntry field 7, Bazel
// 8.9.0's spawn.proto): every whole entry before that one, then the first half of its bytes,
// compressed again as one zstd stream.
func cutLog(r *recorder, src, dst string) error {
	compressed, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	dec, err := zstd.NewReader(nil)
	if err != nil {
		return err
	}
	defer dec.Close()
	data, err := dec.DecodeAll(compressed, nil)
	if err != nil {
		return err
	}
	lastStart, lastEnd := -1, -1
	for off := 0; off < len(data); {
		size, n := protowire.ConsumeVarint(data[off:])
		if n < 0 || off+n+int(size) > len(data) {
			return fmt.Errorf("%s: entry at %d is not whole", src, off)
		}
		entry := data[off+n : off+n+int(size)]
		for len(entry) > 0 {
			num, typ, tn := protowire.ConsumeTag(entry)
			if tn < 0 {
				return fmt.Errorf("%s: entry at %d: %v", src, off, protowire.ParseError(tn))
			}
			vn := protowire.ConsumeFieldValue(num, typ, entry[tn:])
			if vn < 0 {
				return fmt.Errorf("%s: entry at %d: %v", src, off, protowire.ParseError(vn))
			}
			if num == 7 {
				lastStart, lastEnd = off, off+n+int(size)
			}
			entry = entry[tn+vn:]
		}
		off += n + int(size)
	}
	if lastStart < 0 {
		return fmt.Errorf("%s has no spawn entry", src)
	}
	cut := lastStart + (lastEnd-lastStart)/2
	var buf bytes.Buffer
	enc, err := zstd.NewWriter(&buf)
	if err != nil {
		return err
	}
	if _, err := enc.Write(data[:cut]); err != nil {
		return err
	}
	if err := enc.Close(); err != nil {
		return err
	}
	r.note("decompress %s (%d bytes), keep its first %d bytes: every entry before the last spawn entry (bytes %d to %d) and the first half of that entry; compress them again with github.com/klauspost/compress/zstd's default writer into execution-log.binpb.zst", src, len(data), cut, lastStart, lastEnd)
	return os.WriteFile(dst, buf.Bytes(), 0o644)
}
