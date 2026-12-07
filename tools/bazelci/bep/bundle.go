package bep

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
)

// BundleInput is what Bundle reads and where it writes, after one invocation.
type BundleInput struct {
	// BEP and ExecLog are the invocation's --build_event_json_file and
	// --execution_log_compact_file. The build events' references must be file:// URIs
	// (--nobuild_event_json_file_path_conversion), so each names a file on the runner.
	BEP     string
	ExecLog string
	// DiskCache is the job's --disk_cache directory, whose ac/ and cas/ go to cache/bazel-new/;
	// empty for a run with no disk cache, whose cache artifact holds invocation-id.txt alone.
	DiskCache string
	// Origin is the run's; Bundle sets its BazelUUID from the build events.
	Origin Origin
	// Results and Cache are the two directories Bundle writes; each must be missing or empty.
	Results string
	Cache   string
}

// reference is one testActionOutput reference that Bundle copies.
type reference struct {
	result *TestResult
	output int
	file   File
	// source is a file:// reference's local path.
	source string
	// dir is the index of its directory in the plan, and rel its path within it.
	dir int
	rel string
}

// plannedDir is one testlogs/dNNNNNN directory before it is copied.
type plannedDir struct {
	source string
	// whole says the source directory is copied whole (a testlogs directory a test.log names);
	// otherwise only the references in it are copied.
	whole   bool
	origins []OutputRef
	members []Member
}

// Bundle collects one invocation into in.Results and in.Cache (the layout of artifact.go): it
// copies the two native files unchanged, copies each report a TestResult references and each
// testlogs directory that holds a test.log it references (each source once, a symlink kept as a
// symlink and not followed, inline contents written as a file), writes manifest.json, and
// writes invocation-id.txt and the disk cache's ac/ and cas/. It reads no action digest, so a
// result whose spawn has none (the uncached audit) is collected like any other. A compact log cut
// short, and a reference whose file is unavailable, are errors, after which no manifest.json is
// written.
func Bundle(in BundleInput) (*Manifest, error) {
	stream, err := ReadFile(in.BEP)
	if err != nil {
		return nil, err
	}
	log, err := readWholeLog(in.ExecLog)
	if err != nil {
		return nil, err
	}
	if err := sameInvocation(stream, log, ""); err != nil {
		return nil, err
	}
	for _, dir := range []string{in.Results, in.Cache} {
		if err := emptyDir(dir); err != nil {
			return nil, err
		}
	}
	origin := in.Origin
	origin.BazelUUID = stream.Started.UUID
	if err := origin.validate(); err != nil {
		return nil, err
	}
	for _, f := range [][2]string{{in.BEP, "bep.json"}, {in.ExecLog, "execution-log.binpb.zst"}} {
		if _, err := copyFile(f[0], filepath.Join(in.Results, f[1]), nil); err != nil {
			return nil, err
		}
	}
	m := &Manifest{SchemaVersion: SchemaVersion, Origin: origin, Directories: []Directory{}, Results: []ResultReports{}}
	refs, dirs, err := plan(stream)
	if err != nil {
		return nil, err
	}
	var unavailable []error
	for i := range dirs {
		d := &dirs[i]
		dst := filepath.Join(in.Results, filepath.FromSlash(directoryPath(i+1)))
		if err := os.MkdirAll(dst, 0o755); err != nil {
			return nil, err
		}
		if d.whole {
			if err := d.copyWhole(dst, directoryPath(i+1)); err != nil {
				if !errors.Is(err, fs.ErrNotExist) {
					return nil, err
				}
				unavailable = append(unavailable, fmt.Errorf("the testlogs directory %s: %w", d.source, err))
			}
		}
	}
	reports := map[*TestResult][]Report{}
	for _, r := range refs {
		rep, err := r.collect(in.Results, dirs)
		if errors.Is(err, fs.ErrNotExist) {
			unavailable = append(unavailable, fmt.Errorf("the report %s of %s (%s) is unavailable: %w", r.file.Name, describe(*r.result), referenceText(r.file), err))
			continue
		}
		if err != nil {
			return nil, err
		}
		reports[r.result] = append(reports[r.result], rep)
	}
	if len(unavailable) > 0 {
		return nil, errors.Join(unavailable...)
	}
	for i, d := range dirs {
		slices.SortFunc(d.members, func(a, b Member) int { return strings.Compare(a.Path, b.Path) })
		m.Directories = append(m.Directories, Directory{Path: directoryPath(i + 1), Source: d.source, Origins: d.origins, Members: d.members})
	}
	for i := range stream.TestResults {
		r := &stream.TestResults[i]
		list := reports[r]
		if list == nil {
			list = []Report{}
		}
		m.Results = append(m.Results, ResultReports{Result: r.ID, Event: r.Event, Reports: list})
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(in.Results, "manifest.json"), append(data, '\n'), 0o644); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(in.Cache, "invocation-id.txt"), []byte(origin.BazelUUID+"\n"), 0o644); err != nil {
		return nil, err
	}
	if in.DiskCache != "" {
		for _, kind := range []string{"ac", "cas"} {
			src := filepath.Join(in.DiskCache, kind)
			if _, err := os.Stat(src); errors.Is(err, fs.ErrNotExist) {
				continue
			}
			// The cache artifact lists no member: its entries are read by their names.
			if _, err := copyTree(src, filepath.Join(in.Cache, "bazel-new", kind), "", false); err != nil {
				return nil, err
			}
		}
	}
	return m, nil
}

func referenceText(f File) string {
	switch f.Kind {
	case FileURI:
		return f.URI
	case FileContents:
		return "inline contents"
	case FileSymlink:
		return "a symlink to " + f.SymlinkTargetPath
	}
	return "no content"
}

// emptyDir makes dir, or checks that it is empty.
func emptyDir(dir string) error {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return os.MkdirAll(dir, 0o755)
	}
	if err != nil {
		return err
	}
	if len(entries) > 0 {
		return fmt.Errorf("%s is not empty: Bundle writes one invocation into a directory of its own", dir)
	}
	return nil
}

// plan assigns each reference a directory: the outermost testlogs directory that a referenced
// test.log names and that holds it, else the directory of the references in its own parent, and
// a directory of its own for inline contents and a symlink reference. Directories are numbered in
// the order of the first reference that needs each.
func plan(stream *Stream) ([]*reference, []plannedDir, error) {
	var refs []*reference
	var containing []string
	for i := range stream.TestResults {
		r := &stream.TestResults[i]
		for j, f := range r.Outputs {
			ref := &reference{result: r, output: j, file: f, dir: -1}
			switch f.Kind {
			case FileURI:
				source, err := sourcePath(f.URI)
				if err != nil {
					return nil, nil, fmt.Errorf("%s %s: %w", describe(*r), f.Name, err)
				}
				ref.source = source
				if f.Name == "test.log" {
					containing = append(containing, filepath.Dir(source))
				}
			case FileContents, FileSymlink:
			default:
				return nil, nil, fmt.Errorf("%s %s: the reference names no URI, contents or symlink", describe(*r), f.Name)
			}
			refs = append(refs, ref)
		}
	}
	// The outermost of nested containing directories: a retry's test_attempts/ lies inside the
	// test's own testlogs directory.
	inside := func(p, dir string) bool { return p == dir || strings.HasPrefix(p, dir+string(filepath.Separator)) }
	roots := slices.DeleteFunc(slices.Clone(containing), func(d string) bool {
		return slices.ContainsFunc(containing, func(o string) bool { return o != d && inside(d, o) })
	})
	slices.Sort(roots)
	roots = slices.Compact(roots)
	var dirs []plannedDir
	bySource := map[string]int{}
	for _, ref := range refs {
		origin := OutputRef{Event: ref.result.Event, Output: ref.output}
		switch ref.file.Kind {
		case FileURI:
			key, whole, rel := filepath.Dir(ref.source), false, filepath.Base(ref.source)
			for _, root := range roots {
				if inside(ref.source, root) {
					key, whole = root, true
					rel, _ = filepath.Rel(root, ref.source)
					break
				}
			}
			n, ok := bySource[key]
			if !ok {
				n = len(dirs)
				bySource[key] = n
				dirs = append(dirs, plannedDir{source: key, whole: whole})
			}
			ref.dir, ref.rel = n, filepath.ToSlash(rel)
			if !whole || ref.file.Name == "test.log" {
				dirs[n].origins = append(dirs[n].origins, origin)
			}
		default:
			name := path.Base(ref.file.Name)
			if name == "." || name == "/" || name == ".." || name == "" {
				name = "contents"
			}
			ref.dir, ref.rel = len(dirs), name
			dirs = append(dirs, plannedDir{origins: []OutputRef{origin}})
		}
	}
	return refs, dirs, nil
}

// copyWhole copies the directory's source tree into dst and records its members.
func (d *plannedDir) copyWhole(dst, rel string) error {
	members, err := copyTree(d.source, dst, rel, true)
	d.members = append(d.members, members...)
	return err
}

// collect copies a reference that is not in a whole directory, and returns its association.
func (r *reference) collect(results string, dirs []plannedDir) (Report, error) {
	d := &dirs[r.dir]
	dirPath := directoryPath(r.dir + 1)
	rel := dirPath + "/" + r.rel
	dst := filepath.Join(results, filepath.FromSlash(rel))
	rep := Report{Output: r.output, Reference: r.file, Path: rel, Directory: dirPath}
	switch r.file.Kind {
	case FileContents:
		if err := os.WriteFile(dst, r.file.Contents, 0o644); err != nil {
			return rep, err
		}
		d.members = append(d.members, Member{Path: rel, SHA256: sha256Hex(r.file.Contents), Bytes: int64(len(r.file.Contents))})
	case FileSymlink:
		if err := os.Symlink(r.file.SymlinkTargetPath, dst); err != nil {
			return rep, err
		}
		d.members = append(d.members, Member{Path: rel, SymlinkTarget: r.file.SymlinkTargetPath})
	case FileURI:
		if !d.whole && !slices.ContainsFunc(d.members, func(m Member) bool { return m.Path == rel }) {
			members, err := copyTree(r.source, dst, rel, true)
			if err != nil {
				return rep, err
			}
			d.members = append(d.members, members...)
		}
		if _, err := os.Lstat(dst); err != nil {
			return rep, err
		}
	}
	var under []Member
	for _, m := range d.members {
		switch {
		case m.Path == rel:
			rep.SHA256, rep.Bytes, rep.SymlinkTarget = m.SHA256, m.Bytes, m.SymlinkTarget
			return rep, nil
		case strings.HasPrefix(m.Path, rel+"/"):
			under = append(under, m)
		}
	}
	if len(under) == 0 {
		return rep, fmt.Errorf("%s: %w", rel, fs.ErrNotExist)
	}
	slices.SortFunc(under, func(a, b Member) int { return strings.Compare(a.Path, b.Path) })
	rep.Members = under
	return rep, nil
}

// copyTree copies the file, symlink or directory tree at src to dst, a symlink as a symlink. With
// record, it returns a member for each file and symlink, its path rel joined with the path within
// src, and each file's SHA-256 taken from the bytes as they are copied; without, it returns none.
func copyTree(src, dst, rel string, record bool) ([]Member, error) {
	var members []Member
	err := filepath.WalkDir(src, func(p string, e fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		within, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, within)
		memberPath := path.Join(rel, filepath.ToSlash(within))
		switch {
		case e.Type()&fs.ModeSymlink != 0:
			link, err := os.Readlink(p)
			if err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			if record {
				members = append(members, Member{Path: memberPath, SymlinkTarget: link})
			}
			return os.Symlink(link, target)
		case e.IsDir():
			return os.MkdirAll(target, 0o755)
		case e.Type().IsRegular():
			if !record {
				_, err := copyFile(p, target, nil)
				return err
			}
			h := sha256.New()
			size, err := copyFile(p, target, h)
			if err != nil {
				return err
			}
			members = append(members, Member{Path: memberPath, SHA256: hex.EncodeToString(h.Sum(nil)), Bytes: size})
			return nil
		default:
			return fmt.Errorf("%s is neither a file, a directory nor a symlink", p)
		}
	})
	return members, err
}

// copyFile copies the file src to dst, a file it creates, and answers the bytes it copied; where
// sum is not nil, every byte copied is written to it too.
func copyFile(src, dst string, sum io.Writer) (int64, error) {
	in, err := os.Open(src)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return 0, err
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return 0, err
	}
	var w io.Writer = out
	if sum != nil {
		w = io.MultiWriter(out, sum)
	}
	n, err := io.Copy(w, in)
	if err != nil {
		out.Close()
		return 0, err
	}
	return n, out.Close()
}
