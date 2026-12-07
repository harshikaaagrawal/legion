package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"

	"github.com/sjawhar/legion/tools/bazelci/bep"
	"github.com/sjawhar/legion/tools/bazelci/execlog"
)

// Output paths distinguish actions and configurations of the same target. Entry ordinals,
// invocation IDs, action digests and cache hits do not identify an action across two runs.
type ranSpawnID struct {
	label, mnemonic, outputs string
}

type ranSpawnKey struct {
	dir   string
	index int
	count int
}

type ranKeys map[ranSpawnID]map[string]*ranSpawnKey

func readRanKeys(dirs []string) (ranKeys, error) {
	keys := ranKeys{}
	for _, dir := range dirs {
		a, err := bep.ReadInvocation(dir)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", dir, err)
		}
		for i := range a.Log.Spawns {
			s := &a.Log.Spawns[i]
			key, err := a.Log.InputKey(s)
			if err != nil {
				return nil, fmt.Errorf("%s: target %q spawn %q entry %d: %w", dir, s.TargetLabel, s.Mnemonic, s.Entry, err)
			}
			id := ranSpawnID{s.TargetLabel, s.Mnemonic, ranJSON(s.Outputs)}
			byKey := keys[id]
			if byKey == nil {
				byKey = map[string]*ranSpawnKey{}
				keys[id] = byKey
			}
			sk := byKey[key]
			if sk == nil {
				sk = &ranSpawnKey{dir: dir, index: i}
				byKey[key] = sk
			}
			sk.count++
		}
	}
	return keys, nil
}

func diffRan(out io.Writer, baseline, current []string) error {
	baseKeys, err := readRanKeys(baseline)
	if err != nil {
		return err
	}
	currentKeys, err := readRanKeys(current)
	if err != nil {
		return err
	}
	ids := slices.Collect(maps.Keys(baseKeys))
	for id := range currentKeys {
		if _, ok := baseKeys[id]; !ok {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(a, b ranSpawnID) int {
		return cmp.Or(cmp.Compare(a.label, b.label), cmp.Compare(a.mnemonic, b.mnemonic), cmp.Compare(a.outputs, b.outputs))
	})
	different := false
	logs := map[string]*execlog.Log{}
	for _, id := range ids {
		before, after := baseKeys[id], currentKeys[id]
		// Cancel equal keys one occurrence at a time, not just one entry per label or key.
		for key, a := range before {
			if b := after[key]; b != nil {
				n := min(a.count, b.count)
				a.count -= n
				b.count -= n
				if b.count == 0 {
					delete(after, key)
				}
			}
			if a.count == 0 {
				delete(before, key)
			}
		}
		if len(before)+len(after) == 0 {
			continue
		}
		different = true
		fmt.Fprintf(out, "target %s spawn %s outputs %s\n", ranJSON(id.label), ranJSON(id.mnemonic), id.outputs)
		// Only a unique residual pair has an unambiguous old/new correspondence.
		// Several remaining actions must be named as missing/extra, never zipped by log order.
		if len(before) == 1 && len(after) == 1 {
			var a, b *ranSpawnKey
			for _, a = range before {
			}
			for _, b = range after {
			}
			if a.count == 1 && b.count == 1 {
				if err := diffRanParts(out, a, b, logs); err != nil {
					return err
				}
				continue
			}
		}
		if err := reportUnmatched(out, "missing", before, logs); err != nil {
			return err
		}
		if err := reportUnmatched(out, "extra", after, logs); err != nil {
			return err
		}
	}
	if different {
		return fmt.Errorf("the runs have different spawn input keys or counts")
	}
	fmt.Fprintln(out, "the runs have equal spawn input keys and counts")
	return nil
}

func reportUnmatched(out io.Writer, kind string, group map[string]*ranSpawnKey, logs map[string]*execlog.Log) error {
	for _, key := range slices.Sorted(maps.Keys(group)) {
		s := group[key]
		oldCount, newCount := s.count, 0
		var a, b *ranSpawnKey = s, nil
		if kind == "extra" {
			oldCount, newCount = 0, s.count
			a, b = nil, s
		}
		fmt.Fprintf(out, "  %s input_key %s count old=%d new=%d\n", kind, key, oldCount, newCount)
		if err := diffRanParts(out, a, b, logs); err != nil {
			return err
		}
	}
	return nil
}

// ranParts uses the canonical key's sorted records, whose environment values are already SHA-256
// digests. Only invocations containing unmatched keys are reloaded. Diagnostic values are JSON:
// arguments are strings, properties are lists of [name,value] tuples, and inputs are lists of
// [kind,path,value] tuples. The tuples keep values with their records, independently of Go field
// names.
func ranParts(s *ranSpawnKey, logs map[string]*execlog.Log) (map[string]string, error) {
	parts := map[string]string{}
	if s == nil {
		return parts, nil
	}
	log := logs[s.dir]
	if log == nil {
		var err error
		log, err = execlog.ReadFile(filepath.Join(s.dir, "execution-log.binpb.zst"))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", s.dir, err)
		}
		logs[s.dir] = log
	}
	records, err := log.KeyParts(&log.Spawns[s.index]).Records()
	if err != nil {
		return nil, err
	}
	for i, arg := range records.Args {
		parts[fmt.Sprintf("argument[%d]", i)] = ranJSON(arg)
	}
	for _, section := range []struct {
		name    string
		records []execlog.Property
	}{{"environment", records.Env}, {"platform", records.Platform}} {
		byName := map[string][][2]string{}
		for _, r := range section.records {
			key := section.name + "[" + ranJSON(r.Name) + "]"
			byName[key] = append(byName[key], [2]string{r.Name, r.Value})
		}
		for key, rs := range byName {
			parts[key] = ranJSON(rs)
		}
	}
	byPath := map[string][][3]string{}
	for _, r := range records.Inputs {
		key := "input[" + ranJSON(r.Path) + "]"
		byPath[key] = append(byPath[key], [3]string{string(r.Kind), r.Path, r.Value})
	}
	for key, rs := range byPath {
		parts[key] = ranJSON(rs)
	}
	return parts, nil
}

func diffRanParts(out io.Writer, a, b *ranSpawnKey, logs map[string]*execlog.Log) error {
	oldParts, err := ranParts(a, logs)
	if err != nil {
		return err
	}
	newParts, err := ranParts(b, logs)
	if err != nil {
		return err
	}
	keys := slices.Collect(maps.Keys(oldParts))
	for key := range newParts {
		if _, ok := oldParts[key]; !ok {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	for _, key := range keys {
		before, after := oldParts[key], newParts[key]
		if before == after {
			continue
		}
		if before == "" {
			before = "null"
		}
		if after == "" {
			after = "null"
		}
		fmt.Fprintf(out, "  %s old=%s new=%s\n", key, before, after)
	}
	return nil
}

// ranJSON quotes diagnostic values, not input keys.
func ranJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
