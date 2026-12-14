package envelope

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
)

// Fit shrinks the envelope until its serialized form is at most limit bytes
// (SPEC.md §4.2). Optional blocks are dropped first, in the tool-defined
// order; then the longest arrays in data are halved from the end, pass after
// pass, until they fit; and as a last resort data is replaced with
// {"elided": true}. meta, error and warnings are never truncated: the
// truncation is recorded in meta.omitted and a warning instead.
//
// meta.omitted and the warning are part of the capped size, so every
// measurement is taken with them in place.
func Fit(env *Envelope, limit int, dropOrder ...string) {
	if limit <= 0 || measure(env) <= limit {
		return
	}
	env.Meta.Truncated = true

	// Reserve the warning slot up front so that the envelope measures the
	// same shape throughout.
	slot := len(env.Warnings)
	env.Warnings = append(env.Warnings, "")

	var dropped []string          // optional blocks, in the order they were dropped
	originals := map[string]int{} // array path → length before any cut
	refresh := func() {
		// Notes are derived from what is still in data: an array whose
		// parent was cut is gone and gets no note of its own.
		notes := slices.Clone(dropped)
		for _, r := range collectArrays(env.Data, "") {
			if orig, ok := originals[r.path]; ok && len(r.get()) < orig {
				notes = append(notes, fmt.Sprintf("%s: kept %d of %d entries", r.path, len(r.get()), orig))
			}
		}
		env.Meta.Omitted = notes
		env.Warnings[slot] = truncationWarning(limit, notes)
	}

	for _, key := range dropOrder {
		if measure(env) <= limit {
			break
		}
		if _, ok := env.Data[key]; ok {
			delete(env.Data, key)
			dropped = append(dropped, key)
			refresh()
		}
	}
	for measure(env) > limit {
		if !halveArrays(env.Data, originals) {
			break
		}
		refresh()
	}
	if measure(env) > limit {
		env.Data = map[string]any{"elided": true}
		dropped = append(dropped, "data")
		refresh()
	}
}

func truncationWarning(limit int, notes []string) string {
	return fmt.Sprintf("response truncated to fit %d bytes; omitted: %s", limit, strings.Join(notes, ", "))
}

func measure(env *Envelope) int {
	b, err := json.Marshal(env)
	if err != nil {
		// A value that cannot be serialized is removed by the halving passes
		// or by the last resort, so treat it as unbounded.
		return math.MaxInt
	}
	return len(b)
}

// arrayRef points at one []any inside data so it can be replaced in place.
type arrayRef struct {
	path string
	get  func() []any
	set  func([]any)
}

// collectArrays returns a reference to every []any in v. Keys are visited in
// sorted order and an array precedes the arrays nested in it, so the order is
// deterministic.
func collectArrays(v any, path string) []arrayRef {
	switch x := v.(type) {
	case map[string]any:
		var refs []arrayRef
		for _, k := range slices.Sorted(maps.Keys(x)) {
			key, p := k, joinPath(path, k)
			if _, ok := x[key].([]any); ok {
				refs = append(refs, arrayRef{
					path: p,
					get:  func() []any { return x[key].([]any) },
					set:  func(n []any) { x[key] = n },
				})
			}
			refs = append(refs, collectArrays(x[key], p)...)
		}
		return refs
	case []any:
		var refs []arrayRef
		for i, item := range x {
			refs = append(refs, collectArrays(item, path+"["+strconv.Itoa(i)+"]")...)
		}
		return refs
	default:
		return nil
	}
}

// halveArrays cuts every longest array with more than one element to half its
// length, keeping the first half, and records each cut array's original
// length by path. Only the longest arrays are cut in a pass, so small
// structural arrays such as a shard or member list survive until the large
// ones are exhausted. It reports whether anything was cut.
func halveArrays(data map[string]any, originals map[string]int) bool {
	refs := collectArrays(data, "")
	longest := 0
	for _, r := range refs {
		if n := len(r.get()); n > longest {
			longest = n
		}
	}
	cut := false
	for _, r := range refs {
		arr := r.get()
		// Ties are cut together: they contribute equally to the size.
		if len(arr) <= 1 || len(arr) < longest {
			continue
		}
		if _, seen := originals[r.path]; !seen {
			originals[r.path] = len(arr)
		}
		r.set(arr[:len(arr)/2])
		cut = true
	}
	return cut
}

func joinPath(base, key string) string {
	if base == "" {
		return key
	}
	return base + "." + key
}
