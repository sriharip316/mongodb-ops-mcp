package guard

import (
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// jsOperators run server-side JavaScript, which is enabled by default and
// is not reliably bounded by maxTimeMS.
var jsOperators = map[string]bool{
	"$where":       true,
	"$function":    true,
	"$accumulator": true,
}

// allowedStages is the aggregation stage allowlist of SPEC.md §4.2. Stages
// that write ($out, $merge), that read operational metadata ($currentOp,
// $indexStats, $collStats) or that stream ($changeStream, $list*, $queryStats)
// are not on it.
var allowedStages = map[string]bool{
	"$match": true, "$project": true, "$addFields": true, "$set": true, "$unset": true,
	"$replaceRoot": true, "$replaceWith": true, "$group": true, "$sort": true,
	"$limit": true, "$skip": true, "$unwind": true, "$lookup": true, "$graphLookup": true,
	"$count": true, "$sortByCount": true, "$facet": true, "$bucket": true,
	"$bucketAuto": true, "$sample": true, "$unionWith": true, "$geoNear": true,
	"$densify": true, "$fill": true, "$setWindowFields": true,
}

// maxDepth bounds recursion over a caller-supplied document.
const maxDepth = 100

// kv is one key/value pair of a document in either representation.
type kv struct {
	key   string
	value any
}

// fields returns the pairs of a document, or false when v is not one. Both
// the ordered form (bson.D) and the plain map form are accepted, so the
// validators work on freshly decoded input and on already-converted data.
func fields(v any) ([]kv, bool) {
	switch x := v.(type) {
	case bson.D:
		out := make([]kv, len(x))
		for i, e := range x {
			out[i] = kv{key: e.Key, value: e.Value}
		}
		return out, true
	case bson.M:
		return mapFields(x)
	case map[string]any:
		return mapFields(x)
	}
	return nil, false
}

func mapFields[V any](m map[string]V) ([]kv, bool) {
	out := make([]kv, 0, len(m))
	for k, val := range m {
		out = append(out, kv{key: k, value: val})
	}
	return out, true
}

// elements returns the items of an array, or false when v is not one.
func elements(v any) ([]any, bool) {
	switch x := v.(type) {
	case bson.A:
		return x, true
	case []any:
		return x, true
	}
	return nil, false
}

// RejectJavaScript fails with GUARDRAIL_BLOCKED when v carries $where,
// $function or $accumulator anywhere: in a filter, in $expr, inside any
// expression of a pipeline stage.
func RejectJavaScript(v any) error {
	var found string
	_, err := walk(v, 0, func(key string, _ any) bool {
		if jsOperators[key] {
			found = key
			return true // stop
		}
		return false
	})
	if err != nil {
		return err
	}
	if found == "" {
		return nil
	}
	return envelope.Err(envelope.GuardrailBlocked,
		"%s runs server-side JavaScript, which is not reliably bounded by maxTimeMS", found)
}

// CheckPipeline validates a caller-supplied aggregation pipeline against the
// stage allowlist, counting the stages of every sub-pipeline ($lookup,
// $unionWith, $facet) too. size is the pipeline's serialized size in bytes.
func CheckPipeline(v any, maxStages, size, maxBytes int) error {
	if size > maxBytes {
		return envelope.Err(envelope.InvalidArgument,
			"pipeline is %d bytes, above the limit of %d", size, maxBytes)
	}
	count, err := countStages(v, 0, maxStages)
	if err != nil {
		return err
	}
	if count == 0 {
		return envelope.Err(envelope.InvalidArgument, "pipeline must hold at least one stage")
	}
	if err := RejectJavaScript(v); err != nil {
		return err
	}
	return nil
}

// countStages checks every stage of a pipeline and returns how many it
// counted across this pipeline and its sub-pipelines.
func countStages(pipeline any, counted, maxStages int) (int, error) {
	stages, ok := elements(pipeline)
	if !ok {
		return counted, envelope.Err(envelope.InvalidArgument, "pipeline must be an array of stage documents")
	}
	for _, stage := range stages {
		entries, ok := fields(stage)
		if !ok || len(entries) != 1 {
			return counted, envelope.Err(envelope.InvalidArgument,
				"every pipeline stage must be a document with exactly one stage name")
		}
		name, body := entries[0].key, entries[0].value
		if !allowedStages[name] {
			return counted, envelope.Err(envelope.GuardrailBlocked,
				"pipeline stage %s is not on the allowlist", name)
		}
		counted++
		if counted > maxStages {
			return counted, envelope.Err(envelope.InvalidArgument,
				"pipeline has more than %d stages including sub-pipelines", maxStages)
		}

		// The three stages that embed pipelines of their own.
		for _, sub := range nestedPipelines(name, body) {
			var err error
			if counted, err = countStages(sub, counted, maxStages); err != nil {
				return counted, err
			}
		}
	}
	return counted, nil
}

// nestedPipelines returns the sub-pipelines of a stage body.
func nestedPipelines(name string, body any) []any {
	entries, ok := fields(body)
	if !ok {
		return nil
	}
	var out []any
	switch name {
	case "$lookup", "$unionWith":
		for _, f := range entries {
			if f.key == "pipeline" {
				out = append(out, f.value)
			}
		}
	case "$facet":
		// Every facet is a pipeline of its own.
		for _, f := range entries {
			out = append(out, f.value)
		}
	}
	return out
}

// walk visits every key of every document in v, in documents and in arrays.
// fn returns true to stop. A value nested deeper than maxDepth is an error:
// a branch the walk cannot enter is one it has not checked, so the walk
// refuses it instead of ending as if the search were complete.
func walk(v any, depth int, fn func(key string, value any) bool) (stop bool, err error) {
	if depth > maxDepth {
		return false, envelope.Err(envelope.InvalidArgument, "document is nested deeper than %d levels", maxDepth)
	}
	if entries, ok := fields(v); ok {
		for _, f := range entries {
			if fn(f.key, f.value) {
				return true, nil
			}
			if stop, err := walk(f.value, depth+1, fn); stop || err != nil {
				return stop, err
			}
		}
		return false, nil
	}
	if items, ok := elements(v); ok {
		for _, item := range items {
			if stop, err := walk(item, depth+1, fn); stop || err != nil {
				return stop, err
			}
		}
	}
	return false, nil
}
