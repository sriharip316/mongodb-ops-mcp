package guard

import (
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sriharip316/mongodb-ops-mcp/internal/bsonjson"
	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// pipeline builds a pipeline from JSON text through the ordered decoder, as
// the explain tool does with caller input.
func pipeline(t *testing.T, text string) (any, int) {
	t.Helper()
	v, err := decode(text)
	if err != nil {
		t.Fatalf("decoding %s: %v", text, err)
	}
	return v, len(text)
}

func TestEveryAllowlistedStagePasses(t *testing.T) {
	// The list of SPEC.md §4.2, spelled out so a stage dropped from the
	// implementation fails here.
	allowed := []string{
		"$match", "$project", "$addFields", "$set", "$unset", "$replaceRoot", "$replaceWith",
		"$group", "$sort", "$limit", "$skip", "$unwind", "$lookup", "$graphLookup", "$count",
		"$sortByCount", "$facet", "$bucket", "$bucketAuto", "$sample", "$unionWith", "$geoNear",
		"$densify", "$fill", "$setWindowFields",
	}
	if len(allowedStages) != len(allowed) {
		t.Errorf("the allowlist holds %d stages, the spec lists %d", len(allowedStages), len(allowed))
	}
	for _, stage := range allowed {
		p, size := pipeline(t, `[{"`+stage+`": {}}]`)
		if err := CheckPipeline(p, 50, size, 16384); err != nil {
			t.Errorf("%s: unexpected error %v", stage, err)
		}
	}
}

func TestStagesOutsideTheAllowlistAreBlocked(t *testing.T) {
	// Writers, operational metadata readers and streamers, plus anything
	// unknown: an agent must not invent its way past the list.
	blocked := []string{
		"$out", "$merge", "$currentOp", "$indexStats", "$collStats", "$changeStream",
		"$listCatalog", "$listSampledQueries", "$listLocalSessions", "$listSessions",
		"$queryStats", "$planCacheStats", "$bucketAutoMerge", "$where", "$function",
	}
	for _, stage := range blocked {
		p, size := pipeline(t, `[{"`+stage+`": {}}]`)
		err := CheckPipeline(p, 50, size, 16384)
		if !envelope.IsCode(err, envelope.GuardrailBlocked) || !strings.Contains(err.Error(), stage) {
			t.Errorf("%s: err = %v, want GUARDRAIL_BLOCKED naming the stage", stage, err)
		}
	}
}

func TestSubPipelinesAreCheckedToo(t *testing.T) {
	tests := []struct {
		name, text string
		wantCode   envelope.Code
		wantIn     string
	}{
		{
			"lookup pipeline with a writer",
			`[{"$lookup": {"from": "b", "pipeline": [{"$merge": {"into": "x"}}], "as": "j"}}]`,
			envelope.GuardrailBlocked, "$merge",
		},
		{
			"lookup with the inline let form",
			`[{"$lookup": {"from": "b", "let": {"k": "$a"}, "pipeline": [{"$match": {"javascript": 1}}, {"$function": {}}], "as": "j"}}]`,
			envelope.GuardrailBlocked, "$function",
		},
		{
			"unionWith pipeline",
			`[{"$unionWith": {"coll": "c", "pipeline": [{"$out": "steal"}]}}]`,
			envelope.GuardrailBlocked, "$out",
		},
		{
			"facet sub-pipeline",
			`[{"$facet": {"ok": [{"$match": {}}], "bad": [{"$limit": 1}, {"$currentOp": {}}]}}]`,
			envelope.GuardrailBlocked, "$currentOp",
		},
		{
			"facet sub-pipeline that is not an array",
			`[{"$facet": {"weird": {"$match": {}}}}]`,
			envelope.InvalidArgument, "array of stage documents",
		},
		{
			"deeply nested lookup",
			`[{"$lookup": {"from": "b", "pipeline": [{"$lookup": {"from": "c", "pipeline": [{"$indexStats": {}}], "as": "k"}}], "as": "j"}}]`,
			envelope.GuardrailBlocked, "$indexStats",
		},
		{
			"valid nested pipelines pass",
			`[{"$lookup": {"from": "b", "pipeline": [{"$match": {"x": 1}}, {"$limit": 5}], "as": "j"}}, {"$facet": {"a": [{"$count": "n"}], "b": [{"$sortByCount": "$x"}]}}]`,
			"", "",
		},
	}
	for _, tc := range tests {
		p, size := pipeline(t, tc.text)
		err := CheckPipeline(p, 50, size, 16384)
		if tc.wantCode == "" {
			if err != nil {
				t.Errorf("%s: unexpected error %v", tc.name, err)
			}
			continue
		}
		if !envelope.IsCode(err, tc.wantCode) || !strings.Contains(err.Error(), tc.wantIn) {
			t.Errorf("%s: err = %v, want %s mentioning %q", tc.name, err, tc.wantCode, tc.wantIn)
		}
	}
}

func TestMalformedPipelinesAreInvalidArguments(t *testing.T) {
	tests := []struct {
		name, text, wantIn string
	}{
		{"not an array", `{"$match": {}}`, "array of stage documents"},
		{"empty", `[]`, "at least one stage"},
		{"stage with two names", `[{"$match": {}, "$limit": 1}]`, "exactly one stage name"},
		{"stage with no name", `[{}]`, "exactly one stage name"},
		{"stage that is not a document", `[1]`, "exactly one stage name"},
		{"scalar stage", `[{"$limit": 5, "x": 1}]`, "exactly one stage name"},
	}
	for _, tc := range tests {
		p, size := pipeline(t, tc.text)
		err := CheckPipeline(p, 50, size, 16384)
		if !envelope.IsCode(err, envelope.InvalidArgument) || !strings.Contains(err.Error(), tc.wantIn) {
			t.Errorf("%s: err = %v, want INVALID_ARGUMENT mentioning %q", tc.name, err, tc.wantIn)
		}
	}
}

func TestPipelineStageAndByteLimitsCountSubPipelines(t *testing.T) {
	text := `[{"$facet": {"a": [{"$match": {}}, {"$limit": 1}], "b": [{"$skip": 1}]}}]` // 1 + 2 + 1 = 4 stages
	p, size := pipeline(t, text)
	if err := CheckPipeline(p, 4, size, 16384); err != nil {
		t.Errorf("a pipeline of exactly the stage limit was refused: %v", err)
	}
	err := CheckPipeline(p, 3, size, 16384)
	if !envelope.IsCode(err, envelope.InvalidArgument) || !strings.Contains(err.Error(), "more than 3 stages") {
		t.Errorf("err = %v, want INVALID_ARGUMENT for exceeding the stage limit", err)
	}

	err = CheckPipeline(p, 50, size, size-1)
	if !envelope.IsCode(err, envelope.InvalidArgument) || !strings.Contains(err.Error(), "bytes") {
		t.Errorf("err = %v, want INVALID_ARGUMENT for exceeding the byte limit", err)
	}
}

func TestJavaScriptIsRejectedInEveryPosition(t *testing.T) {
	tests := []struct {
		name, text, wantIn string
	}{
		{"where in a match", `[{"$match": {"$where": "this.a > 1"}}]`, "$where"},
		{"where under expr", `[{"$match": {"$expr": {"$and": [{"$where": "1"}]}}}]`, "$where"},
		{"function in a projection", `[{"$project": {"x": {"$function": {"body": "f", "args": [], "lang": "js"}}}}]`, "$function"},
		{"accumulator in a group", `[{"$group": {"_id": null, "t": {"$accumulator": {"init": "0", "accumulate": "s"}}}}]`, "$accumulator"},
		{"deep inside a lookup", `[{"$lookup": {"from": "b", "let": {"f": {"$function": {}}}, "pipeline": [], "as": "j"}}]`, "$function"},
	}
	for _, tc := range tests {
		p, size := pipeline(t, tc.text)
		err := CheckPipeline(p, 50, size, 16384)
		if !envelope.IsCode(err, envelope.GuardrailBlocked) || !strings.Contains(err.Error(), tc.wantIn) {
			t.Errorf("%s: err = %v, want GUARDRAIL_BLOCKED naming %q", tc.name, err, tc.wantIn)
		}
	}
}

func TestRejectJavaScriptWorksOnPlainAndOrderedValues(t *testing.T) {
	// A find filter arrives decoded and typed by the SDK; a pipeline arrives
	// ordered. Both forms must be covered.
	tests := []any{
		map[string]any{"a": map[string]any{"$where": "x"}},
		map[string]any{"$expr": map[string]any{"$function": map[string]any{"body": "f"}}},
		[]any{map[string]any{"deep": []any{bson.M{"$accumulator": 1}}}},
		bson.D{{Key: "$where", Value: "x"}},
		bson.A{bson.D{{Key: "n", Value: bson.A{bson.M{"$function": 1}}}}},
	}
	for i, v := range tests {
		if err := RejectJavaScript(v); !envelope.IsCode(err, envelope.GuardrailBlocked) {
			t.Errorf("case %d: err = %v, want GUARDRAIL_BLOCKED", i, err)
		}
	}
	for i, v := range []any{
		map[string]any{"a": map[string]any{"$gt": 1}},
		bson.D{{Key: "$regex", Value: "^a"}, {Key: "$expr", Value: bson.M{"$eq": bson.A{1, 1}}}},
		"plain", 1, nil, bson.A{},
	} {
		if err := RejectJavaScript(v); err != nil {
			t.Errorf("clean case %d: unexpected error %v", i, err)
		}
	}
}

// nested wraps leaf in n documents of one key, so the leaf sits n levels
// below the root.
func nested(n int, leaf any) any {
	v := leaf
	for range n {
		v = bson.D{{Key: "x", Value: v}}
	}
	return v
}

// TestJavaScriptGuardFailsClosedPastTheDepthLimit: a branch beyond maxDepth
// cannot be inspected, so the walk refuses the document. It used to end there
// as if the search were complete, and an operator past the limit, or behind
// the deep branch, went through.
func TestJavaScriptGuardFailsClosedPastTheDepthLimit(t *testing.T) {
	deep := nested(maxDepth+2, 1)
	tests := []struct {
		name   string
		v      any
		want   envelope.Code
		wantIn string
	}{
		{
			"an operator at the last level the guard reads",
			nested(maxDepth, bson.D{{Key: "$where", Value: "1"}}),
			envelope.GuardrailBlocked, "$where",
		},
		{
			"an operator past the limit",
			nested(maxDepth+1, bson.D{{Key: "$where", Value: "1"}}),
			envelope.InvalidArgument, "deeper than 100 levels",
		},
		{
			"a deep branch before the operator",
			bson.D{{Key: "a", Value: deep}, {Key: "$where", Value: "1"}},
			envelope.InvalidArgument, "deeper than 100 levels",
		},
		{
			"a deep array before the operator",
			bson.A{bson.A{bson.A{deep}}, bson.D{{Key: "$accumulator", Value: "1"}}},
			envelope.InvalidArgument, "deeper than 100 levels",
		},
		{
			"the operator before a deep branch",
			bson.D{{Key: "$where", Value: "1"}, {Key: "a", Value: deep}},
			envelope.GuardrailBlocked, "$where",
		},
	}
	for _, tc := range tests {
		err := RejectJavaScript(tc.v)
		if !envelope.IsCode(err, tc.want) || !strings.Contains(err.Error(), tc.wantIn) {
			t.Errorf("%s: err = %v, want %s mentioning %q", tc.name, err, tc.want, tc.wantIn)
		}
	}

	// A map has no fixed order, so either verdict is right; passing is not.
	m := map[string]any{"a": deep, "$where": "1"}
	if err := RejectJavaScript(m); !envelope.IsCode(err, envelope.InvalidArgument) && !envelope.IsCode(err, envelope.GuardrailBlocked) {
		t.Errorf("map with a deep branch and $where: err = %v, want a refusal", err)
	}

	// The pipeline form, through the entry point explain_query uses.
	p := bson.A{
		bson.D{{Key: "$match", Value: nested(maxDepth+2, 1)}},
		bson.D{{Key: "$match", Value: bson.D{{Key: "$where", Value: "1"}}}},
	}
	size, err := bsonjson.Size(p)
	if err != nil {
		t.Fatal(err)
	}
	err = CheckPipeline(p, 50, size, 16384)
	if !envelope.IsCode(err, envelope.InvalidArgument) || !strings.Contains(err.Error(), "deeper than 100 levels") {
		t.Errorf("CheckPipeline: err = %v, want INVALID_ARGUMENT for the depth limit", err)
	}
}
