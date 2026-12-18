package tools

import (
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// The explain fixtures follow the shapes of SPEC.md §5.5's table: one per
// operation, route and engine.

var (
	ixscan = bson.D{
		{Key: "stage", Value: "IXSCAN"}, {Key: "keyPattern", Value: bson.D{{Key: "status", Value: int32(1)}}},
		{Key: "indexName", Value: "status_1"}, {Key: "isMultiKey", Value: false},
		{Key: "multiKeyPaths", Value: bson.D{{Key: "status", Value: bson.A{}}}},
		{Key: "direction", Value: "forward"},
		{Key: "indexBounds", Value: bson.D{{Key: "status", Value: bson.A{"[\"open\", \"open\"]"}}}},
	}
	fetch = bson.D{
		{Key: "stage", Value: "FETCH"},
		{Key: "filter", Value: bson.D{{Key: "status", Value: bson.D{{Key: "$eq", Value: "open"}}}}},
		{Key: "inputStage", Value: ixscan},
	}
	serverInfo   = bson.D{{Key: "host", Value: "a"}, {Key: "version", Value: "8.0.40"}}
	serverParams = bson.D{{Key: "internalQueryExecMaxBlockingSortBytes", Value: int32(33554432)}}
)

func withFetchPlan(rejected bson.A) bson.D {
	return bson.D{
		{Key: "namespace", Value: "orders.events"},
		{Key: "parsedQuery", Value: bson.D{{Key: "status", Value: bson.D{{Key: "$eq", Value: "open"}}}}},
		{Key: "winningPlan", Value: bson.D{
			{Key: "queryPlan", Value: fetch},
			{Key: "slotBasedPlan", Value: bson.D{{Key: "slots", Value: bson.A{"$$RESULT"}}}},
		}},
		{Key: "rejectedPlans", Value: rejected},
	}
}

func runStats(success bool, returned int32, millis int32, keys, docs int64) bson.D {
	return bson.D{
		{Key: "executionSuccess", Value: success}, {Key: "nReturned", Value: returned},
		{Key: "executionTimeMillis", Value: millis},
		{Key: "totalKeysExamined", Value: keys}, {Key: "totalDocsExamined", Value: docs},
		{Key: "executionStages", Value: bson.D{{Key: "executionSuccess", Value: success}, {Key: "nReturned", Value: returned}}},
	}
}

// findDirect is a find explained on the slot-based engine.
func findDirect(success bool) bson.D {
	return bson.D{
		{Key: "explainVersion", Value: "2"},
		{Key: "queryPlanner", Value: withFetchPlan(bson.A{
			bson.D{{Key: "queryPlan", Value: bson.D{{Key: "stage", Value: "COLLSCAN"}}}},
		})},
		{Key: "executionStats", Value: runStats(success, 10, 0, 10, 25)},
		{Key: "command", Value: bson.D{{Key: "find", Value: "events"}, {Key: "filter", Value: bson.D{{Key: "status", Value: "open"}}}}},
		{Key: "serverInfo", Value: serverInfo},
		{Key: "serverParameters", Value: serverParams},
		{Key: "ok", Value: 1.0},
	}
}

// findSharded is a find explained through mongos.
func findSharded(success bool) bson.D {
	return bson.D{
		{Key: "explainVersion", Value: "2"},
		{Key: "queryPlanner", Value: bson.D{
			{Key: "mongosPlannerVersion", Value: int32(2)},
			{Key: "winningPlan", Value: bson.D{
				{Key: "stage", Value: "SHARD_MERGE"},
				{Key: "shards", Value: bson.A{
					bson.D{{Key: "shardName", Value: "shardA"}, {Key: "connectionString", Value: "shardA/a:27018"},
						{Key: "winningPlan", Value: bson.D{{Key: "queryPlan", Value: bson.D{{Key: "stage", Value: "COLLSCAN"}}}}},
						{Key: "rejectedPlans", Value: bson.A{}}},
					bson.D{{Key: "shardName", Value: "shardB"}, {Key: "connectionString", Value: "shardB/b:27018"},
						{Key: "winningPlan", Value: fetch},
						{Key: "rejectedPlans", Value: bson.A{bson.D{{Key: "stage", Value: "ERR"}}}}},
				}},
			}},
		}},
		{Key: "executionStats", Value: bson.D{
			{Key: "executionSuccess", Value: success}, {Key: "nReturned", Value: int32(10)},
			{Key: "executionTimeMillis", Value: int32(5)},
			{Key: "totalKeysExamined", Value: int64(10)}, {Key: "totalDocsExamined", Value: int64(1000)},
			{Key: "executionStages", Value: bson.D{
				{Key: "stage", Value: "SHARD_MERGE"},
				{Key: "shards", Value: bson.A{
					bson.D{{Key: "shardName", Value: "shardA"}, {Key: "executionSuccess", Value: success},
						{Key: "nReturned", Value: int32(6)}, {Key: "executionTimeMillis", Value: int32(2)},
						{Key: "totalKeysExamined", Value: int64(0)}, {Key: "totalDocsExamined", Value: int64(600)}},
					bson.D{{Key: "shardName", Value: "shardB"}, {Key: "executionSuccess", Value: true},
						{Key: "nReturned", Value: int32(4)}, {Key: "executionTimeMillis", Value: int32(5)},
						{Key: "totalKeysExamined", Value: int64(10)}, {Key: "totalDocsExamined", Value: int64(400)}},
				}},
			}},
		}},
		{Key: "command", Value: bson.D{{Key: "find", Value: "events"}}},
		{Key: "serverInfo", Value: serverInfo},
		{Key: "serverParameters", Value: serverParams},
		{Key: "ok", Value: 1.0},
	}
}

// cursor is the $cursor stage of a classic-engine aggregate explain.
func cursor(returned int32) bson.D {
	return bson.D{{Key: "$cursor", Value: bson.D{
		{Key: "queryPlanner", Value: bson.D{
			{Key: "winningPlan", Value: bson.D{{Key: "stage", Value: "COLLSCAN"}, {Key: "direction", Value: "forward"}}},
			{Key: "rejectedPlans", Value: bson.A{}},
		}},
		{Key: "executionStats", Value: bson.D{
			{Key: "executionSuccess", Value: true},
			{Key: "executionStages", Value: bson.D{
				{Key: "stage", Value: "COLLSCAN"}, {Key: "executionSuccess", Value: true}, {Key: "nReturned", Value: returned},
				{Key: "executionTimeMillisEstimate", Value: int32(3)}, {Key: "works", Value: int32(15961)},
				{Key: "totalDocsExamined", Value: int64(returned)}, {Key: "totalKeysExamined", Value: int64(0)},
			}},
		}},
	}}}
}

// aggregateClassic is an aggregate explained on the classic engine.
func aggregateClassic() bson.D {
	return bson.D{
		{Key: "explainVersion", Value: "1"},
		{Key: "stages", Value: bson.A{cursor(15960), bson.D{{Key: "$group", Value: bson.D{{Key: "spec", Value: bson.D{}}}}}}},
		{Key: "command", Value: bson.D{{Key: "aggregate", Value: "events"}}},
		{Key: "serverInfo", Value: serverInfo},
		{Key: "ok", Value: 1.0},
	}
}

// aggregateShardedClassic is a classic-engine aggregate explained through
// mongos: one document per shard.
func aggregateShardedClassic() bson.D {
	return bson.D{
		{Key: "explainVersion", Value: "1"},
		{Key: "splitPipeline", Value: bson.D{{Key: "mergeType", Value: "mongos"}}},
		{Key: "shards", Value: bson.D{
			{Key: "shardB", Value: bson.D{{Key: "stages", Value: bson.A{cursor(50)}}}},
			{Key: "shardA", Value: bson.D{{Key: "stages", Value: bson.A{cursor(100)}}}},
		}},
		{Key: "serverInfo", Value: serverInfo},
		{Key: "ok", Value: 1.0},
	}
}

// aggregateShardedSBE is a slot-based aggregate explained through mongos.
func aggregateShardedSBE() bson.D {
	shard := func(returned int32) bson.D {
		return bson.D{
			{Key: "queryPlanner", Value: bson.D{
				{Key: "winningPlan", Value: bson.D{{Key: "queryPlan", Value: bson.D{{Key: "stage", Value: "COLLSCAN"}}}, {Key: "slotBasedPlan", Value: bson.D{}}}},
				{Key: "rejectedPlans", Value: bson.A{}},
			}},
			{Key: "executionStats", Value: bson.D{
				{Key: "executionSuccess", Value: true}, {Key: "nReturned", Value: returned},
				{Key: "executionTimeMillis", Value: int32(1)}, {Key: "totalKeysExamined", Value: int64(0)},
				{Key: "totalDocsExamined", Value: int64(returned)},
				{Key: "executionStages", Value: bson.D{{Key: "executionSuccess", Value: true}, {Key: "nReturned", Value: returned}}},
			}},
		}
	}
	return bson.D{{Key: "shards", Value: bson.D{{Key: "shardA", Value: shard(3)}}}, {Key: "ok", Value: 1.0}}
}

func shape(t *testing.T, doc any, maxRaw int) (map[string]any, []string) {
	t.Helper()
	data, warnings, err := shapeExplain(decode(doc), maxRaw)
	if err != nil {
		t.Fatalf("shapeExplain: %v", err)
	}
	return data, warnings
}

func stages(t *testing.T, data map[string]any, i int) []any {
	t.Helper()
	plan := data["winning_plan"].([]any)
	if i >= len(plan) {
		t.Fatalf("winning_plan has %d entries, want at least %d", len(plan), i+1)
	}
	return plan[i].(map[string]any)["stages"].([]any)
}

func TestShapeExplain(t *testing.T) {
	t.Run("find, slot-based engine", func(t *testing.T) {
		data, warnings := shape(t, findDirect(true), 8192)
		if len(warnings) != 0 {
			t.Errorf("warnings = %v", warnings)
		}
		if got := data["explain_version"]; got != "2" {
			t.Errorf("explain_version = %v", got)
		}
		want := []any{
			map[string]any{"depth": 0, "stage": "FETCH", "filter": map[string]any{"status": map[string]any{"$eq": "open"}}},
			map[string]any{
				"depth": 1, "stage": "IXSCAN", "keyPattern": map[string]any{"status": 1}, "indexName": "status_1",
				"isMultiKey": false, "multiKeyPaths": map[string]any{"status": []any{}}, "direction": "forward",
				"indexBounds": map[string]any{"status": []any{"[\"open\", \"open\"]"}},
			},
		}
		if got := stages(t, data, 0); !equal(got, want) {
			t.Errorf("stages = %s\n       want %s", show(got), show(want))
		}
		// One plan, on the node answered: no shard, no host.
		if entry := data["winning_plan"].([]any)[0].(map[string]any); len(entry) != 1 {
			t.Errorf("plan entry = %s", show(entry))
		}
		if !equal(data["rejected_plans_count"], 1) {
			t.Errorf("rejected_plans_count = %v", data["rejected_plans_count"])
		}
		if !equal(data["execution_stats"], map[string]any{
			"nReturned": 10, "executionTimeMillis": 0, "totalKeysExamined": 10, "totalDocsExamined": 25,
			"docs_to_returned_ratio": 2.5,
		}) {
			t.Errorf("execution_stats = %s", show(data["execution_stats"]))
		}
		raw, _ := data["raw_explain"].(string)
		for _, gone := range []string{"serverInfo", "serverParameters", "slotBasedPlan", `"command"`, "internalQueryExecMaxBlockingSortBytes"} {
			if strings.Contains(raw, gone) {
				t.Errorf("raw_explain still carries %s", gone)
			}
		}
		for _, kept := range []string{"queryPlanner", "parsedQuery", "executionStats", "explainVersion"} {
			if !strings.Contains(raw, kept) {
				t.Errorf("raw_explain lacks %s", kept)
			}
		}
	})

	t.Run("find through mongos", func(t *testing.T) {
		data, _ := shape(t, findSharded(true), 8192)
		plans := data["winning_plan"].([]any)
		if len(plans) != 2 {
			t.Fatalf("winning_plan = %s", show(plans))
		}
		if !equal(plans[0], map[string]any{"shard": "shardA", "host": "shardA/a:27018", "stages": []any{
			map[string]any{"depth": 0, "stage": "COLLSCAN"},
		}}) {
			t.Errorf("shardA plan = %s", show(plans[0]))
		}
		if !equal(plans[1].(map[string]any)["shard"], "shardB") || !equal(plans[1].(map[string]any)["host"], "shardB/b:27018") {
			t.Errorf("shardB plan = %s", show(plans[1]))
		}
		if !equal(data["rejected_plans_count"], 1) {
			t.Errorf("rejected_plans_count = %v", data["rejected_plans_count"])
		}
		if !equal(data["execution_stats"], map[string]any{
			"nReturned": 10, "executionTimeMillis": 5, "totalKeysExamined": 10, "totalDocsExamined": 1000,
			"docs_to_returned_ratio": 100.0,
			"shards": []any{
				map[string]any{"shard": "shardA", "executionSuccess": true, "nReturned": 6, "executionTimeMillis": 2, "totalKeysExamined": 0, "totalDocsExamined": 600},
				map[string]any{"shard": "shardB", "executionSuccess": true, "nReturned": 4, "executionTimeMillis": 5, "totalKeysExamined": 10, "totalDocsExamined": 400},
			},
		}) {
			t.Errorf("execution_stats = %s", show(data["execution_stats"]))
		}
	})

	t.Run("aggregate, classic engine", func(t *testing.T) {
		data, _ := shape(t, aggregateClassic(), 8192)
		if got := stages(t, data, 0); !equal(got, []any{
			map[string]any{"depth": 0, "stage": "COLLSCAN", "direction": "forward"},
		}) {
			t.Errorf("stages = %s", show(got))
		}
		// nReturned is what the cursor fed into the pipeline here, not the
		// pipeline's result: the explain_version says so.
		stats := data["execution_stats"].(map[string]any)
		if !equal(stats["nReturned"], 15960) || data["explain_version"] != "1" {
			t.Errorf("stats = %s, version %v", show(stats), data["explain_version"])
		}
		if _, ok := stats["shards"]; ok {
			t.Errorf("a direct explain lists no shards")
		}
	})

	t.Run("aggregate through mongos, classic engine", func(t *testing.T) {
		data, _ := shape(t, aggregateShardedClassic(), 8192)
		plans := data["winning_plan"].([]any)
		if len(plans) != 2 || !equal(plans[0].(map[string]any)["shard"], "shardA") || !equal(plans[1].(map[string]any)["shard"], "shardB") {
			t.Fatalf("winning_plan = %s; shards are listed by name", show(plans))
		}
		// Totals are summed across shards; time is not, since the shards
		// run in parallel.
		if !equal(data["execution_stats"], map[string]any{
			"nReturned": 150, "totalKeysExamined": 0, "totalDocsExamined": 150, "docs_to_returned_ratio": 1.0,
			"shards": []any{
				map[string]any{"shard": "shardA", "executionSuccess": true, "nReturned": 100, "totalKeysExamined": 0, "totalDocsExamined": 100},
				map[string]any{"shard": "shardB", "executionSuccess": true, "nReturned": 50, "totalKeysExamined": 0, "totalDocsExamined": 50},
			},
		}) {
			t.Errorf("execution_stats = %s", show(data["execution_stats"]))
		}
	})

	t.Run("aggregate through mongos, slot-based engine", func(t *testing.T) {
		data, _ := shape(t, aggregateShardedSBE(), 8192)
		if len(data["winning_plan"].([]any)) != 1 {
			t.Errorf("winning_plan = %s", show(data["winning_plan"]))
		}
		if !equal(data["execution_stats"].(map[string]any)["nReturned"], 3) || data["explain_version"] != "1" {
			t.Errorf("stats = %s; a reply without explainVersion is classic", show(data["execution_stats"]))
		}
	})

	t.Run("queryPlanner has no statistics", func(t *testing.T) {
		doc := findDirect(true)
		doc = doc[:2] // drop executionStats and what follows
		doc = append(doc, bson.E{Key: "ok", Value: 1.0})
		data, _ := shape(t, doc, 8192)
		if _, ok := data["execution_stats"]; ok {
			t.Errorf("a plan-only explain carries no execution_stats: %s", show(data["execution_stats"]))
		}
	})
}

// TestShapeExplainPlanTree: every kind of link a plan node has to its
// inputs is followed, root first and left to right, and the link fields
// give way to depth.
func TestShapeExplainPlanTree(t *testing.T) {
	other := append(bson.D{}, ixscan...)
	other[2].Value = "status_1_created_1"

	summary := func(root bson.D) string {
		var out []string
		for _, s := range planStages(decode(root)) {
			m := s.(map[string]any)
			out = append(out, m["stage"].(string)+"@"+show(m["depth"]))
		}
		return strings.Join(out, " ")
	}

	or := bson.D{{Key: "stage", Value: "OR"}, {Key: "inputStages", Value: bson.A{ixscan, other}}}
	sort := bson.D{
		{Key: "stage", Value: "SORT"}, {Key: "sortPattern", Value: bson.D{{Key: "created", Value: -1}}},
		{Key: "inputStage", Value: or},
	}
	if got, want := summary(sort), "SORT@0 OR@1 IXSCAN@2 IXSCAN@2"; got != want {
		t.Errorf("stages = %s, want %s", got, want)
	}

	branch := bson.D{
		{Key: "stage", Value: "PROJECTION_DEFAULT"},
		{Key: "thenStage", Value: bson.D{{Key: "stage", Value: "EOF"}}},
		{Key: "elseStage", Value: bson.D{{Key: "stage", Value: "FETCH"}, {Key: "inputStage", Value: bson.D{
			{Key: "stage", Value: "OR"}, {Key: "serverInfo", Value: serverInfo},
		}}}},
	}
	if got, want := summary(branch), "PROJECTION_DEFAULT@0 EOF@1 FETCH@1 OR@2"; got != want {
		t.Errorf("stages = %s, want %s", got, want)
	}
	stages := planStages(decode(branch))
	if _, has := stages[len(stages)-1].(map[string]any)["serverInfo"]; has {
		t.Errorf("a serverInfo inside a plan node is dropped")
	}
	if _, has := stages[0].(map[string]any)["thenStage"]; has {
		t.Errorf("the link fields are replaced by depth")
	}
	if got := planStages(nil); len(got) != 0 {
		t.Errorf("no plan, no stages: %s", show(got))
	}
}

func TestShapeExplainTimeout(t *testing.T) {
	tests := []struct {
		name string
		doc  bson.D
	}{
		{"find, direct", findDirect(false)},
		{"find through mongos, one shard", findSharded(false)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := shapeExplain(decode(tt.doc), 8192)
			if !envelope.IsCode(err, envelope.CommandTimeout) {
				t.Fatalf("err = %v, want COMMAND_TIMEOUT", err)
			}
			if !strings.Contains(err.Error(), "executionSuccess") {
				t.Errorf("the message says why: %v", err)
			}
		})
	}

	t.Run("aggregate through mongos, one shard", func(t *testing.T) {
		doc := aggregateShardedClassic()
		shards := doc[2].Value.(bson.D)
		slow := cursor(0)
		stats := slow[0].Value.(bson.D)[1].Value.(bson.D)
		stats[0].Value = false
		shards[1].Value = bson.D{{Key: "stages", Value: bson.A{slow}}}
		if _, _, err := shapeExplain(decode(doc), 8192); !envelope.IsCode(err, envelope.CommandTimeout) {
			t.Errorf("err = %v, want COMMAND_TIMEOUT", err)
		}
	})

	t.Run("a healthy shard does not fail the run", func(t *testing.T) {
		if _, warnings, err := shapeExplain(decode(findSharded(true)), 8192); err != nil || len(warnings) != 0 {
			t.Errorf("err = %v, warnings = %v", err, warnings)
		}
	})
}

func TestShapeExplainRaw(t *testing.T) {
	t.Run("cut to the cap", func(t *testing.T) {
		doc := findDirect(true)
		doc[1].Value.(bson.D)[0].Value = strings.Repeat("é", 900) // parsedQuery... oversized on purpose
		data, warnings := shape(t, doc, 300)
		// Every character is two bytes, so a cut on a byte boundary would
		// end in half of one.
		raw, _ := data["raw_explain"].(string)
		if len(raw) > 300 || len(raw) < 299 || !utf8.ValidString(raw) {
			t.Errorf("raw_explain is %d bytes (cap 300) and valid UTF-8: %v", len(raw), utf8.ValidString(raw))
		}
		if len(warnings) != 1 || !strings.Contains(warnings[0], "cut to 300 bytes") {
			t.Errorf("warnings = %v", warnings)
		}
		// The normalized blocks are whole whatever happened to the raw one.
		if got := stages(t, data, 0); len(got) != 2 {
			t.Errorf("winning_plan = %s", show(got))
		}
	})

	t.Run("an unrecognized shape", func(t *testing.T) {
		data, warnings := shape(t, bson.D{{Key: "ok", Value: 1.0}, {Key: "note", Value: "nothing here"}}, 8192)
		if !equal(data["winning_plan"], []any{}) {
			t.Errorf("winning_plan = %s", show(data["winning_plan"]))
		}
		if raw := data["raw_explain"].(string); !strings.Contains(raw, "nothing here") {
			t.Errorf("raw_explain = %s", raw)
		}
		if len(warnings) != 1 || !strings.Contains(warnings[0], "does not recognize") {
			t.Errorf("warnings = %v", warnings)
		}
	})
}

func TestExplainToolCommands(t *testing.T) {
	t.Run("find", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{
			{name: "aggregate", db: "orders"},
			{name: "explain", db: "orders", doc: findDirect(true), check: func(cmd bson.D) error {
				if cmd[0].Key != "explain" || value(cmd, "verbosity") != "queryPlanner" {
					return errors.New("the command is explain with the verbosity beside it")
				}
				inner, _ := value(cmd, "explain").(bson.D)
				// Key order is what a sort specification and a hint mean.
				want := `{"find":"events","filter":{"status":"open","$or":[{"a":1},{"b":2}]},"sort":{"created":-1,"_id":1},"projection":{"_id":1},"limit":50,"skip":10,"hint":{"status":1,"created":-1}}`
				if got := show(inner); got != want {
					return errors.New("inner command = " + got)
				}
				return nil
			}},
		}
		raw := `{"server_name":"mongo-a","db_name":"orders","collection_name":"events","operation_type":"find",
			"filter":{"status":"open","$or":[{"a":1},{"b":2}]},"sort":{"created":-1,"_id":1},"projection":{"_id":1},
			"limit":50,"skip":10,"hint":{"status":1,"created":-1},"alert_id":"A-9"}`
		env := h.callJSON(ToolExplainQuery, raw)
		if env.Status != envelope.StatusOK {
			t.Fatalf("got %s: %+v", env.Status, env.Error)
		}
		if len(stages(t, env.Data, 0)) != 2 {
			t.Errorf("winning_plan = %s", show(env.Data["winning_plan"]))
		}
		if len(h.audit.records[0].ParamsJSON) == 0 || !strings.Contains(h.audit.records[0].ParamsJSON, `"alert_id":"A-9"`) {
			t.Errorf("audit row = %+v", h.audit.records[0])
		}
	})

	t.Run("aggregate", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{
			{name: "aggregate", db: "orders"},
			{name: "explain", db: "orders", doc: aggregateClassic(), check: func(cmd bson.D) error {
				inner, _ := value(cmd, "explain").(bson.D)
				want := `{"aggregate":"events","pipeline":[{"$match":{"a":1}},{"$sort":{"b":-1,"a":1}},{"$limit":5}],"cursor":{}}`
				if got := show(inner); got != want {
					return errors.New("inner command = " + got)
				}
				return nil
			}},
		}
		raw := `{"server_name":"mongo-a","db_name":"orders","collection_name":"events","operation_type":"aggregate",
			"pipeline":[{"$match":{"a":1}},{"$sort":{"b":-1,"a":1}},{"$limit":5}]}`
		env := h.callJSON(ToolExplainQuery, raw)
		if env.Status != envelope.StatusOK {
			t.Fatalf("got %s: %+v", env.Status, env.Error)
		}
	})

	t.Run("the gate sets the read preference and the time limit", func(t *testing.T) {
		h := newHarness(t)
		h.resolver.rec.EnvTier = "staging"
		h.runner.script = []reply{{name: "aggregate", db: "orders"}, {name: "explain", db: "orders", doc: findDirect(true)}}
		raw := `{"server_name":"mongo-a","db_name":"orders","collection_name":"events","operation_type":"find",
			"verbosity":"executionStats","target_primary":true,"max_time_ms":750}`
		env := h.callJSON(ToolExplainQuery, raw)
		if env.Status != envelope.StatusOK {
			t.Fatalf("got %s: %+v", env.Status, env.Error)
		}
		// target_primary is honored off prod without a confirmation.
		for i, rp := range h.runner.rps {
			if rp.Mode() != readpref.PrimaryMode {
				t.Errorf("command %d read preference = %v, want primary", i, rp.Mode())
			}
		}
		if !equal(h.runner.limits, []int{3000, 750}) {
			t.Errorf("limits = %v; the existence check keeps the default, the explain takes the gate's", h.runner.limits)
		}
	})

	t.Run("a collection that does not exist", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{{name: "aggregate", db: "orders", err: mongo.CommandError{
			Code: codeNamespaceNotFound, Name: "NamespaceNotFound", Message: "ns does not exist",
		}}}
		env := h.expectOK(ToolExplainQuery, args(map[string]any{
			"db_name": "orders", "collection_name": "nope", "operation_type": "find",
		}))
		h.wantField(env, "exists", false)
		h.wantField(env, "namespace", "orders.nope")
		if len(env.Warnings) != 1 {
			t.Errorf("warnings = %v", env.Warnings)
		}
	})

	t.Run("a timed-out explain", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{
			{name: "aggregate", db: "orders"},
			{name: "explain", db: "orders", doc: findSharded(false)},
		}
		raw := `{"server_name":"mongo-a","db_name":"orders","collection_name":"events","operation_type":"find","verbosity":"executionStats"}`
		env := h.callJSON(ToolExplainQuery, raw)
		if env.Error == nil || env.Error.Code != envelope.CommandTimeout {
			t.Fatalf("got %s, want COMMAND_TIMEOUT", show(env))
		}
	})

	t.Run("a hint by name", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{
			{name: "aggregate", db: "orders"},
			{name: "explain", db: "orders", doc: findDirect(true), check: func(cmd bson.D) error {
				inner, _ := value(cmd, "explain").(bson.D)
				// An empty filter is not sent: as a field it would only say
				// what its absence already says.
				if got := show(inner); got != `{"find":"events","hint":"status_1"}` {
					return errors.New("inner command = " + got)
				}
				return nil
			}},
		}
		env := h.callJSON(ToolExplainQuery, `{"server_name":"mongo-a","db_name":"orders","collection_name":"events",
			"operation_type":"find","filter":{},"hint":"status_1"}`)
		if env.Status != envelope.StatusOK {
			t.Fatalf("got %s: %+v", env.Status, env.Error)
		}
	})
}

// TestExplainDepthLimitsMeet: the ordered decoder admits an argument nested
// 100 levels and the JavaScript guard starts walking one level down, at the
// filter or the pipeline. So the guard reads every document that reaches it
// to the end, and what lies past its own limit is refused by the decoder
// before a connection is opened. A call must never fall between the two.
func TestExplainDepthLimitsMeet(t *testing.T) {
	find := func(filter string) string {
		return `{"server_name":"mongo-a","db_name":"orders","collection_name":"events",
			"operation_type":"find","filter":` + filter + `}`
	}
	// wrapped puts a $where under n documents; the filter is the first level
	// under the arguments, so 98 put it on the decoder's last admitted level.
	wrapped := func(n int) string {
		return strings.Repeat(`{"x":`, n) + `{"$where":"sleep(1000)"}` + strings.Repeat(`}`, n)
	}
	deep := strings.Repeat(`{"x":`, 110) + `1` + strings.Repeat(`}`, 110)
	tests := []struct {
		name, raw string
		want      envelope.Code
		wantIn    string
	}{
		{
			"the deepest filter the decoder admits reaches the guard",
			find(wrapped(98)),
			envelope.GuardrailBlocked, "$where",
		},
		{
			"a $where one level deeper is refused by the decoder",
			find(wrapped(99)),
			envelope.InvalidArgument, "nested too deeply",
		},
		{
			"a deep branch before a $where is refused by the decoder",
			find(`{"a":` + deep + `,"$where":"sleep(1000)"}`),
			envelope.InvalidArgument, "nested too deeply",
		},
		{
			"a deep branch before a $where stage is refused by the decoder",
			`{"server_name":"mongo-a","db_name":"orders","collection_name":"events","operation_type":"aggregate",
				"pipeline":[{"$match":{"a":` + deep + `}},{"$match":{"$where":"sleep(1000)"}}]}`,
			envelope.InvalidArgument, "nested too deeply",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			env := h.callJSON(ToolExplainQuery, tc.raw)
			if env.Error == nil {
				t.Fatalf("got %s with data %v, want %s", env.Status, env.Data, tc.want)
			}
			if env.Error.Code != tc.want || !strings.Contains(env.Error.Message, tc.wantIn) {
				t.Errorf("error = %s (%s), want %s mentioning %q", env.Error.Code, env.Error.Message, tc.want, tc.wantIn)
			}
			if h.pool.Len() != 0 {
				t.Errorf("a refused call must not open a MongoDB client; opened %d", h.pool.Len())
			}
		})
	}
}

// TestExplainVersionNamesTheEnginesThatRan: a reply from mongos carries no
// explainVersion of its own; the engines are the shards'. A find keeps its
// shards under the merge stage, an aggregate in a document by shard name.
// These are the shapes mongos answered with in the lab, where a $group on
// 8.0 and later runs on the slot-based engine.
func TestExplainVersionNamesTheEnginesThatRan(t *testing.T) {
	classic := bson.D{{Key: "stage", Value: "GROUP"}, {Key: "inputStage", Value: bson.D{{Key: "stage", Value: "COLLSCAN"}}}}
	slotBased := bson.D{{Key: "queryPlan", Value: classic}}
	names := []string{"sh1", "sh2"}

	// findVia is a find explained through mongos: one entry per shard. A nil
	// version leaves the field out, as an older server's reply does.
	findVia := func(versions ...any) bson.D {
		var shards bson.A
		for i, v := range versions {
			entry := bson.D{
				{Key: "shardName", Value: names[i]},
				{Key: "connectionString", Value: names[i] + "/a:27018"},
				{Key: "rejectedPlans", Value: bson.A{}},
			}
			if v != nil {
				entry = append(entry, bson.E{Key: "explainVersion", Value: v})
			}
			shards = append(shards, append(entry, bson.E{Key: "winningPlan", Value: classic}))
		}
		return bson.D{{Key: "queryPlanner", Value: bson.D{{Key: "winningPlan", Value: bson.D{
			{Key: "stage", Value: "SINGLE_SHARD"}, {Key: "shards", Value: shards},
		}}}}}
	}
	// aggregateVia is an aggregate explained through mongos: a document per
	// shard, by shard name.
	aggregateVia := func(shards ...bson.D) bson.D {
		byShard := bson.D{}
		for _, shard := range shards {
			byShard = append(byShard, shard[0])
		}
		return bson.D{{Key: "shards", Value: byShard}}
	}
	onShard := func(name, version string, plan bson.D) bson.D {
		return bson.D{{Key: name, Value: bson.D{
			{Key: "host", Value: name + "/a:27018"},
			{Key: "explainVersion", Value: version},
			{Key: "queryPlanner", Value: bson.D{{Key: "winningPlan", Value: plan}, {Key: "rejectedPlans", Value: bson.A{}}}},
		}}}
	}

	tests := []struct {
		name string
		doc  bson.D
		want string
	}{
		{"find, classic on both shards", findVia("1", "1"), "1"},
		{"find, a reply that names no engine", findVia(nil, nil), "1"},
		{"find, one shard on each engine", findVia("1", "2"), "1,2"},
		{"aggregate, slot-based on both shards", aggregateVia(onShard("sh1", "2", slotBased), onShard("sh2", "2", slotBased)), "2"},
		{"aggregate, one shard on each engine", aggregateVia(onShard("sh1", "2", slotBased), onShard("sh2", "1", classic)), "2,1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data, warnings := shape(t, tt.doc, 8192)
			if got := data["explain_version"]; got != tt.want {
				t.Errorf("explain_version = %v, want %q", got, tt.want)
			}
			if len(warnings) != 0 {
				t.Errorf("warnings = %v", warnings)
			}
			// Whatever engine ran, the plan itself is read.
			for i, entry := range data["winning_plan"].([]any) {
				if stages := entry.(map[string]any)["stages"].([]any); len(stages) == 0 {
					t.Errorf("winning_plan[%d] has no stages: %s", i, show(entry))
				}
			}
		})
	}

	// A reply that names its own engine, as one from a replica set or a
	// standalone does, is taken at its word.
	data, _ := shape(t, bson.D{
		{Key: "explainVersion", Value: "2"},
		{Key: "queryPlanner", Value: bson.D{{Key: "winningPlan", Value: slotBased}, {Key: "rejectedPlans", Value: bson.A{}}}},
	}, 8192)
	if data["explain_version"] != "2" {
		t.Errorf("explain_version = %v, want the reply's own", data["explain_version"])
	}
}
