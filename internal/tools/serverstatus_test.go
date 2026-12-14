package tools

import (
	"encoding/json"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// status80 is a serverStatus reply shaped like 8.0's: read and write
// tickets under queues.execution, no wiredTiger.concurrentTransactions, and
// every field the default groups select.
func status80() map[string]any {
	return decode(bson.D{
		{Key: "host", Value: "mongo-a:27017"},
		{Key: "version", Value: "8.0.40"},
		{Key: "process", Value: "mongod"},
		{Key: "pid", Value: int32(4242)},
		{Key: "uptime", Value: 125.5},
		{Key: "connections", Value: bson.D{{Key: "current", Value: int32(8)}, {Key: "available", Value: int32(838842)}}},
		{Key: "opcounters", Value: bson.D{{Key: "query", Value: int64(51)}}},
		{Key: "opcountersRepl", Value: bson.D{{Key: "insert", Value: int64(9)}}},
		{Key: "opLatencies", Value: bson.D{{Key: "reads", Value: bson.D{{Key: "latency", Value: int64(120)}}}}},
		{Key: "asserts", Value: bson.D{{Key: "regular", Value: int32(0)}}},
		{Key: "mem", Value: bson.D{{Key: "resident", Value: int32(100)}, {Key: "virtual", Value: int32(2000)}}},
		{Key: "extra_info", Value: bson.D{{Key: "page_faults", Value: int32(0)}}},
		{Key: "globalLock", Value: bson.D{
			{Key: "currentQueue", Value: bson.D{{Key: "total", Value: int32(0)}}},
			{Key: "activeClients", Value: bson.D{{Key: "total", Value: int32(12)}}},
		}},
		{Key: "queues", Value: bson.D{{Key: "execution", Value: bson.D{
			{Key: "read", Value: bson.D{{Key: "available", Value: int32(128)}}},
			{Key: "write", Value: bson.D{{Key: "available", Value: int32(128)}}},
		}}}},
		{Key: "flowControl", Value: bson.D{{Key: "enabled", Value: true}, {Key: "isLagged", Value: false}, {Key: "isLaggedCount", Value: int64(3)}}},
		{Key: "metrics", Value: bson.D{
			{Key: "operation", Value: bson.D{{Key: "writeErrors", Value: int32(2)}}},
			{Key: "repl", Value: bson.D{
				{Key: "buffer", Value: bson.D{{Key: "count", Value: int32(0)}}},
				{Key: "apply", Value: bson.D{{Key: "batches", Value: bson.D{{Key: "count", Value: int64(7)}}}}},
			}},
		}},
		{Key: "wiredTiger", Value: bson.D{{Key: "cache", Value: bson.D{
			{Key: "bytes currently in the cache", Value: int64(1000)},
			{Key: "maximum bytes configured", Value: int64(2000)},
			{Key: "tracked dirty bytes in the cache", Value: int64(10)},
			{Key: "pages read into cache", Value: int64(300)},
			{Key: "pages written from cache", Value: int64(400)},
			{Key: "modified pages evicted", Value: int64(5)},
			{Key: "unmodified pages evicted", Value: int64(6)},
			{Key: "untracked dirty bytes in the cache", Value: int64(0)},
		}}}},
	})
}

// status70 reports the tickets where 7.0 does.
func status70() map[string]any {
	doc := status80()
	delete(doc, "queues")
	doc["wiredTiger"] = map[string]any{
		"cache": doc["wiredTiger"].(map[string]any)["cache"],
		"concurrentTransactions": map[string]any{
			"read":  map[string]any{"available": int64(128), "out": int64(0)},
			"write": map[string]any{"available": int64(128), "out": int64(0)},
		},
	}
	return doc
}

func TestShapeStatus(t *testing.T) {
	t.Run("the default groups on 8.0", func(t *testing.T) {
		sections, missing := shapeStatus(status80(), nil)
		want := []string{"asserts", "cache", "connections", "flow_control", "latency", "memory", "opcounters", "queues", "replication"}
		if got := fieldsOf(sections); !equal(got, want) {
			t.Fatalf("sections = %v, want %v", got, want)
		}
		if len(missing) != 0 {
			t.Errorf("every default group is at least partly reported: %v", missing)
		}
		if !equal(sections["connections"], map[string]any{"connections": map[string]any{"current": 8, "available": 838842}}) {
			t.Errorf("connections = %s", show(sections["connections"]))
		}
		if !equal(sections["queues"], map[string]any{
			"globalLock.currentQueue":          map[string]any{"total": 0},
			"globalLock.activeClients":         map[string]any{"total": 12},
			"queues.execution.read.available":  128,
			"queues.execution.write.available": 128,
		}) {
			t.Errorf("queues = %s", show(sections["queues"]))
		}
		if !equal(sections["flow_control"], map[string]any{
			"flowControl.enabled": true, "flowControl.isLagged": false, "flowControl.isLaggedCount": 3,
		}) {
			t.Errorf("flow_control = %s", show(sections["flow_control"]))
		}
	})

	t.Run("cache keeps the seven listed fields only", func(t *testing.T) {
		sections, _ := shapeStatus(status80(), []string{"cache"})
		if !equal(sections["cache"], map[string]any{"wiredTiger.cache": map[string]any{
			"bytes currently in the cache":     1000,
			"maximum bytes configured":         2000,
			"tracked dirty bytes in the cache": 10,
			"pages read into cache":            300,
			"pages written from cache":         400,
			"modified pages evicted":           5,
			"unmodified pages evicted":         6,
		}}) {
			t.Errorf("cache = %s", show(sections["cache"]))
		}
	})

	t.Run("7.0 tickets", func(t *testing.T) {
		sections, missing := shapeStatus(status70(), []string{"queues"})
		if !equal(sections["queues"], map[string]any{
			"globalLock.currentQueue":                           map[string]any{"total": 0},
			"globalLock.activeClients":                          map[string]any{"total": 12},
			"wiredTiger.concurrentTransactions.read.available":  128,
			"wiredTiger.concurrentTransactions.write.available": 128,
		}) {
			t.Errorf("queues = %s", show(sections["queues"]))
		}
		if len(missing) != 0 {
			t.Errorf("the fallback covers 7.0: %v", missing)
		}
	})

	t.Run("a mongos reports less", func(t *testing.T) {
		doc := status80()
		delete(doc, "wiredTiger")
		delete(doc, "flowControl")
		doc["metrics"] = map[string]any{}
		sections, missing := shapeStatus(doc, nil)
		want := []string{
			"cache", "flow_control",
			"replication (metrics.repl.buffer)", "replication (metrics.repl.apply.batches)",
		}
		if !equal(missing, want) {
			t.Errorf("missing = %v, want %v", missing, want)
		}
		if _, ok := sections["replication"]; !ok {
			t.Errorf("a partly reported group is still returned")
		}
	})

	t.Run("a dotted path", func(t *testing.T) {
		sections, missing := shapeStatus(status80(), []string{"metrics.operation", "metrics.operation.writeErrors", " metrics.repl ", "nope", "nope"})
		if !equal(sections["metrics.operation"], map[string]any{"writeErrors": 2}) || !equal(sections["metrics.operation.writeErrors"], 2) {
			t.Errorf("sections = %s", show(sections))
		}
		if !equal(sections["metrics.repl"], map[string]any{
			"buffer": map[string]any{"count": 0},
			"apply":  map[string]any{"batches": map[string]any{"count": 7}},
		}) {
			t.Errorf("names are trimmed: %s", show(sections["metrics.repl"]))
		}
		if !equal(missing, []string{"nope"}) {
			t.Errorf("missing = %v, want one entry for a name asked for twice", missing)
		}
		if len(sections) != 3 {
			t.Errorf("sections = %v", fieldsOf(sections))
		}
	})

	t.Run("locks on request", func(t *testing.T) {
		doc := status80()
		doc["locks"] = map[string]any{"ParallelBatchWriterMode": map[string]any{"acquireCount": map[string]any{"r": int64(1)}}}
		sections, _ := shapeStatus(doc, []string{"locks"})
		if !equal(sections["locks"], map[string]any{"locks": doc["locks"]}) {
			t.Errorf("sections = %s", show(sections))
		}
		if defaults, _ := shapeStatus(doc, nil); defaults["locks"] != nil {
			t.Errorf("locks is not in the default set")
		}
	})
}

func TestServerStatusTool(t *testing.T) {
	h := newHarness(t)
	h.runner.script = []reply{{name: "serverStatus", db: "admin", doc: status80()}}
	env := h.expectOK(ToolGetServerStatus, args(map[string]any{"sections": []any{"connections", "cache", "wiredTiger.cache"}}))
	if !equal(env.Data["host"], "mongo-a:27017") || !equal(env.Data["version"], "8.0.40") || !equal(env.Data["pid"], 4242) || !equal(env.Data["uptime_seconds"], 125.5) {
		t.Errorf("node facts = %s", show(env.Data))
	}
	h.wantField(env, "missing_sections", []any{})
	if got := fieldsOf(env.Data["sections"]); !equal(got, []string{"cache", "connections", "wiredTiger.cache"}) {
		t.Errorf("sections = %v", got)
	}
	// The group picks seven fields; the path returns the sub-document whole.
	cache := h.at(env, "sections", "wiredTiger.cache")
	if _, ok := cache["untracked dirty bytes in the cache"]; !ok {
		t.Errorf("a dotted path into cache returns the whole sub-document: %s", show(cache))
	}
}

// TestServerStatusWarnsAboutMissingSections: what the node does not report
// is a warning, not an error.
func TestServerStatusWarnsAboutMissingSections(t *testing.T) {
	// A 7.0 node that reports no cache and no page faults.
	h := newHarness(t)
	doc := status70()
	delete(doc["wiredTiger"].(map[string]any), "cache")
	delete(doc, "extra_info")
	h.runner.script = []reply{{name: "serverStatus", db: "admin", doc: doc}}
	env := h.expectOK(ToolGetServerStatus, args(map[string]any{"sections": []any{"cache", "memory", "queues"}}))

	// memory is reported through mem; a platform without page faults is
	// not worth a note.
	h.wantField(env, "missing_sections", []any{"cache"})
	if len(env.Warnings) != 1 || !strings.Contains(env.Warnings[0], "cache") {
		t.Errorf("warnings = %v", env.Warnings)
	}
	sections := env.Data["sections"].(map[string]any)
	if !equal(sections["memory"], map[string]any{"mem": map[string]any{"resident": 100, "virtual": 2000}}) {
		t.Errorf("memory = %s", show(sections["memory"]))
	}
	if _, ok := sections["queues"].(map[string]any)["wiredTiger.concurrentTransactions.read.available"]; !ok {
		t.Errorf("queues = %s", show(sections["queues"]))
	}
}

// TestServerStatusFitsFreeFormSections: a dotted path that selects more
// than the envelope can carry gives way, and the warning says what to ask
// for instead. The groups survive.
func TestServerStatusFitsFreeFormSections(t *testing.T) {
	h := newHarness(t)
	h.deps.MaxPayloadBytes = 2048
	filler := strings.Repeat("x", 300)
	doc := status80()
	doc["metrics"] = map[string]any{
		"operation": map[string]any{"a": filler},
		"commands":  map[string]any{"b": filler},
		"cursor":    map[string]any{"c": filler},
		"query":     map[string]any{"d": filler},
	}
	h.runner.script = []reply{{name: "serverStatus", db: "admin", doc: doc}}
	env := h.expectOK(ToolGetServerStatus, args(map[string]any{"sections": []any{"connections", "opcounters", "metrics"}}))

	if !equal(env.Data["missing_sections"], []any{}) || env.Data["sections"].(map[string]any)["connections"] == nil {
		t.Errorf("the groups survive the fit: %s", show(env.Data["sections"]))
	}
	if !equal(env.Data["sections"].(map[string]any)["metrics"], map[string]any{"elided": true}) {
		t.Errorf("metrics = %s", show(env.Data["sections"].(map[string]any)["metrics"]))
	}
	joined := strings.Join(env.Warnings, "\n")
	if !strings.Contains(joined, "metrics is") || !strings.Contains(joined, "narrower path") {
		t.Errorf("warnings = %v", env.Warnings)
	}
	raw, err := json.Marshal(env)
	if err != nil || len(raw) > h.deps.MaxPayloadBytes {
		t.Errorf("envelope is %d bytes (err %v), cap %d", len(raw), err, h.deps.MaxPayloadBytes)
	}
}

// decode runs a BSON document through the decoder the tools use, so a
// fixture written as bson.D yields the same values a server reply would.
func decode(doc any) map[string]any {
	raw, err := bson.Marshal(doc)
	if err != nil {
		panic(err)
	}
	m, err := docOf(raw)
	if err != nil {
		panic(err)
	}
	return m
}
