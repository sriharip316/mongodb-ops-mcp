package tools

import (
	"errors"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/sriharip316/mongodb-ops-mcp/internal/cmdb"
	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

func TestShapeDBStats(t *testing.T) {
	direct := decode(bson.D{
		{Key: "db", Value: "orders"}, {Key: "collections", Value: int32(12)}, {Key: "views", Value: int32(0)},
		{Key: "objects", Value: int64(34000)}, {Key: "avgObjSize", Value: 211.0}, {Key: "dataSize", Value: 6.8},
		{Key: "storageSize", Value: 8.2}, {Key: "indexes", Value: int32(15)}, {Key: "indexSize", Value: 1.1},
		{Key: "totalSize", Value: 9.3}, {Key: "scaleFactor", Value: int64(1048576)},
		{Key: "fsUsedSize", Value: int64(1000)}, {Key: "fsTotalSize", Value: int64(2000)}, {Key: "ok", Value: 1.0},
	})

	data := shapeDBStats(direct, 1048576)
	if !equal(data, map[string]any{
		"exists": true, "scale": 1048576, "collections": 12, "views": 0, "objects": 34000,
		"avgObjSize": 211.0, "dataSize": 6.8, "storageSize": 8.2, "indexes": 15, "indexSize": 1.1,
		"fsUsedSize": 1000, "fsTotalSize": 2000,
	}) {
		t.Errorf("a replica-set route reports no per_shard and nothing else: %s", show(data))
	}

	// Through mongos the same counters are merged at the top level, and
	// each shard's copy sits under raw.
	sharded := decode(bson.D{
		{Key: "db", Value: "orders"}, {Key: "collections", Value: int32(12)}, {Key: "objects", Value: int64(34000)},
		{Key: "dataSize", Value: 6.8}, {Key: "storageSize", Value: 8.2}, {Key: "scaleFactor", Value: int64(1048576)},
		{Key: "raw", Value: bson.D{
			{Key: "shardB/b:27018,b2:27018", Value: bson.D{{Key: "collections", Value: int32(2)}, {Key: "objects", Value: int64(4000)}, {Key: "dataSize", Value: 0.8}}},
			{Key: "shardA/a:27018,a2:27018", Value: bson.D{{Key: "collections", Value: int32(10)}, {Key: "objects", Value: int64(30000)}, {Key: "dataSize", Value: 6.0}}},
		}},
	})
	data = shapeDBStats(sharded, 1048576)
	if !equal(data["per_shard"], []any{
		map[string]any{"shard": "shardA", "host": "a:27018,a2:27018", "collections": 10, "objects": 30000, "dataSize": 6.0},
		map[string]any{"shard": "shardB", "host": "b:27018,b2:27018", "collections": 2, "objects": 4000, "dataSize": 0.8},
	}) {
		t.Errorf("per_shard = %s", show(data["per_shard"]))
	}
}

func collStatDoc(shard, host string, count int64, size, avg, storage, idxSize float64, idIdx, aIdx float64) bson.D {
	doc := bson.D{
		{Key: "ns", Value: "orders.events"},
		{Key: "storageStats", Value: bson.D{
			{Key: "size", Value: size}, {Key: "count", Value: count}, {Key: "avgObjSize", Value: avg},
			{Key: "storageSize", Value: storage}, {Key: "capped", Value: false}, {Key: "nindexes", Value: int32(2)},
			{Key: "indexDetails", Value: bson.D{{Key: "ignored", Value: "too large to return"}}},
			{Key: "indexSizes", Value: bson.D{{Key: "_id_", Value: idIdx}, {Key: "a_1", Value: aIdx}}},
			{Key: "totalIndexSize", Value: idxSize}, {Key: "scaleFactor", Value: int64(1048576)},
		}},
	}
	if shard != "" {
		doc = append(doc, bson.E{Key: "shard", Value: shard}, bson.E{Key: "host", Value: host})
	}
	return doc
}

func TestShapeCollStats(t *testing.T) {
	t.Run("one document", func(t *testing.T) {
		data := shapeCollStats([]map[string]any{decode(collStatDoc("", "", 100, 2.0, 20000.0, 3.0, 0.3, 0.1, 0.2))}, 1048576)
		if !equal(data["total"], map[string]any{
			"ns": "orders.events", "size": 2.0, "count": 100, "avgObjSize": 20000.0, "storageSize": 3.0,
			"totalIndexSize": 0.3, "nindexes": 2, "capped": false,
			"indexSizes": map[string]any{"_id_": 0.1, "a_1": 0.2},
		}) {
			t.Errorf("total = %s", show(data["total"]))
		}
		if _, ok := data["shards"]; ok {
			t.Errorf("a document without a shard is the whole collection: %s", show(data))
		}
		if !equal(data["scale"], 1048576) || data["exists"] != true {
			t.Errorf("data = %s", show(data))
		}
	})

	t.Run("one document per shard", func(t *testing.T) {
		data := shapeCollStats([]map[string]any{
			decode(collStatDoc("shardA", "a:27018", 100, 1.5, 15000.0, 2.0, 0.3, 0.1, 0.2)),
			decode(collStatDoc("shardB", "b:27018", 50, 0.5, 10000.0, 1.0, 0.3, 0.1, 0.2)),
		}, 1048576)
		if !equal(data["total"], map[string]any{
			"ns": "orders.events",
			// Sizes add up across shards; the average is weighted by count.
			"size": 2.0, "count": 150, "avgObjSize": 13333.33, "storageSize": 3.0, "totalIndexSize": 0.6,
			"nindexes": 2, "capped": false,
			"indexSizes": map[string]any{"_id_": 0.2, "a_1": 0.4},
		}) {
			t.Errorf("total = %s", show(data["total"]))
		}
		shards := data["shards"].([]any)
		if len(shards) != 2 {
			t.Fatalf("shards = %s", show(shards))
		}
		if !equal(shards[1], map[string]any{
			"shard": "shardB", "host": "b:27018", "count": 50, "size": 0.5, "avgObjSize": 10000.0,
			"storageSize": 1.0, "totalIndexSize": 0.3, "nindexes": 2, "capped": false,
			"indexSizes": map[string]any{"_id_": 0.1, "a_1": 0.2},
		}) {
			t.Errorf("shard entry = %s; indexDetails stays behind", show(shards[1]))
		}
	})

	t.Run("no document at all", func(t *testing.T) {
		data := shapeCollStats(nil, 1)
		if !equal(data["total"], map[string]any{}) {
			t.Errorf("data = %s", show(data))
		}
	})
}

func TestShapeIndexStats(t *testing.T) {
	doc := func(name string, key bson.D, ops int64, shard, host string) map[string]any {
		d := bson.D{
			{Key: "name", Value: name}, {Key: "key", Value: key}, {Key: "host", Value: host},
			{Key: "accesses", Value: bson.D{{Key: "ops", Value: ops}, {Key: "since", Value: ago(time.Hour)}}},
			{Key: "spec", Value: bson.D{{Key: "v", Value: int32(2)}}},
		}
		if shard != "" {
			d = append(d, bson.E{Key: "shard", Value: shard})
		}
		return decode(d)
	}
	data := shapeIndexStats([]map[string]any{
		doc("a_1", bson.D{{Key: "a", Value: 1}}, 900, "shardA", "a:27018"),
		doc("z_1", bson.D{{Key: "z", Value: 1}}, 0, "shardA", "a:27018"),
		doc("a_1", bson.D{{Key: "a", Value: 1}}, 10, "shardB", "b:27018"),
		doc("m_1", bson.D{{Key: "m", Value: 1}}, 0, "", "c:27017"),
	})
	want := []any{
		map[string]any{"name": "m_1", "key": map[string]any{"m": 1}, "ops_count": 0, "since": "2026-12-13T09:30:00.000Z", "host": "c:27017"},
		map[string]any{"name": "z_1", "key": map[string]any{"z": 1}, "ops_count": 0, "since": "2026-12-13T09:30:00.000Z", "host": "a:27018", "shard": "shardA"},
		map[string]any{"name": "a_1", "key": map[string]any{"a": 1}, "ops_count": 10, "since": "2026-12-13T09:30:00.000Z", "host": "b:27018", "shard": "shardB"},
		map[string]any{"name": "a_1", "key": map[string]any{"a": 1}, "ops_count": 900, "since": "2026-12-13T09:30:00.000Z", "host": "a:27018", "shard": "shardA"},
	}
	if !equal(data, map[string]any{"exists": true, "indexes": want}) {
		t.Errorf("data = %s\n    want %s", show(data), show(want))
	}
}

func listing(db string) reply {
	doc := bson.D{{Key: "databases", Value: bson.A{}}}
	if db != "" {
		doc[0].Value = bson.A{bson.D{{Key: "name", Value: db}}}
	}
	return reply{name: "listDatabases", db: "admin", doc: doc}
}

// dbStatsReply is a dbStats reply that also checks the scale the tool sent.
func dbStatsReply(wantScale int64, doc bson.D) reply {
	return reply{name: "dbStats", db: "orders", doc: doc, check: func(cmd bson.D) error {
		if scale, _ := value(cmd, "scale").(int64); scale != wantScale {
			return errors.New("scale sent = " + show(scale))
		}
		return nil
	}}
}

var dbFacts = bson.D{
	{Key: "db", Value: "orders"}, {Key: "collections", Value: int32(3)}, {Key: "objects", Value: int64(1200)},
}

func TestDbStatsTool(t *testing.T) {
	t.Run("megabytes by default", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{listing("orders"), dbStatsReply(defaultScale, dbFacts)}
		env := h.expectOK(ToolGetDbStats, args(map[string]any{"db_name": "orders"}))
		h.wantField(env, "exists", true)
		h.wantField(env, "scale", 1048576)
		h.wantField(env, "collections", 3)
	})

	t.Run("the caller's scale", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{listing("orders"), dbStatsReply(1024, dbFacts)}
		env := h.expectOK(ToolGetDbStats, args(map[string]any{"db_name": "orders", "scale": 1024}))
		h.wantField(env, "scale", 1024)
	})

	t.Run("a database that does not exist", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{listing("")}
		env := h.expectOK(ToolGetDbStats, args(map[string]any{"db_name": "nope"}))
		h.wantField(env, "exists", false)
		h.wantField(env, "db", "nope")
		if len(env.Warnings) != 1 || !strings.Contains(env.Warnings[0], "nope") {
			t.Errorf("warnings = %v", env.Warnings)
		}
		if h.runner.sent != 1 {
			t.Errorf("commands sent = %d, want just the existence check", h.runner.sent)
		}
	})
}

func TestCollStatsTool(t *testing.T) {
	t.Run("a collection that does not exist", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{{name: "aggregate", db: "orders", err: mongo.CommandError{
			Code: codeNamespaceNotFound, Name: "NamespaceNotFound", Message: "ns does not exist: orders.nope",
		}}}
		env := h.expectOK(ToolGetCollStats, args(map[string]any{"db_name": "orders", "collection_name": "nope"}))
		h.wantField(env, "exists", false)
		h.wantField(env, "namespace", "orders.nope")
		if len(env.Warnings) != 1 {
			t.Errorf("warnings = %v", env.Warnings)
		}
	})

	t.Run("statistics", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{{name: "aggregate", db: "orders", docs: []any{collStatDoc("", "", 7, 0.001, 150.0, 0.004, 0.002, 0.001, 0.001)}}}
		env := h.expectOK(ToolGetCollStats, args(map[string]any{"db_name": "orders", "collection_name": "events"}))
		total := h.at(env, "total")
		if !equal(total["count"], 7) || !equal(total["avgObjSize"], 150.0) {
			t.Errorf("total = %s", show(total))
		}
	})
}

func TestIndexStatsTool(t *testing.T) {
	h := newHarness(t)
	h.runner.script = []reply{
		{name: "aggregate", db: "orders"},
		{name: "aggregate", db: "orders", docs: []any{bson.D{
			{Key: "name", Value: "_id_"}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}, {Key: "host", Value: "b:27017"},
			{Key: "accesses", Value: bson.D{{Key: "ops", Value: int64(4)}, {Key: "since", Value: ago(0)}}},
		}}},
	}
	env := h.expectOK(ToolGetIndexStats, args(map[string]any{"db_name": "orders", "collection_name": "events"}))
	if !equal(env.Data["indexes"], []any{map[string]any{
		"name": "_id_", "key": map[string]any{"_id": 1}, "ops_count": 4, "since": "2026-12-13T10:30:00.000Z", "host": "b:27017",
	}}) {
		t.Errorf("indexes = %s", show(env.Data["indexes"]))
	}

	// The existence check is not repeated under a different name: it is the
	// same $collStats aggregation with scale 1.
	for _, rp := range h.runner.rps[1:] {
		if rp.Mode() != readpref.PrimaryPreferredMode {
			t.Errorf("read preference = %v, want primaryPreferred", rp.Mode())
		}
	}
}

func TestStatsRefusals(t *testing.T) {
	tests := []struct {
		name    string
		tool    string
		in      map[string]any
		arrange func(h *harness)
	}{
		{"scale below 1", ToolGetCollStats, map[string]any{"db_name": "orders", "collection_name": "events", "scale": 0}, func(*harness) {}},
		{"scale above 2^50", ToolGetDbStats, map[string]any{"db_name": "orders", "scale": 1 << 51}, func(*harness) {}},
		{"system collection", ToolGetIndexStats, map[string]any{"db_name": "orders", "collection_name": "system.profile"}, func(*harness) {}},
		{"invalid database name", ToolGetDbStats, map[string]any{"db_name": "or.ders"}, func(*harness) {}},
		{"arbiter", ToolGetDbStats, map[string]any{"db_name": "orders"}, func(h *harness) { h.resolver.rec.NodeType = cmdb.NodeArbiter }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			tt.arrange(h)
			want := envelope.InvalidArgument
			if tt.name == "arbiter" {
				want = envelope.ToolNotApplicable
			}
			h.expectCode(tt.tool, args(tt.in), want)
			if h.runner.sent != 0 {
				t.Errorf("commands sent = %d, want 0", h.runner.sent)
			}
		})
	}
}
