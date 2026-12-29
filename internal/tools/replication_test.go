package tools

import (
	"errors"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/sriharip316/mongodb-ops-mcp/internal/bsonjson"
	"github.com/sriharip316/mongodb-ops-mcp/internal/cmdb"
	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/mongox"
)

var baseTime = time.Date(2026, 12, 13, 10, 30, 0, 0, time.UTC)

// ago is baseTime minus d, as the BSON date a server reply carries.
func ago(d time.Duration) bson.DateTime { return bson.NewDateTimeFromTime(baseTime.Add(-d)) }

// member is one entry of a replSetGetStatus reply. optime is 0 for an
// arbiter, which carries no optime at all.
func member(name string, id int32, state int, stateStr string, health float64, optime bson.DateTime) bson.D {
	m := bson.D{
		{Key: "_id", Value: id}, {Key: "name", Value: name}, {Key: "health", Value: health},
		{Key: "state", Value: int32(state)}, {Key: "stateStr", Value: stateStr}, {Key: "uptime", Value: int32(500)},
	}
	if optime != 0 {
		m = append(m, bson.E{Key: "optimeDate", Value: optime})
	}
	return m
}

func TestShapeReplsetStatus(t *testing.T) {
	doc := decode(bson.D{
		{Key: "set", Value: "rs0"},
		{Key: "date", Value: ago(0)},
		{Key: "myState", Value: int32(2)},
		{Key: "term", Value: int64(3)},
		{Key: "optimes", Value: bson.D{{Key: "appliedOpTime", Value: "ignored"}}},
		{Key: "members", Value: bson.A{
			member("a:27017", 0, 1, "PRIMARY", 1.0, ago(0)),
			append(member("b:27017", 1, 2, "SECONDARY", 1.0, ago(7250*time.Millisecond)),
				bson.E{Key: "syncSourceHost", Value: "a:27017"},
				bson.E{Key: "lastHeartbeat", Value: ago(time.Second)},
				bson.E{Key: "lastHeartbeatMessage", Value: ""}),
			append(member("arb:27017", 2, 7, "ARBITER", 1.0, 0),
				bson.E{Key: "syncSourceHost", Value: "a:27017"}),
			append(member("c:27017", 3, 8, "(not reachable/healthy)", 0.0, ago(time.Minute)),
				bson.E{Key: "lastHeartbeatMessage", Value: "Error connecting to c:27017"}),
		}},
	})

	data := shapeReplsetStatus(doc)
	if !equal(data["set"], "rs0") || !equal(data["myState"], 2) || !equal(data["term"], 3) || !equal(data["primary"], "a:27017") {
		t.Errorf("header = %s", show(data))
	}
	if data["date"] != "2026-12-13T10:30:00.000Z" {
		t.Errorf("date = %v", data["date"])
	}
	if got := fieldsOf(data); !equal(got, []string{"date", "members", "myState", "primary", "set", "term"}) {
		t.Errorf("fields = %v; the reply's other content is not passed on", got)
	}

	members := data["members"].([]any)
	if len(members) != 4 {
		t.Fatalf("members = %s", show(members))
	}
	// lag_seconds is null for the primary, for an arbiter and for a member
	// whose health is not 1, whatever its optime says.
	for i, want := range []any{nil, 7.25, nil, nil} {
		if lag := members[i].(map[string]any)["lag_seconds"]; !equal(lag, want) {
			t.Errorf("member %d lag = %v, want %v", i, lag, want)
		}
	}
	if !equal(members[0], map[string]any{
		"id": 0, "name": "a:27017", "health": 1.0, "state": 1, "stateStr": "PRIMARY", "uptime": 500,
		"optimeDate": "2026-12-13T10:30:00.000Z", "lag_seconds": nil,
	}) {
		t.Errorf("primary = %s", show(members[0]))
	}
	if m := members[1].(map[string]any); m["syncSourceHost"] != "a:27017" || m["lastHeartbeat"] != "2026-12-13T10:29:59.000Z" {
		t.Errorf("secondary = %s", show(m))
	}
	if _, ok := members[2].(map[string]any)["optimeDate"]; ok {
		t.Errorf("an arbiter has no optimeDate: %s", show(members[2]))
	}
	if m := members[3].(map[string]any); m["lastHeartbeatMessage"] != "Error connecting to c:27017" || !equal(m["health"], 0.0) {
		t.Errorf("unreachable member = %s", show(m))
	}
}

// TestShapeReplsetStatusWithoutPrimary: with no primary there is nothing to
// measure a lag against.
func TestShapeReplsetStatusWithoutPrimary(t *testing.T) {
	doc := decode(bson.D{
		{Key: "set", Value: "rs0"}, {Key: "myState", Value: int32(2)},
		{Key: "members", Value: bson.A{member("b:27017", 1, 2, "SECONDARY", 1.0, ago(time.Second))}},
	})
	data := shapeReplsetStatus(doc)
	if data["primary"] != nil {
		t.Errorf("primary = %v, want null", data["primary"])
	}
	if lag := data["members"].([]any)[0].(map[string]any)["lag_seconds"]; lag != nil {
		t.Errorf("lag = %v, want null", lag)
	}
}

func TestShapeReplsetConfig(t *testing.T) {
	doc := decode(bson.D{{Key: "config", Value: bson.D{
		{Key: "_id", Value: "rs0"},
		{Key: "version", Value: int32(4)},
		{Key: "term", Value: int64(2)},
		{Key: "protocolVersion", Value: int64(1)},
		{Key: "members", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(0)}, {Key: "host", Value: "a:27017"}, {Key: "arbiterOnly", Value: false},
				{Key: "buildIndexes", Value: true}, {Key: "hidden", Value: false}, {Key: "priority", Value: 1.0},
				{Key: "tags", Value: bson.D{}}, {Key: "secondaryDelaySecs", Value: int64(0)}, {Key: "votes", Value: int32(1)}},
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "host", Value: "b:27017"}, {Key: "arbiterOnly", Value: false},
				{Key: "hidden", Value: true}, {Key: "priority", Value: 0.0},
				{Key: "tags", Value: bson.D{{Key: "dc", Value: "east"}}}, {Key: "secondaryDelaySecs", Value: int64(3600)}, {Key: "votes", Value: int32(0)}},
		}},
		{Key: "settings", Value: bson.D{
			{Key: "chainingAllowed", Value: true},
			{Key: "heartbeatIntervalMillis", Value: int64(2000)},
			{Key: "heartbeatTimeoutSecs", Value: int64(10)},
			{Key: "electionTimeoutMillis", Value: int64(10000)},
			{Key: "catchUpTimeoutMillis", Value: int64(-1)},
			{Key: "catchUpTakeoverDelayMillis", Value: int64(30000)},
			{Key: "getLastErrorDefaults", Value: bson.D{{Key: "w", Value: "majority"}, {Key: "wtimeout", Value: int32(0)}}},
		}},
	}}})

	data := shapeReplsetConfig(doc)
	if !equal(data["set"], "rs0") || !equal(data["version"], 4) || !equal(data["term"], 2) {
		t.Errorf("header = %s", show(data))
	}
	if !equal(data["settings"], map[string]any{
		"chaining_allowed":          true,
		"heartbeat_interval_ms":     2000,
		"heartbeat_timeout_secs":    10,
		"election_timeout_ms":       10000,
		"catchup_timeout_ms":        -1,
		"catchup_takeover_delay_ms": 30000,
		"default_write_concern":     map[string]any{"w": "majority", "wtimeout": 0},
	}) {
		t.Errorf("settings = %s", show(data["settings"]))
	}
	members := data["members"].([]any)
	if !equal(members[0], map[string]any{
		"id": 0, "host": "a:27017", "arbiter_only": false, "priority": 1.0, "votes": 1,
		"hidden": false, "secondary_delay_secs": 0, "tags": map[string]any{},
	}) {
		t.Errorf("member 0 = %s", show(members[0]))
	}
	if m := members[1].(map[string]any); m["hidden"] != true || !equal(m["priority"], 0.0) || !equal(m["secondary_delay_secs"], 3600) || !equal(m["tags"], map[string]any{"dc": "east"}) {
		t.Errorf("member 1 = %s", show(m))
	}
}

var chunkUUID = bson.Binary{Subtype: 4, Data: []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}}

func TestShapeChunkDistribution(t *testing.T) {
	coll := shardedCollection{ID: "orders.events", UUID: chunkUUID, Key: bson.D{{Key: "customer_id", Value: int32(1)}}}
	data := shapeChunkDistribution("orders.events", coll, []chunkGroup{
		{"shardB", false, 5}, {"shardA", false, 3}, {"shardA", true, 1},
	})

	if !equal(data["total_chunks"], 9) || !equal(data["jumbo_chunks"], 1) || data["sharded"] != true || data["unique"] != false {
		t.Errorf("totals = %s", show(data))
	}
	if !equal(data["uuid"], "01020304-0506-0708-090a-0b0c0d0e0f10") || !equal(data["key"], map[string]any{"customer_id": 1}) {
		t.Errorf("uuid = %v, key = %s", data["uuid"], show(data["key"]))
	}
	if !equal(data["shards"], []any{
		map[string]any{"shard": "shardA", "chunks": 4, "jumbo_chunks": 1, "percent": 44.4},
		map[string]any{"shard": "shardB", "chunks": 5, "jumbo_chunks": 0, "percent": 55.6},
	}) {
		t.Errorf("shards = %s", show(data["shards"]))
	}

	empty := shapeChunkDistribution("orders.events", coll, nil)
	if !equal(empty["total_chunks"], 0) || !equal(empty["shards"], []any{}) {
		t.Errorf("a sharded collection with no chunks: %s", show(empty))
	}
}

// value returns a command's field.
func value(doc bson.D, name string) any {
	v, _ := bsonjson.Get(doc, name)
	return v
}

// field returns a command's field as a document: the shape a find or an
// aggregate hands to the server.
func field(cmd bson.D, name string) bson.D {
	d, _ := value(cmd, name).(bson.D)
	return d
}

// chunkFind is the find on config.collections the tool starts with.
func chunkFind(found bool) reply {
	rep := reply{name: "find", db: "config"}
	if found {
		rep.docs = []any{bson.D{
			{Key: "_id", Value: "orders.events"}, {Key: "uuid", Value: chunkUUID},
			{Key: "key", Value: bson.D{{Key: "customer_id", Value: int32(1)}}}, {Key: "unique", Value: true},
		}}
	}
	rep.check = func(cmd bson.D) error {
		if ns := value(field(cmd, "filter"), "_id"); ns != "orders.events" {
			return errors.New("config.collections is looked up by the namespace")
		}
		return nil
	}
	return rep
}

func chunkCounts(jumboOnly bool) reply {
	return reply{name: "aggregate", db: "config", docs: []any{
		bson.D{{Key: "_id", Value: bson.D{{Key: "shard", Value: "shardA"}, {Key: "jumbo", Value: false}}}, {Key: "n", Value: int32(7)}},
		bson.D{{Key: "_id", Value: bson.D{{Key: "shard", Value: "shardB"}, {Key: "jumbo", Value: true}}}, {Key: "n", Value: int32(2)}},
	}, check: func(cmd bson.D) error {
		stages, _ := value(cmd, "pipeline").(bson.A)
		if len(stages) != 2 {
			return errors.New("the counts come from $match and $group")
		}
		match, _ := stages[0].(bson.D)
		if match[0].Key != "$match" {
			return errors.New("the first stage is $match")
		}
		body := match[0].Value.(bson.D)
		if uuid, _ := value(body, "uuid").(bson.Binary); string(uuid.Data) != string(chunkUUID.Data) || uuid.Subtype != chunkUUID.Subtype {
			return errors.New("chunks are matched by the collection's UUID, as BSON")
		}
		if _, hasJumbo := bsonjson.Get(body, "jumbo"); hasJumbo != jumboOnly {
			return errors.New("the jumbo filter follows only_jumbo_chunks")
		}
		return nil
	}}
}

func chunkTags() reply {
	return reply{name: "find", db: "config", docs: []any{bson.D{
		{Key: "tag", Value: "eu"},
		{Key: "min", Value: bson.D{{Key: "customer_id", Value: bson.MinKey{}}}},
		{Key: "max", Value: bson.D{{Key: "customer_id", Value: int64(100)}}},
	}}, check: func(cmd bson.D) error {
		if ns := value(field(cmd, "filter"), "ns"); ns != "orders.events" {
			return errors.New("zone ranges are looked up by namespace")
		}
		return nil
	}}
}

func chunkRangeFind(maxLimit int64) reply {
	return reply{name: "find", db: "config", docs: []any{bson.D{
		{Key: "min", Value: bson.D{{Key: "customer_id", Value: bson.MinKey{}}}},
		{Key: "max", Value: bson.D{{Key: "customer_id", Value: int64(100)}}},
		{Key: "shard", Value: "shardA"}, {Key: "jumbo", Value: false},
	}}, check: func(cmd bson.D) error {
		limit, _ := value(cmd, "limit").(int32)
		if limit <= 0 || int64(limit) > maxLimit {
			return errors.New("the ranges find is bounded by its limit")
		}
		if order := value(field(cmd, "sort"), "min"); order != 1 {
			return errors.New("ranges are sorted by min")
		}
		return nil
	}}
}

func TestChunkDistributionTool(t *testing.T) {
	sharded := func(h *harness) {
		h.resolver.rec.NodeType, h.resolver.rec.DeploymentMode = cmdb.NodeMongos, cmdb.ModeSharded
	}
	t.Run("not sharded", func(t *testing.T) {
		h := newHarness(t)
		sharded(h)
		h.runner.script = []reply{chunkFind(false)}
		env := h.expectOK(ToolGetCollectionChunkDist, args(map[string]any{"namespace": "orders.events"}))
		h.wantField(env, "sharded", false)
		h.wantField(env, "namespace", "orders.events")
		if len(env.Warnings) != 1 || !strings.Contains(env.Warnings[0], "not a sharded collection") {
			t.Errorf("warnings = %v", env.Warnings)
		}
	})

	t.Run("counts, zones and ranges", func(t *testing.T) {
		h := newHarness(t)
		sharded(h)
		h.runner.script = []reply{chunkFind(true), chunkCounts(false), chunkTags(), chunkRangeFind(5)}
		env := h.expectOK(ToolGetCollectionChunkDist, args(map[string]any{
			"namespace": "orders.events", "include_chunk_ranges": true, "max_ranges": 5,
		}))

		if env.Meta.ResolvedRole == nil || *env.Meta.ResolvedRole != mongox.RoleMongos {
			t.Errorf("resolved_role = %v, want MONGOS", env.Meta.ResolvedRole)
		}
		h.wantField(env, "sharded", true)
		h.wantField(env, "total_chunks", 9)
		h.wantField(env, "jumbo_chunks", 2)
		h.wantField(env, "shards", []any{
			map[string]any{"shard": "shardA", "chunks": 7, "jumbo_chunks": 0, "percent": 77.8},
			map[string]any{"shard": "shardB", "chunks": 2, "jumbo_chunks": 2, "percent": 22.2},
		})
		h.wantField(env, "zones", []any{map[string]any{
			"zone": "eu",
			"min":  map[string]any{"customer_id": "MinKey"},
			"max":  map[string]any{"customer_id": 100},
		}})
		h.wantField(env, "chunk_ranges", []any{map[string]any{
			"min": map[string]any{"customer_id": "MinKey"}, "max": map[string]any{"customer_id": 100},
			"shard": "shardA", "jumbo": false,
		}})
	})

	t.Run("ranges stay home unless asked", func(t *testing.T) {
		h := newHarness(t)
		sharded(h)
		h.runner.script = []reply{chunkFind(true), chunkCounts(true), chunkTags()}
		env := h.expectOK(ToolGetCollectionChunkDist, args(map[string]any{"namespace": "orders.events", "only_jumbo_chunks": true}))
		if _, ok := env.Data["chunk_ranges"]; ok {
			t.Errorf("chunk_ranges = %s, want none", show(env.Data["chunk_ranges"]))
		}
	})

	t.Run("the ranges limit follows the ceiling", func(t *testing.T) {
		h := newHarness(t)
		sharded(h)
		h.runner.script = []reply{chunkFind(true), chunkCounts(false), chunkTags(), chunkRangeFind(7)}
		h.expectOK(ToolGetCollectionChunkDist, args(map[string]any{
			"namespace": "orders.events", "include_chunk_ranges": true, "max_ranges": 7,
		}))
	})

	// The reads go to a secondary unless target_primary asks for the config
	// server primary, as the other deployment-scoped tools do (SPEC.md §2.2).
	for _, tt := range []struct {
		name   string
		flag   bool
		wantRP readpref.Mode
	}{
		{"a secondary by default", false, readpref.SecondaryPreferredMode},
		{"the config server primary with target_primary", true, readpref.PrimaryMode},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			sharded(h)
			h.runner.script = []reply{chunkFind(true), chunkCounts(false), chunkTags()}
			h.expectOK(ToolGetCollectionChunkDist, args(map[string]any{
				"namespace": "orders.events", "target_primary": tt.flag,
			}))
			if len(h.runner.rps) != 4 {
				t.Fatalf("commands run = %d, want hello and the three reads of config", len(h.runner.rps))
			}
			for i, rp := range h.runner.rps {
				if rp.Mode() != tt.wantRP {
					t.Errorf("command %d ran with read preference %v, want %v", i, rp.Mode(), tt.wantRP)
				}
			}
		})
	}

	t.Run("a mongod cannot serve it", func(t *testing.T) {
		h := newHarness(t)
		h.resolver.rec.DeploymentMode = cmdb.ModeSharded
		h.expectCode(ToolGetCollectionChunkDist, args(map[string]any{"namespace": "orders.events"}), envelope.ToolNotApplicable)
	})
}

// TestShardingOverviewTool: five reads through mongos, summed into one
// picture of the cluster.
func TestShardingOverviewTool(t *testing.T) {
	h := newHarness(t)
	h.resolver.rec.NodeType, h.resolver.rec.DeploymentMode = cmdb.NodeMongos, cmdb.ModeSharded
	h.runner.hello.LocalTime = bson.NewDateTimeFromTime(baseTime)
	h.runner.script = []reply{
		{name: "balancerStatus", db: "admin", doc: bson.D{
			{Key: "mode", Value: "full"}, {Key: "inBalancerRound", Value: false}, {Key: "numBalancerRounds", Value: int32(12)},
		}},
		{name: "find", db: "config", docs: []any{
			bson.D{{Key: "_id", Value: "shardA"}, {Key: "host", Value: "shardA/a:27018,b:27018"}, {Key: "state", Value: int32(1)}, {Key: "tags", Value: bson.A{"eu"}}},
			bson.D{{Key: "_id", Value: "shardB"}, {Key: "host", Value: "shardB/c:27018,d:27018"}, {Key: "state", Value: int32(1)}},
		}},
		{name: "find", db: "config", docs: []any{
			bson.D{{Key: "_id", Value: "orders.events"}, {Key: "dropped", Value: false}},
			bson.D{{Key: "_id", Value: "orders.items"}, {Key: "dropped", Value: false}},
			bson.D{{Key: "_id", Value: "gone.coll"}, {Key: "dropped", Value: true}},
		}, check: func(cmd bson.D) error {
			if p := field(cmd, "projection"); len(p) == 0 {
				return errors.New("only the namespace is read from config.collections")
			}
			return nil
		}},
		{name: "find", db: "config", docs: []any{
			bson.D{{Key: "_id", Value: "orders"}, {Key: "primary", Value: "shardA"}},
		}},
		{name: "find", db: "config", docs: []any{
			bson.D{{Key: "_id", Value: "mongos-a:27017"}, {Key: "mongoVersion", Value: "8.0.40"},
				{Key: "ping", Value: ago(3 * time.Second)}, {Key: "up", Value: int64(86400)}},
			bson.D{{Key: "_id", Value: "mongos-b:27017"}, {Key: "mongoVersion", Value: "8.0.40"},
				{Key: "ping", Value: ago(250 * time.Millisecond)}, {Key: "up", Value: int64(300)}},
		}},
	}
	env := h.expectOK(ToolGetShardingOverview, args(nil))

	h.wantField(env, "balancer", map[string]any{"mode": "full", "in_balancer_round": false, "num_balancer_rounds": 12})
	h.wantField(env, "sharded_collections", 2)
	h.wantField(env, "databases", []any{
		map[string]any{"name": "orders", "primary": "shardA", "sharded_collections": 2},
	})
	// A shard without tags reports [] rather than null.
	h.wantField(env, "shards", []any{
		map[string]any{"name": "shardA", "host": "shardA/a:27018,b:27018", "state": 1, "tags": []any{"eu"}},
		map[string]any{"name": "shardB", "host": "shardB/c:27018,d:27018", "state": 1, "tags": []any{}},
	})
	mongoses := h.arrayOf(env, "mongos")
	if len(mongoses) != 2 {
		t.Fatalf("mongos = %s", show(mongoses))
	}
	// The ping's age is measured against the mongos' own clock.
	if m := mongoses[0].(map[string]any); !equal(m["last_ping_seconds"], 3.0) || !equal(m["up"], 86400) {
		t.Errorf("mongos[0] = %s", show(m))
	}
	if m := mongoses[1].(map[string]any); !equal(m["last_ping_seconds"], 0.3) || m["version"] != "8.0.40" {
		t.Errorf("mongos[1] = %s", show(m))
	}
}

// TestShardingOverviewWithoutShardState: config.shards carries no state on
// 9.0. The entry then carries none either, rather than a null.
func TestShardingOverviewWithoutShardState(t *testing.T) {
	h := newHarness(t)
	h.resolver.rec.NodeType, h.resolver.rec.DeploymentMode = cmdb.NodeMongos, cmdb.ModeSharded
	h.runner.hello.LocalTime = bson.NewDateTimeFromTime(baseTime)
	h.runner.script = []reply{
		{name: "balancerStatus", db: "admin", doc: bson.D{
			{Key: "mode", Value: "off"}, {Key: "inBalancerRound", Value: false}, {Key: "numBalancerRounds", Value: int32(0)},
		}},
		{name: "find", db: "config", docs: []any{
			bson.D{{Key: "_id", Value: "shardA"}, {Key: "host", Value: "shardA/a:27018"}, {Key: "tags", Value: bson.A{"eu"}}},
		}},
		{name: "find", db: "config"},
		{name: "find", db: "config"},
		{name: "find", db: "config"},
	}
	env := h.expectOK(ToolGetShardingOverview, args(nil))
	h.wantField(env, "shards", []any{
		map[string]any{"name": "shardA", "host": "shardA/a:27018", "tags": []any{"eu"}},
	})
}

// TestShardingOverviewReadPreference: the reads go to a secondary unless
// target_primary asks for the config server primary. Every deployment-scoped
// tool takes the flag (SPEC.md §5).
func TestShardingOverviewReadPreference(t *testing.T) {
	for _, tt := range []struct {
		name   string
		flag   bool
		wantRP readpref.Mode
	}{
		{"a secondary by default", false, readpref.SecondaryPreferredMode},
		{"the config server primary with target_primary", true, readpref.PrimaryMode},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			h.resolver.rec.NodeType, h.resolver.rec.DeploymentMode = cmdb.NodeMongos, cmdb.ModeSharded
			h.runner.script = []reply{
				{name: "balancerStatus", db: "admin", doc: bson.D{{Key: "mode", Value: "off"}}},
				{name: "find", db: "config"},
				{name: "find", db: "config"},
				{name: "find", db: "config"},
				{name: "find", db: "config"},
			}
			h.expectOK(ToolGetShardingOverview, args(map[string]any{"target_primary": tt.flag}))
			if len(h.runner.rps) != 6 {
				t.Fatalf("commands run = %d, want hello and the five reads", len(h.runner.rps))
			}
			for i, rp := range h.runner.rps {
				if rp.Mode() != tt.wantRP {
					t.Errorf("command %d ran with read preference %v, want %v", i, rp.Mode(), tt.wantRP)
				}
			}
		})
	}
}
