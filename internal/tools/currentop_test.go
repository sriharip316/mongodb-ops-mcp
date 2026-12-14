package tools

import (
	"errors"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sriharip316/mongodb-ops-mcp/internal/bsonjson"
	"github.com/sriharip316/mongodb-ops-mcp/internal/cmdb"
)

func projection() bson.D {
	p := bson.D{{Key: "_id", Value: 0}, {Key: "command", Value: 1}}
	for _, f := range currentOpFields {
		p = append(p, bson.E{Key: f, Value: 1})
	}
	return p
}

func TestCurrentOpPipeline(t *testing.T) {
	defaultSpec := bson.D{
		{Key: "allUsers", Value: true}, {Key: "idleConnections", Value: false},
		{Key: "idleCursors", Value: false}, {Key: "idleSessions", Value: false},
	}
	tests := []struct {
		name  string
		in    currentOpInput
		max   int
		want  bson.A
		limit int
	}{
		{
			name: "defaults",
			max:  100,
			want: bson.A{
				bson.D{{Key: "$currentOp", Value: defaultSpec}},
				bson.D{{Key: "$match", Value: bson.D{
					{Key: "secs_running", Value: bson.D{{Key: "$gte", Value: int32(5)}}},
					{Key: "active", Value: true},
				}}},
				bson.D{{Key: "$sort", Value: bson.D{{Key: "secs_running", Value: -1}}}},
				bson.D{{Key: "$limit", Value: int32(25)}},
				bson.D{{Key: "$project", Value: projection()}},
			},
			limit: 25,
		},
		{
			name: "every filter relaxed",
			in:   currentOpInput{MinSecsRunning: new(0), ActiveOnly: new(false), WaitingForLock: new(true)},
			max:  100,
			want: bson.A{
				bson.D{{Key: "$currentOp", Value: defaultSpec}},
				bson.D{{Key: "$match", Value: bson.D{
					{Key: "secs_running", Value: bson.D{{Key: "$gte", Value: int32(0)}}},
					{Key: "waitingForLock", Value: true},
				}}},
				bson.D{{Key: "$sort", Value: bson.D{{Key: "secs_running", Value: -1}}}},
				bson.D{{Key: "$limit", Value: int32(25)}},
				bson.D{{Key: "$project", Value: projection()}},
			},
			limit: 25,
		},
		{
			name: "the mongos' own operations",
			in:   currentOpInput{MongosLocalOnly: true},
			max:  100,
			want: bson.A{
				bson.D{{Key: "$currentOp", Value: append(defaultSpec, bson.E{Key: "localOps", Value: true})}},
				bson.D{{Key: "$match", Value: bson.D{
					{Key: "secs_running", Value: bson.D{{Key: "$gte", Value: int32(5)}}},
					{Key: "active", Value: true},
				}}},
				bson.D{{Key: "$sort", Value: bson.D{{Key: "secs_running", Value: -1}}}},
				bson.D{{Key: "$limit", Value: int32(25)}},
				bson.D{{Key: "$project", Value: projection()}},
			},
			limit: 25,
		},
		{
			name: "the limit stops at the ceiling",
			in:   currentOpInput{Limit: 500, WaitingForLock: new(false)},
			max:  40,
			want: bson.A{
				bson.D{{Key: "$currentOp", Value: defaultSpec}},
				bson.D{{Key: "$match", Value: bson.D{
					{Key: "secs_running", Value: bson.D{{Key: "$gte", Value: int32(5)}}},
					{Key: "active", Value: true},
					{Key: "waitingForLock", Value: false},
				}}},
				bson.D{{Key: "$sort", Value: bson.D{{Key: "secs_running", Value: -1}}}},
				bson.D{{Key: "$limit", Value: int32(40)}},
				bson.D{{Key: "$project", Value: projection()}},
			},
			limit: 40,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, limit := currentOpPipeline(&tt.in, tt.max)
			if show(got) != show(tt.want) {
				t.Errorf("pipeline = %s\n        want %s", show(got), show(tt.want))
			}
			if limit != tt.limit {
				t.Errorf("limit = %d, want %d", limit, tt.limit)
			}
		})
	}
}

func TestShapeCurrentOp(t *testing.T) {
	raw, err := bson.Marshal(bson.D{
		{Key: "opid", Value: int32(1234)},
		{Key: "secs_running", Value: 12.5},
		{Key: "op", Value: "query"},
		{Key: "ns", Value: "orders.events"},
		{Key: "command", Value: bson.D{{Key: "find", Value: "events"}, {Key: "filter", Value: bson.D{{Key: "email", Value: "someone@example.com"}}}}},
		{Key: "waitingForLock", Value: false},
		{Key: "planSummary", Value: "COLLSCAN"},
		{Key: "client", Value: "10.0.0.1:51000"},
		{Key: "appName", Value: "billing"},
		{Key: "shard", Value: "shardA"},
		{Key: "user", Value: "app@admin"},
		{Key: "microsecs_running", Value: int64(12500000)},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := shapeCurrentOp(raw)
	want := map[string]any{
		"opid": 1234, "secs_running": 12.5, "op": "query", "ns": "orders.events",
		"command_summary": "find orders.events", "waitingForLock": false,
		"planSummary": "COLLSCAN", "client": "10.0.0.1:51000", "appName": "billing", "shard": "shardA",
	}
	if !equal(got, want) {
		t.Errorf("op = %s\n    want %s", show(got), show(want))
	}
	if raw := show(got); strings.Contains(raw, "example.com") || strings.Contains(raw, `"command"`) {
		t.Errorf("the command document, with the query's literal values, leaked: %s", raw)
	}
}

// TestShapeCurrentOpVariants: an operation without a command document, and
// one whose command has no namespace.
func TestShapeCurrentOpVariants(t *testing.T) {
	noCommand := shapeCurrentOp(mustBSON(bson.D{{Key: "opid", Value: int32(7)}, {Key: "op", Value: "insert"}}))
	if _, ok := noCommand["command_summary"]; ok || !equal(noCommand, map[string]any{"opid": 7, "op": "insert"}) {
		t.Errorf("op without a command = %s", show(noCommand))
	}
	bare := shapeCurrentOp(mustBSON(bson.D{{Key: "command", Value: bson.D{{Key: "hello", Value: 1}}}, {Key: "op", Value: "command"}}))
	if bare["command_summary"] != "hello" {
		t.Errorf("command_summary = %v, want the bare command name", bare["command_summary"])
	}
	empty := shapeCurrentOp(mustBSON(bson.D{{Key: "command", Value: bson.D{}}}))
	if _, ok := empty["command_summary"]; ok {
		t.Errorf("an empty command has no name: %s", show(empty))
	}
	// A command on a database: $currentOp reports its namespace as
	// "<db>.$cmd", which says no more than the database does.
	admin := shapeCurrentOp(mustBSON(bson.D{
		{Key: "command", Value: bson.D{{Key: "sleep", Value: 1}}},
		{Key: "op", Value: "command"},
		{Key: "ns", Value: "admin.$cmd"},
	}))
	if admin["command_summary"] != "sleep admin" || admin["ns"] != "admin.$cmd" {
		t.Errorf("a command on a database = %s", show(admin))
	}
}

func mustBSON(doc bson.D) bson.Raw {
	raw, err := bson.Marshal(doc)
	if err != nil {
		panic(err)
	}
	return raw
}

func TestCurrentOpTool(t *testing.T) {
	h := newHarness(t)
	h.runner.script = []reply{{name: "aggregate", db: "admin", docs: []any{
		bson.D{{Key: "opid", Value: int32(2)}, {Key: "secs_running", Value: 40.0}, {Key: "op", Value: "query"}, {Key: "ns", Value: "orders.events"},
			{Key: "command", Value: bson.D{{Key: "getMore", Value: "cursor-1"}}}},
		bson.D{{Key: "opid", Value: int32(1)}, {Key: "secs_running", Value: 9.0}, {Key: "op", Value: "update"}, {Key: "ns", Value: "orders.items"},
			{Key: "command", Value: bson.D{{Key: "update", Value: "items"}}}},
	}}}
	env := h.expectOK(ToolGetCurrentOp, args(map[string]any{"min_secs_running": 5, "waiting_for_lock": false, "limit": 2}))

	h.wantField(env, "limit", 2)
	h.wantField(env, "filters", map[string]any{"min_secs_running": 5, "active_only": true, "waiting_for_lock": false})
	ops := h.arrayOf(env, "ops")
	if len(ops) != 2 || ops[0].(map[string]any)["command_summary"] != "getMore orders.events" {
		t.Errorf("ops = %s", show(ops))
	}
}

func TestCurrentOpDefaults(t *testing.T) {
	h := newHarness(t)
	h.runner.script = []reply{{name: "aggregate", db: "admin"}}
	env := h.expectOK(ToolGetCurrentOp, args(nil))
	h.wantField(env, "limit", 25)
	h.wantField(env, "filters", map[string]any{"min_secs_running": 5, "active_only": true})
	h.wantField(env, "ops", []any{})
	// $currentOp is the first key of the command the server received.
	if h.runner.sent != 1 {
		t.Errorf("commands sent = %d, want 1", h.runner.sent)
	}
}

// TestCurrentOpOnMongos: mongos_local_only is accepted on a mongos and sets
// localOps in the $currentOp stage.
func TestCurrentOpOnMongos(t *testing.T) {
	h := newHarness(t)
	h.resolver.rec.NodeType, h.resolver.rec.DeploymentMode = cmdb.NodeMongos, cmdb.ModeSharded
	h.runner.script = []reply{{name: "aggregate", db: "admin", check: func(cmd bson.D) error {
		stages, _ := value(cmd, "pipeline").(bson.A)
		stage, _ := stages[0].(bson.D)
		spec, _ := stage[0].Value.(bson.D)
		if v, ok := bsonjson.Get(spec, "localOps"); !ok || v != true {
			return errors.New("mongos_local_only sets localOps in $currentOp")
		}
		return nil
	}}}
	env := h.expectOK(ToolGetCurrentOp, args(map[string]any{"mongos_local_only": true}))
	if env.Meta.NodeType != cmdb.NodeMongos {
		t.Errorf("node_type = %q", env.Meta.NodeType)
	}
}
