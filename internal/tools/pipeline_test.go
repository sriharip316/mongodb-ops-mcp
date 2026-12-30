package tools

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/sriharip316/mongodb-ops-mcp/internal/cmdb"
	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/mongox"
)

// TestRefusalsNeverReachMongoDB walks the pipeline's fixed order: every
// failure that is decided before a connection must leave the pool, and
// where it applies the resolver, untouched.
func TestRefusalsNeverReachMongoDB(t *testing.T) {
	tests := []struct {
		name    string
		arrange func(h *harness)
		tool    string
		in      map[string]any
		want    envelope.Code
		// resolved reports whether the CMDB was consulted first.
		resolved bool
	}{
		{
			name: "unknown server",
			arrange: func(h *harness) {
				h.resolver.err = envelope.Err(envelope.ServerNotFound, "no row")
			},
			tool: ToolGetServerStatus, in: args(nil),
			want: envelope.ServerNotFound, resolved: true,
		},
		{
			name: "CMDB unavailable",
			arrange: func(h *harness) {
				h.resolver.err = envelope.Err(envelope.CmdbUnavailable, "no cached record")
			},
			tool: ToolGetServerStatus, in: args(nil),
			want: envelope.CmdbUnavailable, resolved: true,
		},
		{
			name: "arbiter asked for server status",
			arrange: func(h *harness) {
				h.resolver.rec.NodeType = cmdb.NodeArbiter
			},
			tool: ToolGetServerStatus, in: args(nil),
			want: envelope.ToolNotApplicable, resolved: true,
		},
		{
			name: "arbiter asked for replica-set status",
			arrange: func(h *harness) {
				h.resolver.rec.NodeType = cmdb.NodeArbiter
			},
			tool: ToolGetReplsetStatus, in: args(nil),
			want: envelope.ToolNotApplicable, resolved: true,
		},
		{
			name: "shard member asked for the sharding overview",
			arrange: func(h *harness) {
				h.resolver.rec.DeploymentMode = cmdb.ModeSharded
			},
			tool: ToolGetShardingOverview, in: args(nil),
			want: envelope.ToolNotApplicable, resolved: true,
		},
		{
			name: "arbiter asked for the collections of a database",
			arrange: func(h *harness) {
				h.resolver.rec.NodeType = cmdb.NodeArbiter
			},
			tool: ToolListCollections, in: args(map[string]any{"db_name": "orders"}),
			want: envelope.ToolNotApplicable, resolved: true,
		},
		{
			name:    "invalid name pattern",
			arrange: func(h *harness) {},
			tool:    ToolListDatabases,
			in:      args(map[string]any{"name_pattern": "(unclosed"}),
			want:    envelope.InvalidArgument,
		},
		{
			name:    "database name with a dot",
			arrange: func(h *harness) {},
			tool:    ToolListCollections,
			in:      args(map[string]any{"db_name": "my.db"}),
			want:    envelope.InvalidArgument,
		},
		{
			name: "in-flight limit reached",
			arrange: func(h *harness) {
				h.limiter.err = envelope.Err(envelope.ServerBusy, "limit")
			},
			tool: ToolGetServerStatus, in: args(nil),
			want: envelope.ServerBusy, resolved: true,
		},
		{
			name:    "invalid log filter",
			arrange: func(h *harness) {},
			tool:    ToolGetServerLogs,
			in:      args(map[string]any{"filter_pattern": "(unclosed"}),
			want:    envelope.InvalidArgument,
		},
		{
			name:    "system collection",
			arrange: func(h *harness) {},
			tool:    ToolGetCollStats,
			in:      args(map[string]any{"db_name": "admin", "collection_name": "system.users"}),
			want:    envelope.InvalidArgument,
		},
		{
			name:    "scale out of range",
			arrange: func(h *harness) {},
			tool:    ToolGetDbStats,
			in:      args(map[string]any{"db_name": "orders", "scale": 0}),
			want:    envelope.InvalidArgument,
		},
		{
			name:    "tail above the ceiling",
			arrange: func(h *harness) {},
			tool:    ToolGetServerLogs,
			in:      args(map[string]any{"tail_lines": 201}),
			want:    envelope.InvalidArgument,
		},
		{
			name:    "unknown field",
			arrange: func(h *harness) {},
			tool:    ToolGetServerStatus,
			in:      args(map[string]any{"sections": "connections", "extra": true}),
			want:    envelope.InvalidArgument,
		},
		{
			name:    "mistyped field",
			arrange: func(h *harness) {},
			tool:    ToolGetCurrentOp,
			in:      args(map[string]any{"limit": "ten"}),
			want:    envelope.InvalidArgument,
		},
		{
			name:    "executing explain on a prod primary without confirmation",
			arrange: func(h *harness) {},
			tool:    ToolExplainQuery,
			in: args(map[string]any{
				"db_name": "orders", "collection_name": "events", "operation_type": "find",
				"verbosity": "executionStats", "target_primary": true,
			}),
			want: envelope.GuardrailBlocked, resolved: true,
		},
		{
			name:    "prod explain above its time limit",
			arrange: func(h *harness) {},
			tool:    ToolExplainQuery,
			in: args(map[string]any{
				"db_name": "orders", "collection_name": "events", "operation_type": "find", "max_time_ms": 2001,
			}),
			want: envelope.GuardrailBlocked, resolved: true,
		},
		{
			name:    "stage outside the allowlist",
			arrange: func(h *harness) {},
			tool:    ToolExplainQuery,
			in: args(map[string]any{
				"db_name": "orders", "collection_name": "events", "operation_type": "aggregate",
				"pipeline": []any{map[string]any{"$merge": map[string]any{"into": "x"}}},
			}),
			want: envelope.GuardrailBlocked,
		},
		{
			name:    "server-side JavaScript",
			arrange: func(h *harness) {},
			tool:    ToolExplainQuery,
			in: args(map[string]any{
				"db_name": "orders", "collection_name": "events", "operation_type": "find",
				"filter": map[string]any{"$where": "sleep(1000)"},
			}),
			want: envelope.GuardrailBlocked,
		},
		{
			name:    "find with a pipeline",
			arrange: func(h *harness) {},
			tool:    ToolExplainQuery,
			in: args(map[string]any{
				"db_name": "orders", "collection_name": "events", "operation_type": "find",
				"pipeline": []any{map[string]any{"$match": map[string]any{"a": 1}}},
			}),
			want: envelope.InvalidArgument,
		},
		{
			name:    "local-only current op on a mongod",
			arrange: func(h *harness) {},
			tool:    ToolGetCurrentOp,
			in:      args(map[string]any{"mongos_local_only": true}),
			want:    envelope.InvalidArgument, resolved: true,
		},
		{
			name:    "namespace without a database",
			arrange: func(h *harness) {},
			tool:    ToolGetCollectionChunkDist,
			in:      args(map[string]any{"namespace": "events"}),
			want:    envelope.InvalidArgument,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			tt.arrange(h)
			h.expectCode(tt.tool, tt.in, tt.want)
			if h.pool.Len() != 0 {
				t.Errorf("a refused call must not open a MongoDB client; opened %d", h.pool.Len())
			}
			if got := len(h.resolver.names); (got == 1) != tt.resolved {
				t.Errorf("CMDB was consulted %d times; resolved=%v", got, tt.resolved)
			}
		})
	}
}

// TestNotApplicableNamesANode checks that a refusal tells the agent what to
// do instead.
func TestNotApplicableNamesANode(t *testing.T) {
	tests := []struct {
		name     string
		nodeType string
		tool     string
		contains []string
	}{
		{"arbiter", cmdb.NodeArbiter, ToolGetReplsetStatus, []string{"arbiter mongo-a", "rs0"}},
		{"sharding on a member", cmdb.NodeMongod, ToolGetShardingOverview, []string{"mongos", "orders"}},
		{"status on an arbiter", cmdb.NodeArbiter, ToolGetServerStatus, []string{"mongod"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			h.resolver.rec.NodeType = tt.nodeType
			env := h.expectCode(tt.tool, args(nil), envelope.ToolNotApplicable)
			for _, s := range tt.contains {
				if !strings.Contains(env.Error.Message, s) {
					t.Errorf("message %q does not mention %q", env.Error.Message, s)
				}
			}
		})
	}
}

// TestLiveFailures covers the failures that only a connection can reveal.
func TestLiveFailures(t *testing.T) {
	tests := []struct {
		name    string
		arrange func(h *harness)
		tool    string
		want    envelope.Code
	}{
		{"wrong credentials at hello", func(h *harness) {
			h.runner.helloErr = envelope.Err(envelope.AuthFailed, "authentication failed")
		}, ToolGetServerStatus, envelope.AuthFailed},
		{"unreachable node", func(h *harness) {
			h.runner.helloErr = envelope.Err(envelope.ConnectionTimeout, "unreachable")
		}, ToolGetServerStatus, envelope.ConnectionTimeout},
		{"server older than 7.0", func(h *harness) {
			// mongox.Session.Hello refuses it; the fake stands in for that.
			h.runner.helloErr = envelope.Err(envelope.UnsupportedVersion, "maxWireVersion 13")
		}, ToolGetServerStatus, envelope.UnsupportedVersion},
		{"command not permitted", func(h *harness) {
			h.runner.script = []reply{{name: "serverStatus", err: envelope.Err(envelope.AuthForbidden, "lacks the privilege")}}
		}, ToolGetServerStatus, envelope.AuthForbidden},
		{"command timed out", func(h *harness) {
			h.runner.script = []reply{{name: "serverStatus", err: envelope.Err(envelope.CommandTimeout, "deadline")}}
		}, ToolGetServerStatus, envelope.CommandTimeout},
		{"credential cannot be read", func(h *harness) {
			h.creds.err = envelope.Err(envelope.InternalError, "password file unreadable")
		}, ToolGetServerStatus, envelope.InternalError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			tt.arrange(h)
			env := h.expectCode(tt.tool, args(nil), tt.want)
			// The live role is known as soon as hello answered.
			if tt.want == envelope.AuthForbidden && (env.Meta.ResolvedRole == nil || *env.Meta.ResolvedRole != mongox.RolePrimary) {
				t.Errorf("resolved_role = %v, want %s", env.Meta.ResolvedRole, mongox.RolePrimary)
			}
			if len(h.pool.released) == 1 && !h.pool.released[0] {
				t.Errorf("the client handle must be released after a failed command")
			}
			if h.limiter.held != 0 {
				t.Errorf("the concurrency slot must be released after a failed call")
			}
		})
	}
}

// TestMetaDescribesTheCall pins the envelope of a successful node-scoped
// call (SPEC.md §6.1).
func TestMetaDescribesTheCall(t *testing.T) {
	h := newHarness(t)
	env := h.expectOK(ToolResolveServerTopology, args(map[string]any{"alert_id": "INC-42"}))

	if env.Meta.ToolName != ToolResolveServerTopology || env.Meta.ServerName != "mongo-a" {
		t.Errorf("meta = %+v", env.Meta)
	}
	if env.Meta.FQDN != "mongo-a.corp.local" || env.Meta.Port != 27017 || env.Meta.NodeType != "mongod" {
		t.Errorf("fqdn, port and node_type come from the CMDB: %+v", env.Meta)
	}
	if env.Meta.DeploymentName != "orders" || env.Meta.EnvTier != "prod" {
		t.Errorf("deployment = %+v", env.Meta)
	}
	if env.Meta.ResolvedRole == nil || *env.Meta.ResolvedRole != mongox.RolePrimary {
		t.Errorf("resolved_role = %v, want %s from hello", env.Meta.ResolvedRole, mongox.RolePrimary)
	}
	if env.Meta.Truncated || env.Meta.Omitted != nil {
		t.Errorf("a small reply is not truncated: %+v", env.Meta)
	}
	if _, err := parseRFC3339(env.Meta.ExecutedAt); err != nil {
		t.Errorf("executed_at = %q: %v", env.Meta.ExecutedAt, err)
	}
	if len(env.Meta.InvocationID) != 36 {
		t.Errorf("invocation_id = %q, want a UUID", env.Meta.InvocationID)
	}
	h.wantField(env, "deployment", map[string]any{"name": "orders", "mode": "replica_set", "env_tier": "prod"})
	if got := fieldsOf(env.Data); !equal(got, []string{"available_tools", "deployment", "peers", "server"}) {
		t.Errorf("data fields = %v", got)
	}
	roles := h.at(env, "server")
	if roles["role"] != mongox.RolePrimary || roles["rs_name"] != "rs0" || !equal(roles["max_wire_version"], 21) {
		t.Errorf("server = %v", roles)
	}
	if !equal(h.at(env, "peers"), map[string]any{
		"set": "rs0", "primary": "mongo-a.corp.local:27017",
		"hosts":    []any{"mongo-a.corp.local:27017", "mongo-b.corp.local:27017"},
		"passives": []any{}, "arbiters": []any{},
	}) {
		t.Errorf("peers = %s", show(env.Data["peers"]))
	}
	if got := h.arrayOf(env, "available_tools"); !equal(got, []any{
		ToolResolveServerTopology, ToolGetServerStatus, ToolGetServerLogs,
		ToolGetReplsetStatus, ToolGetReplsetConfig, ToolListDatabases, ToolListCollections,
		ToolGetDbStats, ToolGetCollStats,
		ToolGetIndexStats, ToolGetCurrentOp, ToolExplainQuery,
	}) {
		t.Errorf("available_tools = %v", got)
	}

	// The node-scoped route: a direct connection to the alerted node, and
	// hello on the call's own read preference.
	if len(h.pool.keys) != 1 {
		t.Fatalf("clients opened = %d, want 1", len(h.pool.keys))
	}
	key := h.pool.keys[0]
	if key.URI != h.resolver.rec.DirectURI || !key.Direct || key.CredentialGen != 7 {
		t.Errorf("pool key = %+v", key)
	}
	if h.creds.tier != "prod" {
		t.Errorf("credentials were taken for tier %q", h.creds.tier)
	}
	if len(h.runner.rps) != 1 || h.runner.rps[0].Mode() != readpref.PrimaryMode {
		t.Errorf("hello read preference = %v", h.runner.rps)
	}
	if !h.pool.released[0] || h.limiter.held != 0 || h.limiter.name != "orders" {
		t.Errorf("handle released %v, slots held %d for %q", h.pool.released, h.limiter.held, h.limiter.name)
	}
}

// TestMetaMeasuresTheCall: duration_ms is how long the call took, on a
// success and on a failure alike (SPEC.md §6.1). The fake CMDB and node
// take pause for every answer they give a call, so the least the call can
// have taken is known.
func TestMetaMeasuresTheCall(t *testing.T) {
	const pause = 40 * time.Millisecond
	tests := []struct {
		name    string
		arrange func(h *harness)
		// code is the failure expected, or empty for a success.
		code envelope.Code
		// answers is how many of the call's lookups and commands are
		// answered before the call ends.
		answers int
	}{
		{"success", func(h *harness) {
			h.runner.script = []reply{{name: "serverStatus", doc: bson.D{{Key: "host", Value: "x"}}}}
		}, "", 2},
		{"command refused", func(h *harness) {
			h.runner.script = []reply{{name: "serverStatus", err: envelope.Err(envelope.AuthForbidden, "lacks the privilege")}}
		}, envelope.AuthForbidden, 2},
		{"node unreachable", func(h *harness) {
			h.runner.helloErr = envelope.Err(envelope.ConnectionTimeout, "unreachable")
		}, envelope.ConnectionTimeout, 1},
		{"CMDB unavailable", func(h *harness) {
			h.resolver.err = envelope.Err(envelope.CmdbUnavailable, "no cached record")
			h.resolver.pause = pause
		}, envelope.CmdbUnavailable, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			tt.arrange(h)
			h.runner.pause = pause

			var env envelope.Envelope
			if tt.code == "" {
				env = h.expectOK(ToolGetServerStatus, args(nil))
			} else {
				env = h.expectCode(ToolGetServerStatus, args(nil), tt.code)
			}
			if least := time.Duration(tt.answers) * pause; env.Meta.DurationMS < least.Milliseconds() {
				t.Errorf("duration_ms = %d, want at least %d", env.Meta.DurationMS, least.Milliseconds())
			}
		})
	}
}

func parseRFC3339(s string) (time.Time, error) { return time.Parse(time.RFC3339, s) }

// TestDeploymentRoutes covers where a deployment-scoped tool connects for
// each deployment mode, and with which read preference (SPEC.md §2.2,
// step 4, and §3).
func TestDeploymentRoutes(t *testing.T) {
	// What each tool must find on the wire: the existence check where the
	// tool takes a namespace, then the tool's own command.
	scripts := map[string][]reply{
		ToolGetDbStats: {
			{name: "listDatabases", db: "admin", doc: bson.D{{Key: "databases", Value: bson.A{bson.D{{Key: "name", Value: "orders"}}}}}},
			{name: "dbStats", db: "orders"},
		},
		ToolListDatabases: {{name: "listDatabases", db: "admin"}},
		ToolListCollections: {
			{name: "listDatabases", db: "admin", doc: bson.D{{Key: "databases", Value: bson.A{bson.D{{Key: "name", Value: "orders"}}}}}},
			{name: "listCollections", db: "orders"},
		},
		ToolGetIndexStats: {{name: "aggregate", db: "orders"}, {name: "aggregate", db: "orders"}},
		ToolExplainQuery:  {{name: "aggregate", db: "orders"}, {name: "explain", db: "orders"}},
	}
	tests := []struct {
		name     string
		mode     string
		tool     string
		in       map[string]any
		wantURI  func(rec *cmdb.Record) string
		direct   bool
		wantRP   readpref.Mode
		resolved any // the role the envelope must report
	}{
		{"db stats of a sharded cluster", cmdb.ModeSharded, ToolGetDbStats, map[string]any{"db_name": "orders"},
			func(r *cmdb.Record) string { return r.MongosURI }, false, readpref.SecondaryPreferredMode, "MONGOS"},
		{"db stats of a replica set", cmdb.ModeReplicaSet, ToolGetDbStats, map[string]any{"db_name": "orders"},
			func(r *cmdb.Record) string { return r.RSURI }, false, readpref.SecondaryPreferredMode, nil},
		{"db stats of a standalone", cmdb.ModeStandalone, ToolGetDbStats, map[string]any{"db_name": "orders"},
			func(r *cmdb.Record) string { return r.DirectURI }, true, readpref.SecondaryPreferredMode, nil},
		{"db stats with target_primary", cmdb.ModeReplicaSet, ToolGetDbStats, map[string]any{"db_name": "orders", "target_primary": true},
			func(r *cmdb.Record) string { return r.RSURI }, false, readpref.PrimaryMode, nil},
		{"databases of a sharded cluster", cmdb.ModeSharded, ToolListDatabases, nil,
			func(r *cmdb.Record) string { return r.MongosURI }, false, readpref.SecondaryPreferredMode, "MONGOS"},
		{"databases of a replica set", cmdb.ModeReplicaSet, ToolListDatabases, nil,
			func(r *cmdb.Record) string { return r.RSURI }, false, readpref.SecondaryPreferredMode, nil},
		{"collections of a standalone", cmdb.ModeStandalone, ToolListCollections, map[string]any{"db_name": "orders"},
			func(r *cmdb.Record) string { return r.DirectURI }, true, readpref.SecondaryPreferredMode, nil},
		{"collections with target_primary", cmdb.ModeReplicaSet, ToolListCollections, map[string]any{"db_name": "orders", "target_primary": true},
			func(r *cmdb.Record) string { return r.RSURI }, false, readpref.PrimaryMode, nil},
		{"index stats prefer the primary", cmdb.ModeReplicaSet, ToolGetIndexStats, map[string]any{"db_name": "orders", "collection_name": "events"},
			func(r *cmdb.Record) string { return r.RSURI }, false, readpref.PrimaryPreferredMode, nil},
		{"index stats with target_primary", cmdb.ModeReplicaSet, ToolGetIndexStats, map[string]any{"db_name": "orders", "collection_name": "events", "target_primary": true},
			func(r *cmdb.Record) string { return r.RSURI }, false, readpref.PrimaryMode, nil},
		{"queryPlanner explain reads a secondary", cmdb.ModeReplicaSet, ToolExplainQuery, map[string]any{
			"db_name": "orders", "collection_name": "events", "operation_type": "find"},
			func(r *cmdb.Record) string { return r.RSURI }, false, readpref.SecondaryPreferredMode, nil},
		{"executionStats explain reads a secondary strictly", cmdb.ModeReplicaSet, ToolExplainQuery, map[string]any{
			"db_name": "orders", "collection_name": "events", "operation_type": "find", "verbosity": "executionStats"},
			func(r *cmdb.Record) string { return r.RSURI }, false, readpref.SecondaryMode, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			h.resolver.rec.DeploymentMode = tt.mode
			h.runner.script = scripts[tt.tool]
			env := h.expectOK(tt.tool, args(tt.in))

			if len(h.pool.keys) != 1 {
				t.Fatalf("clients opened = %d, want 1", len(h.pool.keys))
			}
			key := h.pool.keys[0]
			if key.URI != tt.wantURI(h.resolver.rec) || key.Direct != tt.direct {
				t.Errorf("pool key = %+v", key)
			}
			for i, rp := range h.runner.rps {
				if rp.Mode() != tt.wantRP {
					t.Errorf("command %d ran with read preference %v, want %v", i, rp.Mode(), tt.wantRP)
				}
			}
			if !equal(env.Meta.ResolvedRole, tt.resolved) {
				t.Errorf("resolved_role = %v, want %v", env.Meta.ResolvedRole, tt.resolved)
			}
		})
	}
}

// TestRecordChangeEvictsClients: a changed CMDB record disconnects the
// clients its old form implied (SPEC.md §3).
func TestRecordChangeEvictsClients(t *testing.T) {
	h := newHarness(t)
	h.pool.keys = []mongox.Key{{URI: "mongodb://old", Direct: true}, {URI: "mongodb://rs-old"}, {URI: "mongodb://other", Direct: true}}
	old := testRecord()
	old.DirectURI, old.RSURI = "mongodb://old", "mongodb://rs-old"
	fresh := testRecord()

	h.deps.OnRecordChange(old, fresh)
	if len(h.pool.evicted) != 2 {
		t.Errorf("evicted %d clients, want the two the old record implied", len(h.pool.evicted))
	}

	// A changed env_tier moves no URI, but the clients were built with the
	// old tier's password. Even if a stale prod request acquires again after
	// eviction, EnvTier in the pool key keeps staging off that client.
	h.pool.evicted = nil
	retiered := *old
	retiered.EnvTier = "staging"
	h.deps.OnRecordChange(old, &retiered)
	if len(h.pool.evicted) != 2 {
		t.Errorf("evicted %d clients after an env_tier change, want the two the record implies", len(h.pool.evicted))
	}
	h.pool.keys = nil
	validOld := testRecord()
	validRetiered := *validOld
	validRetiered.EnvTier = "staging"
	h.resolver.rec = validOld
	h.expectOK(ToolResolveServerTopology, args(nil))
	h.resolver.rec = &validRetiered
	h.expectOK(ToolResolveServerTopology, args(nil))
	if len(h.pool.keys) != 2 || h.pool.keys[0].EnvTier != "prod" || h.pool.keys[1].EnvTier != "staging" {
		t.Errorf("pool keys after env_tier change = %+v, want separate prod and staging keys", h.pool.keys)
	}

	h.pool.evicted = nil
	h.deps.OnRecordChange(old, old)
	if len(h.pool.evicted) != 0 {
		t.Errorf("an unchanged record evicted %d clients", len(h.pool.evicted))
	}
}

// TestAuditTrail: every call is audited, blocked and invalid ones included,
// with the input exactly as validated (SPEC.md §6.3).
func TestAuditTrail(t *testing.T) {
	tests := []struct {
		name       string
		tool       string
		in         map[string]any
		arrange    func(h *harness)
		wantStatus string
		wantCode   string
		wantAlert  string
	}{
		{"ok", ToolGetServerStatus, args(map[string]any{"alert_id": "INC-7"}), func(h *harness) {
			h.runner.script = []reply{{name: "serverStatus", doc: bson.D{{Key: "host", Value: "x"}, {Key: "version", Value: "8.0.40"}}}}
		}, "ok", "", "INC-7"},
		{"blocked", ToolExplainQuery, args(map[string]any{
			"db_name": "orders", "collection_name": "events", "operation_type": "aggregate",
			"pipeline": []any{map[string]any{"$out": "x"}},
		}), func(*harness) {}, "blocked", "GUARDRAIL_BLOCKED", ""},
		{"invalid", ToolGetServerStatus, args(map[string]any{"nope": 1}), func(*harness) {}, "error", "INVALID_ARGUMENT", ""},
		{"not applicable", ToolGetReplsetStatus, args(nil), func(h *harness) {
			h.resolver.rec.NodeType = cmdb.NodeArbiter
		}, "error", "TOOL_NOT_APPLICABLE", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			tt.arrange(h)
			env, _ := h.call(tt.tool, tt.in)

			if len(h.audit.records) != 1 {
				t.Fatalf("audit rows = %d, want 1", len(h.audit.records))
			}
			row := h.audit.records[0]
			if row.InvocationID != env.Meta.InvocationID {
				t.Errorf("audit invocation_id %q, envelope %q", row.InvocationID, env.Meta.InvocationID)
			}
			if row.ToolName != tt.tool || row.ServerName != "mongo-a" || row.AlertID != tt.wantAlert {
				t.Errorf("audit row = %+v", row)
			}
			if row.Status != tt.wantStatus || row.ErrorCode != tt.wantCode {
				t.Errorf("audit status/code = %s/%s, want %s/%s", row.Status, row.ErrorCode, tt.wantStatus, tt.wantCode)
			}
			if row.DurationMS < 0 || row.ExecutedAt.IsZero() {
				t.Errorf("audit row = %+v", row)
			}
			// params_json is the input as the caller sent it.
			var params map[string]any
			if err := json.Unmarshal([]byte(row.ParamsJSON), &params); err != nil {
				t.Fatalf("params_json %q: %v", row.ParamsJSON, err)
			}
			if len(params) != len(tt.in) || params["server_name"] != "mongo-a" {
				t.Errorf("params_json = %s", row.ParamsJSON)
			}
		})
	}
}

// TestLogLineCarriesNoPayload: the structured log line identifies a call and
// never carries what was asked of the tool (SPEC.md §7.3).
func TestLogLineCarriesNoPayload(t *testing.T) {
	var logs bytes.Buffer
	h := newHarness(t)
	h.deps.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	const marker = "do-not-log-9f3a31"
	h.runner.script = []reply{
		{name: "aggregate", db: "orders"},
		{name: "explain", db: "orders", doc: bson.D{{Key: "ok", Value: 1}}},
	}
	env, _ := h.call(ToolExplainQuery, args(map[string]any{
		"db_name": "orders", "collection_name": "events", "operation_type": "find",
		"filter": map[string]any{"customer": marker},
	}))

	line := logs.String()
	for _, key := range []string{"invocation_id=" + env.Meta.InvocationID, "tool_name=explain_query", "error_code=", "duration_ms=", "status="} {
		if !strings.Contains(line, key) {
			t.Errorf("log line lacks %q: %s", key, line)
		}
	}
	for _, secret := range []string{marker, "collection_name", "orders.events"} {
		if strings.Contains(line, secret) {
			t.Errorf("log line carries tool payload %q: %s", secret, line)
		}
	}
}

// TestPayloadCap: an oversized reply is cut down to MAX_PAYLOAD_BYTES and
// says what it dropped (SPEC.md §4.2).
func TestPayloadCap(t *testing.T) {
	h := newHarness(t)
	h.deps.MaxPayloadBytes = 3000
	var ops []any
	for i := range 25 {
		ops = append(ops, bson.D{{Key: "opid", Value: i}, {Key: "ns", Value: strings.Repeat("orders.eventsxxxxxxxx", 4)}, {Key: "secs_running", Value: 10}})
	}
	h.runner.script = []reply{{name: "aggregate", docs: ops}}
	env := h.expectOK(ToolGetCurrentOp, args(nil))

	if !env.Meta.Truncated {
		t.Fatalf("a reply past the cap must be marked truncated: %s", show(env.Data))
	}
	if len(env.Meta.Omitted) == 0 || len(env.Warnings) == 0 {
		t.Errorf("truncation is recorded in meta.omitted and a warning: %+v %v", env.Meta, env.Warnings)
	}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) > h.deps.MaxPayloadBytes {
		t.Errorf("envelope is %d bytes, cap is %d", len(raw), h.deps.MaxPayloadBytes)
	}
	if n := len(h.arrayOf(env, "ops")); n == 0 || n == 25 {
		t.Errorf("the longest array gives way first: %d of 25 ops kept", n)
	}
}
