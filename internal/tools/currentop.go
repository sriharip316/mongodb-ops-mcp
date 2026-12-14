package tools

import (
	"encoding/json"
	"strings"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sriharip316/mongodb-ops-mcp/internal/bsonjson"
	"github.com/sriharip316/mongodb-ops-mcp/internal/cmdb"
	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/mongox"
)

// currentOpFields are the fields of a $currentOp document the tool returns
// (SPEC.md §5.5). The full document is about 1.7 KB and includes every
// user's command, so it is never returned.
var currentOpFields = []string{"opid", "secs_running", "op", "ns", "waitingForLock", "planSummary", "client", "appName", "shard"}

type currentOpInput struct {
	base
	MinSecsRunning  *int  `json:"min_secs_running,omitempty" jsonschema:"Return only operations that have run for at least this many seconds. Default: 5."`
	ActiveOnly      *bool `json:"active_only,omitempty" jsonschema:"Return only active operations. Default: true."`
	WaitingForLock  *bool `json:"waiting_for_lock,omitempty" jsonschema:"Return only operations that are (true) or are not (false) waiting for a lock."`
	Limit           int   `json:"limit,omitempty" jsonschema:"Most operations to return, longest-running first. Default: 25."`
	MongosLocalOnly bool  `json:"mongos_local_only,omitempty" jsonschema:"Against a mongos, report the mongos' own operations instead of the shards'. Default: false."`
}

func addGetCurrentOp(s *mcp.Server, d *Deps) error {
	return add(s, d, toolSpec{
		name:        ToolGetCurrentOp,
		title:       "Get current operations",
		description: "Lists the longest-running operations on the exact node named by server_name ($currentOp on admin), longest first: opid, seconds running, operation, namespace, a command summary without the command's arguments, lock waits, plan summary, client and application name. Against a mongos it reports the shards' operations unless mongos_local_only is set. Read-only. Not served by arbiters.",
		nodeScoped:  true,
		constrain: func(s *jsonschema.Schema) {
			setInt(s, "limit", 1, int64(d.MaxCurrentOpLimit))
			setInt(s, "min_secs_running", 0, 0)
			setBoolean(s, "active_only")
			setBoolean(s, "waiting_for_lock")
		},
	}, currentOpChecks, currentOp)
}

func currentOpChecks(in *currentOpInput, _ json.RawMessage) callSpec {
	return callSpec{
		prepare: func(c *call) error {
			// localOps is a mongos-only field of $currentOp: a mongod
			// rejects the command rather than ignoring it.
			if in.MongosLocalOnly && c.rec.NodeType != cmdb.NodeMongos {
				return envelope.Err(envelope.InvalidArgument,
					"mongos_local_only applies to a mongos only; %s is a %s", c.rec.FQDN, c.rec.NodeType)
			}
			return nil
		},
	}
}

func currentOp(c *call, in *currentOpInput) error {
	pipeline, limit := currentOpPipeline(in, c.d.MaxCurrentOpLimit)
	var ops []any
	err := c.eachRaw("admin", mongox.AggregateCmd("1", pipeline), func(raw bson.Raw) error {
		ops = append(ops, shapeCurrentOp(raw))
		return nil
	})
	if err != nil {
		return err
	}

	filters := map[string]any{
		"min_secs_running": in.minSecsRunning(),
		"active_only":      in.ActiveOnly == nil || *in.ActiveOnly,
	}
	if in.WaitingForLock != nil {
		filters["waiting_for_lock"] = *in.WaitingForLock
	}
	c.data = map[string]any{
		"limit":   limit,
		"filters": filters,
		"ops":     list(ops),
	}
	return nil
}

func (in *currentOpInput) minSecsRunning() int {
	if in.MinSecsRunning == nil {
		return defaultMinSecsRunning
	}
	return *in.MinSecsRunning
}

// defaultMinSecsRunning is the default of min_secs_running (SPEC.md §5.5).
const defaultMinSecsRunning = 5

// defaultCurrentOpLimit is the default of limit (SPEC.md §5.5).
const defaultCurrentOpLimit = 25

// currentOpPipeline builds the aggregation behind get_current_op.
//
// $currentOp must be the first stage, and three of its switches default the
// wrong way: allUsers to false, idleSessions to true, and idleCursors to
// true, so all of them are set explicitly. The filters run in a $match
// before $sort and $limit, so the limit applies to what passed them.
func currentOpPipeline(in *currentOpInput, maxLimit int) (bson.A, int) {
	spec := bson.D{
		{Key: "allUsers", Value: true},
		{Key: "idleConnections", Value: false},
		{Key: "idleCursors", Value: false},
		{Key: "idleSessions", Value: false},
	}
	if in.MongosLocalOnly {
		spec = append(spec, bson.E{Key: "localOps", Value: true})
	}
	pipeline := bson.A{bson.D{{Key: "$currentOp", Value: spec}}}

	match := bson.D{
		{Key: "secs_running", Value: bson.D{{Key: "$gte", Value: int32(in.minSecsRunning())}}},
	}
	if in.ActiveOnly == nil || *in.ActiveOnly {
		match = append(match, bson.E{Key: "active", Value: true})
	}
	if in.WaitingForLock != nil {
		match = append(match, bson.E{Key: "waitingForLock", Value: *in.WaitingForLock})
	}
	pipeline = append(pipeline, bson.D{{Key: "$match", Value: match}})

	limit := in.Limit
	if limit == 0 {
		limit = defaultCurrentOpLimit
	}
	limit = min(limit, maxLimit)
	pipeline = append(pipeline,
		bson.D{{Key: "$sort", Value: bson.D{{Key: "secs_running", Value: -1}}}},
		bson.D{{Key: "$limit", Value: int32(limit)}},
		bson.D{{Key: "$project", Value: currentOpProjection()}},
	)
	return pipeline, limit
}

// currentOpProjection narrows the documents on the server, so only the
// fields that are returned travel, plus command: its first key names the
// command and is all the summary keeps.
func currentOpProjection() bson.D {
	project := bson.D{{Key: "_id", Value: 0}, {Key: "command", Value: 1}}
	for _, f := range currentOpFields {
		project = append(project, bson.E{Key: f, Value: 1})
	}
	return project
}

// shapeCurrentOp keeps the listed fields of one operation. command_summary
// is the command's name and namespace: the command document itself holds
// the query text and its literal values.
func shapeCurrentOp(raw bson.Raw) map[string]any {
	doc, err := docOf(raw)
	if err != nil {
		doc = map[string]any{}
	}
	out := map[string]any{}
	pick(out, doc, currentOpFields...)
	if summary, ok := commandSummary(raw, bsonjson.Str(doc, "ns")); ok {
		out["command_summary"] = summary
	}
	return out
}

// commandSummary names the command of an operation as "name namespace".
// A command's namespace is reported as "<db>.$cmd"; the summary names the
// database.
func commandSummary(raw bson.Raw, ns string) (string, bool) {
	cmd, err := raw.LookupErr("command")
	if err != nil || cmd.Type != bson.TypeEmbeddedDocument {
		return "", false
	}
	// A command document is ordered, and its first key is its name.
	elems, err := cmd.Document().Elements()
	if err != nil || len(elems) == 0 {
		return "", false
	}
	name := elems[0].Key()
	if ns == "" {
		return name, true
	}
	return name + " " + strings.TrimSuffix(ns, ".$cmd"), true
}
