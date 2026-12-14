package tools

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sriharip316/mongodb-ops-mcp/internal/bsonjson"
	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/guard"
	"github.com/sriharip316/mongodb-ops-mcp/internal/mongox"
)

// The operations explain_query can explain.
const (
	opFind      = "find"
	opAggregate = "aggregate"
)

// Default input values of explain_query (SPEC.md §5.5).
const (
	defaultExplainMaxTimeMS = 2000
	defaultExplainVerbosity = guard.VerbosityQueryPlanner
)

// Bounds on walking a plan tree. Plans are shallow; the bounds only keep a
// reply with an unexpected shape from running without limit.
const (
	maxPlanDepth  = 64
	maxPlanStages = 512
)

type explainInput struct {
	base
	DBName               string          `json:"db_name" jsonschema:"Database name."`
	CollectionName       string          `json:"collection_name" jsonschema:"Collection name, without the database."`
	OperationType        string          `json:"operation_type" jsonschema:"find or aggregate. The server builds the command from these inputs; a command document is never accepted."`
	Filter               json.RawMessage `json:"filter,omitempty" jsonschema:"find only: the query filter, as a document."`
	Sort                 json.RawMessage `json:"sort,omitempty" jsonschema:"find only: the sort specification, as a document such as {\"created\": -1}."`
	Projection           json.RawMessage `json:"projection,omitempty" jsonschema:"find only: the projection, as a document."`
	Limit                int64           `json:"limit,omitempty" jsonschema:"find only: the maximum number of documents the query may return."`
	Skip                 int64           `json:"skip,omitempty" jsonschema:"find only: the number of documents the query skips."`
	Hint                 json.RawMessage `json:"hint,omitempty" jsonschema:"find only: the index to use, as its name or its key document."`
	Pipeline             json.RawMessage `json:"pipeline,omitempty" jsonschema:"aggregate only: the pipeline, as an array of stage documents. Every stage must be on the server's allowlist; $where, $function and $accumulator are rejected."`
	TargetPrimary        bool            `json:"target_primary,omitempty" jsonschema:"Plan or execute on the primary instead of a secondary."`
	Verbosity            string          `json:"verbosity,omitempty" jsonschema:"queryPlanner (default) only plans the query. executionStats and allPlansExecution also run it: on a secondary, or on a primary with target_primary."`
	MaxTimeMS            int             `json:"max_time_ms,omitempty" jsonschema:"Time limit for the explain command itself. Default: 2000."`
	ConfirmProdExecution bool            `json:"confirm_prod_execution,omitempty" jsonschema:"Approves running the query (executionStats, allPlansExecution) on a prod primary or on a standalone deployment. Set it only when the orchestrator approved the execution."`

	// The documents below are the typed input decoded with its key order
	// kept, which a sort specification and an index hint depend on.
	filter     bson.D
	sort       bson.D
	projection bson.D
	hint       any // a document or an index name
	pipeline   bson.A
}

func addExplainQuery(s *mcp.Server, d *Deps) error {
	return add(s, d, toolSpec{
		name:        ToolExplainQuery,
		title:       "Explain query",
		dropOrder:   []string{"raw_explain"},
		description: "Explains a find or an aggregate on one collection of the deployment that server_name belongs to, and normalizes the reply into a per-shard stage list, rejected plan count and execution statistics with explain_version (1 is the classic engine, 2 the slot-based one; through mongos the shards' engines, comma-separated when they differ), plus a size-capped raw explain. queryPlanner (default) does not run the query. executionStats and allPlansExecution run it on a secondary, or on a primary with target_primary; on prod a primary also needs confirm_prod_execution, and a standalone deployment always does. Server-side JavaScript is rejected. Read-only.",
		constrain: func(s *jsonschema.Schema) {
			setEnum(s, "operation_type", opFind, opAggregate)
			for _, name := range []string{"filter", "sort", "projection"} {
				setDocument(s, name)
			}
			setObjectArray(s, "pipeline")
			// A hint is an index name or a key document.
			hint := property(s, "hint")
			*hint = jsonschema.Schema{Types: []string{"object", "string"}, Description: hint.Description}
			setInt(s, "limit", 0, 0)
			setInt(s, "skip", 0, 0)
			setEnum(s, "verbosity", guard.VerbosityQueryPlanner, guard.VerbosityExecutionStats, guard.VerbosityAllPlansExecution)
			setInt(s, "max_time_ms", 1, int64(d.ExplainMaxTimeMS))
		},
	}, func(in *explainInput, args json.RawMessage) callSpec { return explainChecks(d, in, args) }, explainQuery)
}

// explainChecks validates the whole input before anything is resolved, and
// once the record is known runs the explain gate: neither a bad input nor a
// refused execution costs a MongoDB connection.
//
// The documents are read from args, the arguments as the caller sent them.
// The validated input has its document keys in alphabetical order, and the
// order is what a sort specification and an index hint mean.
func explainChecks(d *Deps, in *explainInput, args json.RawMessage) callSpec {
	return callSpec{
		check: func() error { return in.validate(d, args) },
		prepare: func(c *call) error {
			decision, err := guard.ExplainGate(guard.ExplainRequest{
				Tier:          c.rec.EnvTier,
				Mode:          c.rec.DeploymentMode,
				Verbosity:     in.verbosity(),
				MaxTimeMS:     in.maxTimeMS(),
				TargetPrimary: in.TargetPrimary,
				Confirmed:     in.ConfirmProdExecution,
			}, guard.ExplainLimits{
				MaxTimeMS:     d.ExplainMaxTimeMS,
				ProdMaxTimeMS: d.ExplainProdMaxTime,
			})
			if err != nil {
				return err
			}
			// The gate decides for every command of the call: the existence
			// check reads the same node the explain will run on.
			c.rp, c.maxTimeMS = decision.ReadPreference, decision.MaxTimeMS
			return nil
		},
	}
}

// validate checks the input (SPEC.md §4.2, Input Validation). The names
// and the operation type come from the validated input, which cannot be
// mistyped; the documents come from args, in their original key order.
func (in *explainInput) validate(d *Deps, args json.RawMessage) error {
	if err := guard.ValidateDBName(in.DBName); err != nil {
		return err
	}
	if err := guard.ValidateCollectionName(in.CollectionName); err != nil {
		return err
	}
	doc, err := bsonjson.DecodeOrdered(args)
	if err != nil {
		return envelope.Err(envelope.InvalidArgument, "arguments are not valid JSON: %v", err)
	}
	sent, _ := doc.(bson.D)
	field := func(name string) (any, bool) { return bsonjson.Get(sent, name) }

	var documents []any
	switch in.OperationType {
	case opFind:
		if _, set := field("pipeline"); set {
			return envelope.Err(envelope.InvalidArgument,
				"operation_type %s takes a filter; pipeline is for %s", opFind, opAggregate)
		}
		for _, item := range []struct {
			name   string
			target *bson.D
		}{{"filter", &in.filter}, {"sort", &in.sort}, {"projection", &in.projection}} {
			v, set := field(item.name)
			if !set {
				continue
			}
			value, ok := v.(bson.D)
			if !ok {
				return envelope.Err(envelope.InvalidArgument, "%s must be a document", item.name)
			}
			*item.target = value
			documents = append(documents, value)
		}
		if v, set := field("hint"); set {
			switch v.(type) {
			case bson.D, string:
				in.hint = v
			default:
				return envelope.Err(envelope.InvalidArgument, "hint must be an index name or a key document")
			}
			documents = append(documents, v)
		}
	case opAggregate:
		// Fields of the other operation are refused rather than ignored:
		// silently dropping one would run a different query than asked.
		for _, name := range []string{"filter", "sort", "projection", "hint"} {
			if _, set := field(name); set {
				return envelope.Err(envelope.InvalidArgument,
					"operation_type %s takes a pipeline; %s is for %s", opAggregate, name, opFind)
			}
		}
		if in.Limit != 0 || in.Skip != 0 {
			return envelope.Err(envelope.InvalidArgument,
				"operation_type %s takes a pipeline; limit and skip are for %s", opAggregate, opFind)
		}
		v, _ := field("pipeline")
		pipeline, ok := v.(bson.A)
		if !ok {
			return envelope.Err(envelope.InvalidArgument,
				"operation_type %s needs a pipeline, as an array of stage documents", opAggregate)
		}
		in.pipeline = pipeline
		size, err := bsonjson.Size(pipeline)
		if err != nil {
			return envelope.Wrap(err, envelope.InternalError, "cannot measure the pipeline")
		}
		if err := guard.CheckPipeline(pipeline, d.MaxPipelineStages, size, d.MaxPipelineBytes); err != nil {
			return err
		}
		documents = []any{pipeline}
	default:
		return envelope.Err(envelope.InvalidArgument,
			"operation_type %q is not one of %s, %s", in.OperationType, opFind, opAggregate)
	}

	// Every expression position, $expr in a find filter included.
	for _, doc := range documents {
		if err := guard.RejectJavaScript(doc); err != nil {
			return err
		}
	}
	return nil
}

func (in *explainInput) verbosity() string {
	if in.Verbosity == "" {
		return defaultExplainVerbosity
	}
	return in.Verbosity
}

func (in *explainInput) maxTimeMS() int {
	if in.MaxTimeMS == 0 {
		return defaultExplainMaxTimeMS
	}
	return in.MaxTimeMS
}

// command builds the operation that is explained. The caller never supplies
// a command document.
func (in *explainInput) command() bson.D {
	if in.OperationType == opAggregate {
		return mongox.AggregateCmd(in.CollectionName, in.pipeline)
	}
	cmd := mongox.FindCmd{
		Coll:       in.CollectionName,
		Filter:     in.filter,
		Sort:       in.sort,
		Projection: in.projection,
		Limit:      int32(min(in.Limit, math.MaxInt32)),
	}.Cmd()
	if in.Skip > 0 {
		cmd = append(cmd, bson.E{Key: "skip", Value: int32(min(in.Skip, math.MaxInt32))})
	}
	if in.hint != nil {
		cmd = append(cmd, bson.E{Key: "hint", Value: in.hint})
	}
	return cmd
}

func explainQuery(c *call, in *explainInput) error {
	// explain answers with a plan for a collection that does not exist, so
	// existence is established first.
	exists, err := c.namespaceExists(in.DBName, in.CollectionName)
	if err != nil {
		return err
	}
	if !exists {
		c.warn("%s.%s does not exist on this deployment: there is no plan to explain", in.DBName, in.CollectionName)
		c.data = map[string]any{"namespace": in.DBName + "." + in.CollectionName, "exists": false}
		return nil
	}

	// The limit governs the explain command itself: a limit on the inner
	// find or aggregate is ignored on 7.0 and 8.0.
	doc, err := c.runDoc(in.DBName, bson.D{
		{Key: "explain", Value: in.command()},
		{Key: "verbosity", Value: in.verbosity()},
	})
	if err != nil {
		return err
	}
	data, warnings, err := shapeExplain(doc, c.d.MaxRawExplainBytes)
	if err != nil {
		return err
	}
	c.data, c.warnings = data, append(c.warnings, warnings...)
	return nil
}

// planPart is one shard's share of an explain reply: its winning plan, how
// many plans it rejected, and its statistics when the query ran.
type planPart struct {
	shard, host string
	plan        map[string]any
	rejected    int
	stats       map[string]any
	// version is the engine this part's plan ran on, as the shard reported
	// it: a reply from mongos carries no version of its own.
	version string
}

// shapeExplain normalizes an explain reply into the tool's data block,
// reports a run that did not complete as COMMAND_TIMEOUT, and returns the
// warnings that explain what was cut. maxRaw caps raw_explain in bytes.
func shapeExplain(doc map[string]any, maxRaw int) (data map[string]any, warnings []string, err error) {
	parts, located := explainParts(doc)

	// A run that hit its time limit is not a result: the reply is ok with
	// nReturned 0, direct and through mongos alike.
	merged := bsonjson.Sub(doc, "executionStats")
	if executionFailed(merged) || slices.ContainsFunc(parts, func(p planPart) bool { return executionFailed(p.stats) }) {
		return nil, nil, explainTimedOut()
	}

	winning := make([]any, 0, len(parts))
	rejected := 0
	for _, p := range parts {
		entry := map[string]any{"stages": list(planStages(p.plan))}
		if p.shard != "" {
			entry["shard"] = p.shard
		}
		if p.host != "" {
			entry["host"] = p.host
		}
		winning = append(winning, entry)
		rejected += p.rejected
	}

	version := explainVersion(doc, parts)
	data = map[string]any{
		"explain_version":      version,
		"winning_plan":         winning,
		"rejected_plans_count": rejected,
	}
	if stats := executionStats(merged, parts); stats != nil {
		data["execution_stats"] = stats
	}
	if !located {
		warnings = append(warnings, "the explain reply has a shape this server does not recognize; winning_plan is empty, see raw_explain")
	}

	trimExplain(doc, true)
	raw, err := jsonText(doc)
	if err != nil {
		return nil, nil, envelope.Wrap(err, envelope.InternalError, "cannot encode the explain reply")
	}
	if cut := cutBytes(raw, maxRaw); cut != raw {
		raw = cut
		warnings = append(warnings, fmt.Sprintf(
			"raw_explain was cut to %d bytes and ends mid-document; winning_plan and execution_stats are complete", maxRaw))
	}
	data["raw_explain"] = raw
	return data, warnings, nil
}

func explainTimedOut() error {
	return envelope.Err(envelope.CommandTimeout,
		"the explain did not finish within max_time_ms (executionSuccess is false): nReturned 0 is not a result; narrow the query or use queryPlanner")
}

// explainParts locates the plans in an explain reply. The reply has a
// different shape for every operation, route and query engine
// (SPEC.md §5.5):
//
//	find, direct or via mongos   queryPlanner.winningPlan, or its shards[]
//	aggregate, slot-based        queryPlanner.winningPlan, or shards.<shard>.queryPlanner.winningPlan
//	aggregate, classic           stages[0].$cursor.queryPlanner.winningPlan, or shards.<shard>.stages[0].$cursor...
//
// located is false when the reply holds none of them.
func explainParts(doc map[string]any) (parts []planPart, located bool) {
	if qp := bsonjson.Sub(doc, "queryPlanner"); qp != nil {
		plan := bsonjson.Sub(qp, "winningPlan")
		if shards, ok := plan["shards"].([]any); ok {
			// find through mongos: one plan per shard under the merge stage,
			// and one statistics document per shard under executionStats.
			merged := bsonjson.Sub(bsonjson.Sub(doc, "executionStats"), "executionStages")
			for _, item := range shards {
				s, _ := item.(map[string]any)
				if s == nil {
					continue
				}
				name := bsonjson.Str(s, "shardName")
				parts = append(parts, planPart{
					shard:    name,
					host:     bsonjson.Str(s, "connectionString"),
					plan:     bsonjson.Sub(s, "winningPlan"),
					rejected: arrayLen(s, "rejectedPlans"),
					stats:    shardEntry(bsonjson.Arr(merged, "shards"), name),
					version:  bsonjson.Str(s, "explainVersion"),
				})
			}
			return parts, len(parts) > 0
		}
		return []planPart{{
			plan:     plan,
			rejected: arrayLen(qp, "rejectedPlans"),
			stats:    bsonjson.Sub(doc, "executionStats"),
		}}, plan != nil
	}

	if stages, ok := doc["stages"].([]any); ok {
		// aggregate on the classic engine: the cursor is the first stage.
		if cursor := stageCursor(stages); cursor != nil {
			return []planPart{cursorPart(cursor)}, true
		}
	}

	// aggregate through mongos: one document per shard, in either shape.
	shards := bsonjson.Sub(doc, "shards")
	for _, name := range slices.Sorted(maps.Keys(shards)) {
		if part, ok := shardPart(name, shards[name]); ok {
			parts = append(parts, part)
		}
	}
	return parts, len(parts) > 0
}

// shardPart reads one shard's document of an aggregate explain that went
// through mongos.
func shardPart(name string, v any) (planPart, bool) {
	sd, _ := v.(map[string]any)
	if sd == nil {
		return planPart{}, false
	}
	version := bsonjson.Str(sd, "explainVersion")
	if qp := bsonjson.Sub(sd, "queryPlanner"); qp != nil {
		return planPart{
			shard:    name,
			plan:     bsonjson.Sub(qp, "winningPlan"),
			rejected: arrayLen(qp, "rejectedPlans"),
			stats:    bsonjson.Sub(sd, "executionStats"),
			version:  version,
		}, true
	}
	if stages, ok := sd["stages"].([]any); ok {
		if cursor := stageCursor(stages); cursor != nil {
			part := cursorPart(cursor)
			part.shard, part.version = name, version
			return part, true
		}
	}
	return planPart{}, false
}

// explainVersion names the engine the explained query ran on. A reply from
// mongos carries no version of its own: there the engines are the shards',
// listed once each and comma-separated when they differ, as "1,2" does for
// a cluster mid-upgrade. A reply that names none anywhere ran on the classic
// engine, as every plan did before the slot-based engine existed.
func explainVersion(doc map[string]any, parts []planPart) string {
	if v, _ := doc["explainVersion"].(string); v != "" {
		return v
	}
	var versions []string
	for _, p := range parts {
		if p.version != "" && !slices.Contains(versions, p.version) {
			versions = append(versions, p.version)
		}
	}
	if len(versions) == 0 {
		return "1"
	}
	return strings.Join(versions, ",")
}

// stageCursor returns the $cursor stage that heads a classic aggregate
// explain: the query the pipeline's first stages were pushed down into.
func stageCursor(stages []any) map[string]any {
	if len(stages) == 0 {
		return nil
	}
	first, _ := stages[0].(map[string]any)
	return bsonjson.Sub(first, "$cursor")
}

func cursorPart(cursor map[string]any) planPart {
	qp := bsonjson.Sub(cursor, "queryPlanner")
	return planPart{
		plan:     bsonjson.Sub(qp, "winningPlan"),
		rejected: arrayLen(qp, "rejectedPlans"),
		stats:    bsonjson.Sub(cursor, "executionStats"),
	}
}

// planLinks are the fields through which a plan node points at its inputs.
var planLinks = []string{"inputStage", "inputStages", "thenStage", "elseStage"}

// planStages flattens a plan tree into a list of its stages, root first.
// Each stage keeps its own fields under the names MongoDB uses; depth says
// how far below the root it sits, which is all it takes to rebuild the tree.
//
// The walker follows inputStage, inputStages[], thenStage and elseStage. The
// slot-based engine's queryPlan wrapper is unwrapped and its slotBasedPlan
// is dropped: the engine's slot graph is not a stage tree.
func planStages(root map[string]any) []any {
	out := []any{}
	if root == nil {
		return out
	}
	var visit func(node any, depth int)
	visit = func(node any, depth int) {
		if depth > maxPlanDepth || len(out) >= maxPlanStages {
			return
		}
		m, ok := node.(map[string]any)
		if !ok {
			return
		}
		if inner, ok := m["queryPlan"].(map[string]any); ok {
			m = inner
		}
		stage := map[string]any{"depth": depth}
		for key, v := range m {
			if slices.Contains(planLinks, key) || key == "queryPlan" || key == "slotBasedPlan" || key == "serverInfo" {
				continue
			}
			stage[key] = v
		}
		out = append(out, stage)
		if children, ok := m["inputStages"].([]any); ok {
			for _, child := range children {
				visit(child, depth+1)
			}
			return
		}
		for _, link := range []string{"inputStage", "thenStage", "elseStage"} {
			if v, ok := m[link]; ok {
				visit(v, depth+1)
			}
		}
	}
	visit(root, 0)
	return out
}

// The statistics fields the tool reports, under MongoDB's names.
var statFields = []string{"nReturned", "executionTimeMillis", "totalKeysExamined", "totalDocsExamined"}

// statDoc is the part of a statistics document that carries the totals: the
// document itself, or on the classic engine its executionStages.
func statDoc(stats map[string]any) map[string]any {
	if _, ok := stats["nReturned"]; ok {
		return stats
	}
	return bsonjson.Sub(stats, "executionStages")
}

// executionStats totals the run of the query, and lists the figures per
// shard when the reply says which shard answered.
//
// The totals are the reply's own where it carries them: every find, and a
// direct aggregate on the slot-based engine. An aggregate through mongos
// carries one statistics document per shard and nothing merged, so those are
// summed. executionTimeMillis is not summed across shards, which run in
// parallel: it is reported per shard only.
//
// docs_to_returned_ratio is documents examined per document returned; it is
// null when nothing was returned. On the classic engine nReturned counts the
// documents the cursor fed into a pipeline, not its result, which is why
// explain_version travels with it.
func executionStats(merged map[string]any, parts []planPart) map[string]any {
	totals := map[string]any{}
	switch {
	case executed(merged):
		pick(totals, statDoc(merged), statFields...)
	case len(parts) == 1 && executed(parts[0].stats):
		pick(totals, statDoc(parts[0].stats), statFields...)
	case anyExecuted(parts):
		sums := map[string]float64{}
		for _, p := range parts {
			for _, f := range []string{"nReturned", "totalKeysExamined", "totalDocsExamined"} {
				sums[f] += number(statDoc(p.stats)[f])
			}
		}
		for f, sum := range sums {
			totals[f] = whole(sum)
		}
	default:
		return nil
	}
	if n := number(totals["nReturned"]); n > 0 {
		totals["docs_to_returned_ratio"] = math.Round(number(totals["totalDocsExamined"])/n*100) / 100
	} else {
		totals["docs_to_returned_ratio"] = nil
	}

	perShard := make([]any, 0, len(parts))
	for _, p := range parts {
		if p.shard == "" || !executed(p.stats) {
			continue
		}
		entry, stats := map[string]any{"shard": p.shard}, statDoc(p.stats)
		pick(entry, stats, "executionSuccess")
		pick(entry, stats, statFields...)
		perShard = append(perShard, entry)
	}
	if len(perShard) > 0 {
		slices.SortFunc(perShard, func(a, b any) int {
			return cmp.Compare(bsonjson.Str(a.(map[string]any), "shard"), bsonjson.Str(b.(map[string]any), "shard"))
		})
		totals["shards"] = perShard
	}
	return totals
}

// executed reports whether a statistics document belongs to a query that
// ran.
func executed(stats map[string]any) bool {
	if stats == nil {
		return false
	}
	_, ok := statDoc(stats)["nReturned"]
	return ok
}

func anyExecuted(parts []planPart) bool {
	return slices.ContainsFunc(parts, func(p planPart) bool { return executed(p.stats) })
}

// executionFailed reports whether a statistics document says the query did
// not run to the end. A timed-out explain is ok with executionSuccess
// false, and through mongos the verdict sits on each shard's entry.
func executionFailed(stats map[string]any) bool {
	if stats == nil {
		return false
	}
	if success, ok := stats["executionSuccess"]; ok && success == false {
		return true
	}
	stages := bsonjson.Sub(stats, "executionStages")
	if success, ok := stages["executionSuccess"]; ok && success == false {
		return true
	}
	for _, item := range bsonjson.Arr(stages, "shards") {
		if m, _ := item.(map[string]any); m != nil {
			if success, ok := m["executionSuccess"]; ok && success == false {
				return true
			}
		}
	}
	return false
}

// shardEntry finds a shard's entry in a list that carries shardName.
func shardEntry(entries []any, shard string) map[string]any {
	for _, item := range entries {
		if m, _ := item.(map[string]any); m != nil && bsonjson.Str(m, "shardName") == shard {
			return m
		}
	}
	return nil
}

// arrayLen is the length of an array field, or 0 when it is absent.
func arrayLen(m map[string]any, key string) int {
	n, _ := m[key].([]any)
	return len(n)
}

// trimExplain removes, at every depth, what raw_explain omits:
// serverInfo and serverParameters, which are large and the same on every
// call; slotBasedPlan, the slot-based engine's internal plan; and, at the
// top level, the echo of the command.
func trimExplain(v any, top bool) {
	switch x := v.(type) {
	case map[string]any:
		for _, key := range []string{"serverInfo", "serverParameters", "slotBasedPlan"} {
			delete(x, key)
		}
		if top {
			delete(x, "command")
		}
		for _, sub := range x {
			trimExplain(sub, false)
		}
	case []any:
		for _, sub := range x {
			trimExplain(sub, false)
		}
	}
}
