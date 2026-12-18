// Package tools implements the fourteen MCP tools of SPEC.md §5 on one shared
// pipeline: validate the input, resolve the server through the CMDB, check
// that the node can serve the tool, take a concurrency slot, run hello, run
// the command, shape the reply, and fit the envelope to the payload cap.
//
// Tool-defined keys are snake_case. Values passed through from the server
// keep the names MongoDB uses (avgObjSize, stage, keyPattern), because those
// are the names an agent finds in the documentation.
package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"
	"unicode/utf8"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/sriharip316/mongodb-ops-mcp/internal/audit"
	"github.com/sriharip316/mongodb-ops-mcp/internal/cmdb"
	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/metrics"
	"github.com/sriharip316/mongodb-ops-mcp/internal/mongox"
)

// The parts of the server the tools depend on, as interfaces so the tools
// can be exercised without a CMDB or a MongoDB.
type (
	resolver interface {
		Resolve(ctx context.Context, serverName string) (*cmdb.Record, error)
	}
	limiter interface {
		Acquire(deployment string) (release func(), err error)
	}
	credentialSource interface {
		For(tier string) (mongox.Credential, uint64, error)
	}
	auditSink interface {
		Enqueue(rec audit.Record)
	}
	// ClientHandle is one pooled client held by a call.
	ClientHandle interface {
		Client() *mongo.Client
		Release()
	}
	clientPool interface {
		Acquire(key mongox.Key, build func() (*options.ClientOptions, error)) (ClientHandle, error)
		EvictMatching(match func(mongox.Key) bool)
		Len() int
	}
)

// generationKeeper is implemented by a client pool that drops the clients
// of superseded credentials. The pool is asked through this extra interface
// so that a stand-in needs only the acquire side.
type generationKeeper interface {
	KeepGeneration(current uint64)
}

// runner is the command surface the tools use. *mongox.Session implements
// it, with every command under its own deadline.
type runner interface {
	Hello(ctx context.Context, rp *readpref.ReadPref) (mongox.Hello, error)
	Run(ctx context.Context, db string, cmd bson.D, rp *readpref.ReadPref, maxTimeMS int, out any) error
	Cursor(ctx context.Context, db string, cmd bson.D, rp *readpref.ReadPref, maxTimeMS int, fn func(bson.Raw) error) error
}

// Deps is what the tools need from the rest of the server.
type Deps struct {
	Resolver resolver
	Pool     clientPool
	Limiter  limiter
	Creds    credentialSource
	TLS      mongox.TLSConfig

	// Guardrails from the configuration.
	MaxPayloadBytes    int
	OpOverheadMS       int
	MaxTimeMSCeiling   int
	MaxLogTailLines    int
	MaxLogAttrChars    int
	MaxChunkRanges     int
	MaxCurrentOpLimit  int
	MaxRawExplainBytes int
	MaxPipelineStages  int
	MaxPipelineBytes   int
	ExplainMaxTimeMS   int
	ExplainProdMaxTime int

	// Observability and audit.
	Metrics *metrics.Registry
	Audit   auditSink
	Logger  *slog.Logger
	// TrustProxy and CallerHeader decide whether a gateway-asserted caller
	// identity is read and logged.
	TrustProxy   bool
	CallerHeader string

	// NewSession builds the command runner for a pooled client. It is a
	// field so tests can substitute a scripted runner.
	NewSession func(client *mongo.Client) runner
}

// Register adds every tool to the MCP server.
func Register(s *mcp.Server, d *Deps) error {
	if d.NewSession == nil {
		d.NewSession = func(c *mongo.Client) runner {
			return mongox.NewSession(c, ms(d.OpOverheadMS), ms(d.MaxTimeMSCeiling))
		}
	}
	if d.Logger == nil {
		d.Logger = slog.Default()
	}
	for _, reg := range []func(*mcp.Server, *Deps) error{
		addResolveServerTopology, addGetServerStatus, addGetServerLogs,
		addGetReplsetStatus, addGetReplsetConfig,
		addGetShardingOverview, addGetCollectionChunkDistribution,
		addListDatabases, addListCollections,
		addGetDbStats, addGetCollStats, addGetIndexStats,
		addGetCurrentOp, addExplainQuery,
	} {
		if err := reg(s, d); err != nil {
			return err
		}
	}
	return nil
}

// toolSpec is the fixed description of one tool.
type toolSpec struct {
	name        string
	title       string
	description string
	// nodeScoped tools connect via direct_uri to the alerted node; the
	// others go through the deployment route.
	nodeScoped bool
	// dropOrder lists the optional payload blocks in the order the cap
	// drops them.
	dropOrder []string
	// constrain sharpens the derived input schema (enums, ranges).
	constrain func(s *jsonschema.Schema)
}

// callSpec holds the per-call checks of a tool, which depend on its typed
// input. A tool's checks receive the arguments as the caller sent them
// besides the validated input: the SDK validates by decoding into a map,
// which puts document keys in alphabetical order, so a field whose key
// order means something (a sort specification, an index hint) must be read
// from the original.
type callSpec struct {
	// check validates the typed input before anything is resolved.
	check func() error
	// prepare runs once the record is known and before any connection is
	// made. It may set c.rp and c.maxTimeMS for the whole call.
	prepare func(c *call) error
}

// checksOf builds a tool's per-call checks from its input and its original
// arguments.
type checksOf[In named] func(in *In, args json.RawMessage) callSpec

// noChecks is the checks of a tool that has none.
func noChecks[In named](*In, json.RawMessage) callSpec { return callSpec{} }

// add registers one typed tool: the SDK derives the input schema from In,
// validates against it before the handler runs, and derives the output
// schema from envelope.Envelope. A failure becomes an error envelope in the
// result rather than an MCP protocol error.
func add[In named](s *mcp.Server, d *Deps, t toolSpec, checks checksOf[In], step func(c *call, in *In) error) (err error) {
	schema, err := jsonschema.For[In](nil)
	if err != nil {
		return fmt.Errorf("tool %s: input schema: %w", t.name, err)
	}
	constrainCommon(schema)
	if t.constrain != nil {
		t.constrain(schema)
	}

	handle := func(ctx context.Context, req *mcp.CallToolRequest, in In) (*mcp.CallToolResult, envelope.Envelope, error) {
		var args json.RawMessage
		if req.Params != nil {
			args = req.Params.Arguments
		}
		return d.run(ctx, req, in.serverName(), t, checks(&in, args), func(c *call) error { return step(c, &in) })
	}
	falseHint, trueHint := false, true
	tool := &mcp.Tool{
		Name:        t.name,
		Title:       t.title,
		Description: t.description,
		InputSchema: schema,
		// Every tool is read-only: the annotations are hints for clients.
		Annotations: &mcp.ToolAnnotations{
			Title:           t.title,
			ReadOnlyHint:    true,
			DestructiveHint: &falseHint,
			IdempotentHint:  true,
			OpenWorldHint:   &trueHint,
		},
	}

	// The typed registration panics on a schema it cannot derive. The input
	// schema was derived above, so a panic here faults in the output type;
	// it is reported to the caller instead of taking the process down.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("tool %s: %v", t.name, r)
		}
	}()
	mcp.AddTool(s, tool, handle)
	return nil
}

// ms converts milliseconds to a duration.
func ms(n int) time.Duration { return time.Duration(n) * time.Millisecond }

// maxPatternLen bounds the caller-supplied regular expressions of
// filter_pattern and name_pattern, in characters. RE2 matches in linear
// time, but compiling one is not free: the cost of a pattern grows with its
// length, and nothing else caps how long a pattern may be. A filter over a
// log message or a database name is far shorter than this.
const maxPatternLen = 512

// boundPattern refuses a pattern longer than the cap. The input schema
// advertises the same maximum, so the SDK rejects a long pattern before a
// handler runs; the check keeps the bound for a pattern that reaches a tool
// another way.
func boundPattern(field, pattern string) error {
	if utf8.RuneCountInString(pattern) <= maxPatternLen {
		return nil
	}
	return envelope.Err(envelope.InvalidArgument,
		"%s is longer than %d characters", field, maxPatternLen)
}

// constrainCommon bounds the fields every tool shares.
func constrainCommon(s *jsonschema.Schema) {
	if p, ok := s.Properties["server_name"]; ok {
		p.MinLength = new(1)
		// A host is at most 253 characters, plus ":port".
		p.MaxLength = new(259)
	}
	if p, ok := s.Properties["alert_id"]; ok {
		p.MaxLength = jsonschema.Ptr(audit.MaxAlertID)
	}
}

// base holds the two fields every tool accepts (SPEC.md §5). Tool inputs
// embed it, so the SDK derives the same server_name and alert_id properties
// for all of them.
type base struct {
	ServerName string `json:"server_name" jsonschema:"MongoDB node as the alert names it: the short host name or FQDN stored in the CMDB, with an optional :port (default 27017)."`
	AlertID    string `json:"alert_id,omitempty" jsonschema:"Identifier of the alert this call investigates; stored with the audit row."`
}

// serverName returns the node the call is about.
func (b base) serverName() string { return b.ServerName }

// named is satisfied by every tool input through base.
type named interface{ serverName() string }

// property returns the schema of an input property, creating it when the
// Go type carries no information (an any-typed document).
func property(s *jsonschema.Schema, name string) *jsonschema.Schema {
	p, ok := s.Properties[name]
	if !ok {
		p = &jsonschema.Schema{}
		s.Properties[name] = p
	}
	return p
}

// The setters below sharpen properties whose Go type says less than the
// tool's contract. A bound of zero is left out.

// setInt makes a property an integer of at least min and, when max is not
// zero, at most max.
func setInt(s *jsonschema.Schema, name string, min, max int64) *jsonschema.Schema {
	p := property(s, name)
	p.Type, p.Types = "integer", nil
	p.MinLength, p.MaxLength = nil, nil
	p.Minimum = new(float64(min))
	if max != 0 {
		p.Maximum = new(float64(max))
	}
	return p
}

// setEnum makes a property one of a fixed set of strings.
func setEnum(s *jsonschema.Schema, name string, values ...string) *jsonschema.Schema {
	p := property(s, name)
	p.Type, p.Types = "string", nil
	p.MinLength, p.MaxLength = nil, nil
	p.Enum = make([]any, len(values))
	for i, v := range values {
		p.Enum[i] = v
	}
	return p
}

// setDocument makes a property any JSON object, such as a filter or a sort
// specification. Its description is kept.
func setDocument(s *jsonschema.Schema, name string) *jsonschema.Schema {
	p := property(s, name)
	*p = jsonschema.Schema{Type: "object", Description: p.Description}
	return p
}

// setBoolean makes a property a plain boolean. The pointer fields behind
// optional switches would otherwise also admit null.
func setBoolean(s *jsonschema.Schema, name string) *jsonschema.Schema {
	p := property(s, name)
	p.Type, p.Types = "boolean", nil
	return p
}

// setMaxLen bounds a string property.
func setMaxLen(s *jsonschema.Schema, name string, max int) *jsonschema.Schema {
	p := property(s, name)
	p.MaxLength = new(max)
	return p
}

// setStringArray makes a property an array of bounded strings.
func setStringArray(s *jsonschema.Schema, name string, maxItemLen int) *jsonschema.Schema {
	p := property(s, name)
	p.Type, p.Types = "array", nil
	p.Items = &jsonschema.Schema{Type: "string", MinLength: new(1), MaxLength: new(maxItemLen)}
	return p
}

// setObjectArray makes a property an array of JSON objects, such as a
// pipeline. Its description is kept.
func setObjectArray(s *jsonschema.Schema, name string) *jsonschema.Schema {
	p := property(s, name)
	*p = jsonschema.Schema{Type: "array", Items: &jsonschema.Schema{Type: "object"}, Description: p.Description}
	return p
}
