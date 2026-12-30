package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/sriharip316/mongodb-ops-mcp/internal/cmdb"
	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/mongox"
)

// Tool names, in catalog order.
const (
	ToolResolveServerTopology  = "resolve_server_topology"
	ToolGetServerStatus        = "get_server_status"
	ToolGetServerLogs          = "get_server_logs"
	ToolGetReplsetStatus       = "get_replset_status"
	ToolGetReplsetConfig       = "get_replset_config"
	ToolGetShardingOverview    = "get_sharding_overview"
	ToolGetCollectionChunkDist = "get_collection_chunk_distribution"
	ToolListDatabases          = "list_databases"
	ToolListCollections        = "list_collections"
	ToolGetDbStats             = "get_db_stats"
	ToolGetCollStats           = "get_coll_stats"
	ToolGetIndexStats          = "get_index_stats"
	ToolGetCurrentOp           = "get_current_op"
	ToolExplainQuery           = "explain_query"
)

var catalog = []string{
	ToolResolveServerTopology, ToolGetServerStatus, ToolGetServerLogs,
	ToolGetReplsetStatus, ToolGetReplsetConfig,
	ToolGetShardingOverview, ToolGetCollectionChunkDist,
	ToolListDatabases, ToolListCollections,
	ToolGetDbStats, ToolGetCollStats, ToolGetIndexStats,
	ToolGetCurrentOp, ToolExplainQuery,
}

// call carries what a tool needs while it runs: the resolved record, the
// command runner, and the settings every command of the call shares.
type call struct {
	ctx   context.Context // the request's context: it is canceled when the caller goes away
	d     *Deps
	rec   *cmdb.Record
	role  string       // live role, set once hello answered; empty when unknown
	hello mongox.Hello // the hello reply of the node that was gated
	run   runner
	// rp and maxTimeMS apply to every command of the call. rp is the read
	// preference the tool chose before any connection was made.
	rp        *readpref.ReadPref
	maxTimeMS int
	data      map[string]any
	warnings  []string
}

// run is the pipeline behind every tool. The handler returns only an
// envelope: a failure becomes an error envelope in the result, never an MCP
// protocol error, so the agent keeps the structured error.code.
//
// The order is fixed: input check, resolve, capability check, prepare, slot,
// connection, hello, command. Input failures and refusals happen before any
// MongoDB connection is made.
func (d *Deps) run(ctx context.Context, _ *mcp.CallToolRequest, serverName string, t toolSpec, cs callSpec, fn func(c *call) error) (*mcp.CallToolResult, envelope.Envelope, error) {
	started := time.Now()
	env := envelope.New(InvocationID(ctx), t.name, serverName, started)
	c := &call{ctx: ctx, d: d, rp: readpref.Primary(), maxTimeMS: mongox.DefaultMaxTimeMS}

	// Every way out records how long the call took, right before the
	// envelope is finalized.
	fail := func(err error) (*mcp.CallToolResult, envelope.Envelope, error) {
		env.Meta.ResolvedRole = rolePtr(c.role)
		env.Meta.DurationMS = time.Since(started).Milliseconds()
		env.Fail(envelope.As(err))
		raw, err := json.Marshal(env)
		if err != nil {
			// The envelope itself cannot be serialized; fall back to the
			// smallest valid failure rather than a protocol error.
			id, took := env.Meta.InvocationID, env.Meta.DurationMS
			env = envelope.New(id, t.name, serverName, time.Now())
			env.Meta.DurationMS = took
			env.Fail(envelope.Wrap(err, envelope.InternalError, "the tool result could not be encoded"))
			raw, _ = json.Marshal(env)
		}
		// The SDK drops the typed output of a failed call, so the envelope
		// is attached to the result directly.
		return &mcp.CallToolResult{
			IsError:           true,
			StructuredContent: json.RawMessage(raw),
			Content:           []mcp.Content{&mcp.TextContent{Text: string(raw)}},
		}, envelope.Envelope{}, nil
	}

	if cs.check != nil {
		if err := cs.check(); err != nil {
			return fail(err)
		}
	}
	rec, err := d.Resolver.Resolve(ctx, serverName)
	if err != nil {
		return fail(err)
	}
	c.rec = rec
	env.Meta.FQDN, env.Meta.Port, env.Meta.NodeType = rec.FQDN, rec.Port, rec.NodeType
	env.Meta.DeploymentName, env.Meta.EnvTier = rec.DeploymentName, rec.EnvTier

	if err := serves(t.name, rec); err != nil {
		return fail(err)
	}

	// The route: the alerted node itself, or the deployment's mongos list,
	// replica set or single node.
	var key mongox.Key
	var shape mongox.URIShape
	uri, rsName := rec.DirectURI, ""
	if t.nodeScoped {
		key.Direct, shape = true, mongox.ShapeDirect
	} else {
		uri, shape, rsName = deploymentRoute(rec)
		key.Direct = shape == mongox.ShapeDirect
		if shape == mongox.ShapeMongos {
			// resolved_role is MONGOS when the call is routed through mongos.
			c.role = mongox.RoleMongos
		}
		// Deployment-scoped tools default to a secondary; prepare may
		// choose otherwise from the typed input.
		c.rp = readpref.SecondaryPreferred()
	}
	key.URI = uri
	if cs.prepare != nil {
		if err := cs.prepare(c); err != nil {
			return fail(err)
		}
	}

	release, err := d.Limiter.Acquire(rec.DeploymentName)
	if err != nil {
		return fail(err)
	}
	defer release()

	// The credential and its generation are fixed here, so the client is
	// keyed by exactly what it is built with.
	cred, gen, err := d.Creds.For(rec.EnvTier)
	if err != nil {
		return fail(err)
	}
	key.EnvTier = rec.EnvTier
	key.CredentialGen = gen
	// A rotated password invalidates every client built before it.
	if pool, ok := d.Pool.(generationKeeper); ok {
		pool.KeepGeneration(gen)
	}
	handle, err := d.Pool.Acquire(key, func() (*options.ClientOptions, error) {
		return mongox.BuildOptions(uri, shape, rsName, cred, d.TLS)
	})
	if err != nil {
		return fail(err)
	}
	defer handle.Release()

	// hello gates the server version and, on a direct connection, reports
	// the live role. It uses the call's read preference, so the node that
	// is gated is the node that will answer.
	c.run = d.NewSession(handle.Client())
	hello, err := c.run.Hello(ctx, c.rp)
	if err != nil {
		return fail(err)
	}
	c.hello = hello
	if t.nodeScoped {
		c.role = hello.Role()
	}
	env.Meta.ResolvedRole = rolePtr(c.role)

	if err := fn(c); err != nil {
		return fail(err)
	}
	env.OK(c.data, c.warnings)
	envelope.Fit(env, d.MaxPayloadBytes, t.dropOrder...)
	env.Meta.DurationMS = time.Since(started).Milliseconds()
	return nil, *env, nil
}

// rolePtr reports the live role of the node that answered, or null: a
// deployment-scoped tool on a replica set or standalone route has no single
// node behind it.
func rolePtr(role string) *string {
	if role == "" {
		return nil
	}
	return &role
}

// deploymentRoute says where a deployment-scoped tool connects for a
// record: mongos for a sharded cluster, the replica set otherwise, and the
// single node of a standalone deployment.
func deploymentRoute(rec *cmdb.Record) (uri string, shape mongox.URIShape, rsName string) {
	switch rec.DeploymentMode {
	case cmdb.ModeSharded:
		return rec.MongosURI, mongox.ShapeMongos, ""
	case cmdb.ModeReplicaSet:
		return rec.RSURI, mongox.ShapeReplicaSet, rec.RSName
	default:
		return rec.DirectURI, mongox.ShapeDirect, ""
	}
}

// OnRecordChange disconnects the clients a changed CMDB record implied: the
// ones to the node's old direct_uri, and the ones to the deployment route
// the old record used, when either changed or when env_tier did (a client
// authenticates with the password of the tier it was built for). It is the
// resolver's OnChange.
func (d *Deps) OnRecordChange(old, fresh *cmdb.Record) {
	if old == nil {
		return
	}
	tierChanged := fresh != nil && old.EnvTier != fresh.EnvTier
	stale := map[string]bool{}
	if fresh == nil || tierChanged || old.DirectURI != fresh.DirectURI {
		stale[old.DirectURI] = true
	}
	oldRoute := routeURI(old)
	if fresh == nil || tierChanged || oldRoute != routeURI(fresh) {
		stale[oldRoute] = true
	}
	if len(stale) > 0 {
		d.Pool.EvictMatching(func(k mongox.Key) bool { return stale[k.URI] })
	}
}

func routeURI(rec *cmdb.Record) string {
	uri, _, _ := deploymentRoute(rec)
	return uri
}

// runDoc runs one command and decodes its reply as a document, under the
// read preference and time limit of the call.
func (c *call) runDoc(db string, cmd bson.D) (map[string]any, error) {
	var raw bson.Raw
	if err := c.run.Run(c.ctx, db, cmd, c.rp, c.maxTimeMS, &raw); err != nil {
		return nil, err
	}
	doc, err := docOf(raw)
	if err != nil {
		return nil, envelope.Wrap(err, envelope.InternalError, "cannot decode the server reply")
	}
	return doc, nil
}

// eachDoc runs a cursor-returning command and decodes every document it
// yields.
func (c *call) eachDoc(db string, cmd bson.D, fn func(map[string]any) error) error {
	return c.eachRaw(db, cmd, func(raw bson.Raw) error {
		doc, err := docOf(raw)
		if err != nil {
			return envelope.Wrap(err, envelope.InternalError, "cannot decode the server reply")
		}
		return fn(doc)
	})
}

// eachRaw runs a cursor-returning command and calls fn with every document
// it yields, undecoded.
func (c *call) eachRaw(db string, cmd bson.D, fn func(bson.Raw) error) error {
	return c.run.Cursor(c.ctx, db, cmd, c.rp, c.maxTimeMS, fn)
}

// warn appends a warning to the call.
func (c *call) warn(format string, args ...any) {
	c.warnings = append(c.warnings, fmt.Sprintf(format, args...))
}
