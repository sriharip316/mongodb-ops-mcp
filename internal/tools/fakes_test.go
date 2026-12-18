package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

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

// The fakes below stand in for the parts of the server the tools depend on.
// Each one records what the tools asked of it, so a test can assert that a
// refused call never reached the connection pool.

type fakeResolver struct {
	rec   *cmdb.Record
	err   error
	names []string
	// pause is how long the CMDB takes to answer.
	pause time.Duration
}

func (f *fakeResolver) Resolve(_ context.Context, name string) (*cmdb.Record, error) {
	f.names = append(f.names, name)
	time.Sleep(f.pause)
	return f.rec, f.err
}

type fakeLimiter struct {
	err  error
	held int
	peak int
	name string
}

func (f *fakeLimiter) Acquire(deployment string) (func(), error) {
	if f.err != nil {
		return nil, f.err
	}
	f.held++
	f.peak = max(f.peak, f.held)
	f.name = deployment
	return func() { f.held-- }, nil
}

type fakeCreds struct {
	cred mongox.Credential
	err  error
	tier string
}

func (f *fakeCreds) For(tier string) (mongox.Credential, uint64, error) {
	f.tier = tier
	return f.cred, 7, f.err
}

type fakeHandle struct {
	client   *mongo.Client
	released *bool
}

func (h fakeHandle) Client() *mongo.Client { return h.client }
func (h fakeHandle) Release()              { *h.released = true }

type fakePool struct {
	err      error
	keys     []mongox.Key
	released []bool
	builds   []*options.ClientOptions
	evicted  []mongox.Key
}

func (f *fakePool) Acquire(key mongox.Key, build func() (*options.ClientOptions, error)) (ClientHandle, error) {
	if f.err != nil {
		return nil, f.err
	}
	opts, err := build()
	if err != nil {
		return nil, err
	}
	f.keys = append(f.keys, key)
	f.builds = append(f.builds, opts)
	f.released = append(f.released, false)
	return fakeHandle{released: &f.released[len(f.released)-1]}, nil
}

func (f *fakePool) EvictMatching(match func(mongox.Key) bool) {
	for _, k := range f.keys {
		if match(k) {
			f.evicted = append(f.evicted, k)
		}
	}
}

func (f *fakePool) Len() int { return len(f.keys) }

type fakeAudit struct {
	records []audit.Record
}

func (f *fakeAudit) Enqueue(rec audit.Record) { f.records = append(f.records, rec) }

// reply is one scripted answer of the fake runner.
type reply struct {
	// name is the command the tool must send; anything else is a test
	// failure.
	name string
	// doc is a single-document reply; docs is a cursor's documents. doc
	// may be a bson.D, to keep field order, or a map.
	doc  any
	docs []any
	err  error
	// db is the database the command must run on; "" accepts any.
	db string
	// check inspects the command document when set.
	check func(bson.D) error
}

// fakeRunner answers commands from a script, in the order the tool sends
// them, and records the read preference and time limit of each.
type fakeRunner struct {
	hello    mongox.Hello
	helloErr error
	script   []reply
	sent     int
	rps      []*readpref.ReadPref
	limits   []int
	// pause is how long the node takes to answer, hello included.
	pause time.Duration
	t     *testing.T
}

func (r *fakeRunner) next(cmd bson.D, db string) (reply, bool) {
	time.Sleep(r.pause)
	if len(r.script) == 0 {
		r.t.Errorf("db.%s: no reply scripted", firstKey(cmd))
		return reply{}, false
	}
	rep := r.script[0]
	r.script = r.script[1:]
	r.sent++
	// The real runner maps driver errors to the standard codes before a
	// tool sees them.
	if rep.err != nil {
		rep.err = asTyped(rep.err)
	}
	if rep.name != "" && rep.name != firstKey(cmd) {
		r.t.Errorf("sent command %s, the script expected %s", firstKey(cmd), rep.name)
	}
	if rep.db != "" && rep.db != db {
		r.t.Errorf("command %s ran on db %q, expected %q", firstKey(cmd), db, rep.db)
	}
	if rep.check != nil {
		if err := rep.check(cmd); err != nil {
			r.t.Errorf("command %s: %v", firstKey(cmd), err)
		}
	}
	return rep, true
}

func (r *fakeRunner) Hello(ctx context.Context, rp *readpref.ReadPref) (mongox.Hello, error) {
	r.rps = append(r.rps, rp)
	time.Sleep(r.pause)
	if r.helloErr != nil {
		return mongox.Hello{}, r.helloErr
	}
	return r.hello, nil
}

func (r *fakeRunner) Run(_ context.Context, db string, cmd bson.D, rp *readpref.ReadPref, maxTimeMS int, out any) error {
	r.rps, r.limits = append(r.rps, rp), append(r.limits, maxTimeMS)
	rep, ok := r.next(cmd, db)
	if !ok {
		return envelope.Err(envelope.InternalError, "no reply")
	}
	if rep.err != nil {
		return rep.err
	}
	if out == nil {
		return nil
	}
	raw, ok := out.(*bson.Raw)
	if !ok {
		r.t.Errorf("Run: out is %T, the tools decode replies as bson.Raw", out)
		return nil
	}
	// The fake runs on the server's goroutines, where a Fatal would stop
	// the wrong goroutine and leave the client waiting: failures are
	// reported and turned into a returned error.
	if rep.doc == nil {
		rep.doc = bson.D{}
	}
	b, err := bson.Marshal(rep.doc)
	if err != nil {
		r.t.Errorf("marshaling the scripted reply: %v", err)
		return envelope.Err(envelope.InternalError, "bad scripted reply")
	}
	*raw = b
	return nil
}

func (r *fakeRunner) Cursor(_ context.Context, db string, cmd bson.D, rp *readpref.ReadPref, maxTimeMS int, fn func(bson.Raw) error) error {
	r.rps, r.limits = append(r.rps, rp), append(r.limits, maxTimeMS)
	rep, ok := r.next(cmd, db)
	if !ok {
		return envelope.Err(envelope.InternalError, "no reply")
	}
	if rep.err != nil {
		return rep.err
	}
	for _, doc := range rep.docs {
		b, err := bson.Marshal(doc)
		if err != nil {
			r.t.Errorf("marshaling the scripted document: %v", err)
			return envelope.Err(envelope.InternalError, "bad scripted document")
		}
		if err := fn(b); err != nil {
			return err
		}
	}
	return nil
}

// asTyped hands an error on the way the real runner does: a typed error
// passes through, a driver error is mapped.
func asTyped(err error) error {
	if _, ok := errors.AsType[*envelope.Error](err); ok {
		return err
	}
	return mongox.MapError(err)
}

func firstKey(doc bson.D) string {
	if len(doc) == 0 {
		return ""
	}
	return doc[0].Key
}

// harness wires the tools to the fakes and to a real MCP client over the
// in-memory transport, so every test runs the full path a caller does:
// schema validation, middleware, pipeline and envelope.
type harness struct {
	t        *testing.T
	deps     *Deps
	resolver *fakeResolver
	limiter  *fakeLimiter
	creds    *fakeCreds
	pool     *fakePool
	audit    *fakeAudit
	runner   *fakeRunner
	client   *mcp.Client
	session  *mcp.ClientSession
	server   *mcp.ServerSession
}

// The CMDB record of a data-bearing member of a replica set, the node most
// tools can serve. Tests change the fields they need.
func testRecord() *cmdb.Record {
	return &cmdb.Record{
		ServerName:     "mongo-a",
		FQDN:           "mongo-a.corp.local",
		Port:           27017,
		NodeType:       cmdb.NodeMongod,
		DirectURI:      "mongodb://mongo-a.corp.local:27017/?directConnection=true&authSource=admin",
		RSName:         "rs0",
		RSRole:         cmdb.RoleDataRS,
		RSURI:          "mongodb://mongo-a.corp.local:27017,mongo-b.corp.local:27017/?replicaSet=rs0&authSource=admin",
		DeploymentName: "orders",
		EnvTier:        "prod",
		DeploymentMode: cmdb.ModeReplicaSet,
		MongosURI:      "mongodb://mongos-a.corp.local:27017/?authSource=admin",
	}
}

// newHarness starts a server with every tool registered against the limits
// of the specification's defaults.
func newHarness(t *testing.T) *harness {
	t.Helper()
	h := &harness{
		t:        t,
		resolver: &fakeResolver{rec: testRecord()},
		limiter:  &fakeLimiter{},
		creds:    &fakeCreds{cred: mongox.Credential{Username: "svc", Password: "secret", AuthSource: "admin"}},
		pool:     &fakePool{},
		audit:    &fakeAudit{},
		runner: &fakeRunner{t: t, hello: mongox.Hello{
			MaxWireVersion: mongox.MinWireVersion, SetName: "rs0", IsWritablePrimary: true,
			Primary: "mongo-a.corp.local:27017", Hosts: []string{"mongo-a.corp.local:27017", "mongo-b.corp.local:27017"},
		}},
	}
	h.deps = testDeps()
	h.deps.Resolver, h.deps.Pool, h.deps.Limiter = h.resolver, h.pool, h.limiter
	h.deps.Creds, h.deps.Audit = h.creds, h.audit
	h.deps.Metrics = metrics.New("test", testStart)
	// A call logs one line; the tests that read it install their own sink.
	h.deps.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	h.deps.NewSession = func(*mongo.Client) runner { return h.runner }

	server := mcp.NewServer(&mcp.Implementation{Name: "test", Version: "dev"}, nil)
	server.AddReceivingMiddleware(h.deps.Middleware())
	if err := Register(server, h.deps); err != nil {
		t.Fatalf("Register: %v", err)
	}
	ctx := context.Background()
	ct, st := mcp.NewInMemoryTransports()
	ss, err := server.Connect(ctx, st, nil)
	if err != nil {
		t.Fatalf("server connect: %v", err)
	}
	h.client = mcp.NewClient(&mcp.Implementation{Name: "client", Version: "dev"}, nil)
	cs, err := h.client.Connect(ctx, ct, nil)
	if err != nil {
		_ = ss.Close()
		t.Fatalf("client connect: %v", err)
	}
	h.session, h.server = cs, ss
	t.Cleanup(func() {
		_ = cs.Close()
		_ = ss.Close()
	})
	return h
}

// specDeps returns the guardrails of SPEC.md §4.2's defaults, the limits
// every tool's input schema is built from.
func specDeps() *Deps {
	return &Deps{
		MaxPayloadBytes:    32768,
		OpOverheadMS:       2000,
		MaxTimeMSCeiling:   10000,
		MaxLogTailLines:    200,
		MaxLogAttrChars:    300,
		MaxChunkRanges:     200,
		MaxCurrentOpLimit:  100,
		MaxRawExplainBytes: 8192,
		MaxPipelineStages:  50,
		MaxPipelineBytes:   16384,
		ExplainMaxTimeMS:   5000,
		ExplainProdMaxTime: 2000,
	}
}

// testDeps is the dependency set tools are registered against. A test that
// changes the ceilings replaces it through withDeps.
var testDeps = specDeps

// withDeps makes tools register against d's limits for the rest of the test.
func withDeps(t *testing.T, d *Deps) {
	t.Helper()
	old := testDeps
	testDeps = func() *Deps { return d }
	t.Cleanup(func() { testDeps = old })
}

var testStart = testNow()

// call runs one tool through the client and decodes the envelope it
// answered, from structuredContent for a success and from the text copy
// for a failure.
func (h *harness) call(tool string, args map[string]any) (envelope.Envelope, *mcp.CallToolResult) {
	h.t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		h.t.Fatal(err)
	}
	res, err := h.session.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      tool,
		Arguments: json.RawMessage(raw),
	})
	if err != nil {
		// A tool call never fails at the protocol level: failures are error
		// envelopes in the result.
		h.t.Fatalf("CallTool %s: %v", tool, err)
	}
	// On the wire structuredContent is a JSON value; the client decodes it
	// to plain maps.
	var env envelope.Envelope
	switch structured := res.StructuredContent.(type) {
	case map[string]any:
		raw, err := json.Marshal(structured)
		if err != nil {
			h.t.Fatalf("encoding structuredContent: %v", err)
		}
		if err := json.Unmarshal(raw, &env); err != nil {
			h.t.Fatalf("decoding structuredContent: %v", err)
		}
	case nil:
		if text, ok := res.Content[0].(*mcp.TextContent); ok {
			if err := json.Unmarshal([]byte(text.Text), &env); err != nil {
				h.t.Fatalf("decoding the text copy: %v", err)
			}
		}
	}
	return env, res
}

// callJSON runs one tool with its arguments exactly as written, which is
// the only way to send a document whose key order matters.
func (h *harness) callJSON(tool, arguments string) envelope.Envelope {
	h.t.Helper()
	res, err := h.session.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      tool,
		Arguments: json.RawMessage(arguments),
	})
	if err != nil {
		h.t.Fatalf("CallTool %s: %v", tool, err)
	}
	var env envelope.Envelope
	switch structured := res.StructuredContent.(type) {
	case map[string]any:
		encoded, err := json.Marshal(structured)
		if err != nil {
			h.t.Fatal(err)
		}
		if err := json.Unmarshal(encoded, &env); err != nil {
			h.t.Fatal(err)
		}
	case nil:
		if text, ok := res.Content[0].(*mcp.TextContent); ok {
			if err := json.Unmarshal([]byte(text.Text), &env); err != nil {
				h.t.Fatal(err)
			}
		}
	}
	return env
}

// args is the input of a call: the node, and whatever the tool takes.
func args(extra map[string]any) map[string]any {
	m := map[string]any{"server_name": "mongo-a"}
	maps.Copy(m, extra)
	return m
}

// expectCode asserts that a call failed with a code and reports the rest of
// the envelope's shape.
func (h *harness) expectCode(tool string, in map[string]any, want envelope.Code) envelope.Envelope {
	h.t.Helper()
	env, res := h.call(tool, in)
	if env.Error == nil {
		h.t.Fatalf("%s: got status %q and data %v, want error %s", tool, env.Status, env.Data, want)
	}
	if env.Error.Code != want {
		h.t.Fatalf("%s: error code %s (%s), want %s", tool, env.Error.Code, env.Error.Message, want)
	}
	if !res.IsError {
		h.t.Errorf("%s: IsError must be true when status is %s", tool, env.Status)
	}
	if env.Status != envelope.StatusFor(want) {
		h.t.Errorf("%s: status %q, want %q", tool, env.Status, envelope.StatusFor(want))
	}
	if env.Error.Retryable != envelope.Retryable(want) {
		h.t.Errorf("%s: retryable %v, want %v", tool, env.Error.Retryable, envelope.Retryable(want))
	}
	if env.Data != nil {
		t := h.t
		t.Errorf("%s: data must be omitted on failure, got %v", tool, env.Data)
	}
	if env.Meta.InvocationID == "" || env.Meta.ToolName != tool {
		h.t.Errorf("%s: meta identifies the call: %+v", tool, env.Meta)
	}
	return env
}

// expectOK asserts that a call succeeded and returns its envelope.
func (h *harness) expectOK(tool string, in map[string]any) envelope.Envelope {
	h.t.Helper()
	env, res := h.call(tool, in)
	if env.Status != envelope.StatusOK {
		h.t.Fatalf("%s: got %s: %+v", tool, env.Status, env.Error)
	}
	if res.IsError {
		h.t.Errorf("%s: IsError must be false on success", tool)
	}
	if env.Error != nil {
		h.t.Errorf("%s: error must be omitted on success, got %+v", tool, env.Error)
	}
	if env.Warnings == nil {
		h.t.Errorf("%s: warnings is an empty array, not null", tool)
	}
	return env
}

// wantField compares a data field with a JSON-shaped value.
func (h *harness) wantField(env envelope.Envelope, name string, want any) {
	h.t.Helper()
	if !equal(env.Data[name], want) {
		h.t.Errorf("%s = %s, want %s", name, show(env.Data[name]), show(want))
	}
}

func show(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}

// equal compares JSON-shaped values by their encoded form, so a float64
// decoded from JSON equals the integer a test wrote.
func equal(a, b any) bool { return show(a) == show(b) }

// fieldsOf lists the keys of a data block, sorted.
func fieldsOf(v any) []string {
	m, _ := v.(map[string]any)
	return slices.Sorted(maps.Keys(m))
}

// at returns data.path... as a map, failing when the path is absent.
func (h *harness) at(env envelope.Envelope, path ...string) map[string]any {
	h.t.Helper()
	var v any = env.Data
	for _, key := range path {
		m, ok := v.(map[string]any)
		if !ok {
			h.t.Fatalf("data.%s: %v is not a document", strings.Join(path, "."), show(v))
		}
		v, ok = m[key]
		if !ok {
			h.t.Fatalf("data.%s is absent; data is %s", strings.Join(path, "."), show(env.Data))
		}
	}
	m, ok := v.(map[string]any)
	if !ok {
		h.t.Fatalf("data.%s is not a document: %s", strings.Join(path, "."), show(v))
	}
	return m
}

// arrayOf returns data.name as a slice.
func (h *harness) arrayOf(env envelope.Envelope, name string) []any {
	h.t.Helper()
	v, ok := env.Data[name].([]any)
	if !ok {
		h.t.Fatalf("data.%s is not an array: %s", name, show(env.Data[name]))
	}
	return v
}

func testNow() time.Time { return time.Date(2026, 12, 13, 10, 30, 0, 0, time.UTC) }
