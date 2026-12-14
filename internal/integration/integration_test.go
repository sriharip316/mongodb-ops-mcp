// Package integration runs the fourteen tools against a real lab: the topology
// of SPEC.md §7.3 and a MariaDB CMDB, with the server itself as containers on
// the lab's network.
//
// The tests are skipped unless MCP_ITEST_URL is set.
// scripts/lab/lab.sh test <version> sets every variable they read.
package integration

import (
	"context"
	"crypto/x509"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sriharip316/mongodb-ops-mcp/internal/cmdb"
	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// TestMain looks at the server once every test is through: whatever the
// tests found, no audit row may have been dropped or have failed on the way.
func TestMain(m *testing.M) {
	code := m.Run()
	if code == 0 {
		if err := auditCountersClean(os.Getenv("MCP_ITEST_URL")); err != nil {
			fmt.Fprintln(os.Stderr, "after the tests: "+err.Error())
			code = 1
		}
	}
	os.Exit(code)
}

// auditCountersClean reads the audit counters of the server at base.
func auditCountersClean(base string) error {
	if base == "" {
		return nil
	}
	res, err := http.Get(strings.TrimSuffix(base, "/") + "/metrics")
	if err != nil {
		return err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	for _, name := range []string{"mongodb_ops_mcp_audit_dropped_total", "mongodb_ops_mcp_audit_failed_total"} {
		value := counterValue(string(body), name)
		if value == "" {
			return fmt.Errorf("/metrics does not report %s", name)
		}
		if value != "0" {
			return fmt.Errorf("%s is %s: the audit trail lost rows during the run", name, value)
		}
	}
	return nil
}

// counterValue reads a counter without labels from a Prometheus exposition.
func counterValue(exposition, name string) string {
	for line := range strings.SplitSeq(exposition, "\n") {
		if after, ok := strings.CutPrefix(line, name+" "); ok {
			return strings.TrimSpace(after)
		}
	}
	return ""
}

// --- the lab ---

// peer is one instance of the server under test.
type peer struct {
	session *mcp.ClientSession
	limit   int // the instance's MAX_PAYLOAD_BYTES
}

// lab is a served lab: the server under test, two variants of it, and what a
// direct connection to the lab's MongoDB needs.
type lab struct {
	t          *testing.T
	prefix     string // lab-70
	version    string // 7.0
	main       *peer  // the server with the right credentials
	badAuth    *peer  // the server with invalid MongoDB credentials
	smallCap   *peer  // the server with MAX_PAYLOAD_BYTES=4096
	rootDSN    string // MariaDB root, to read the audit table
	cmdbCAFile string // CA bundle for MariaDB TLS verification
	password   string // the service account's, for the lab's own shell
	mongoTLS   bool   // MongoDB nodes require mTLS
	mongoAuth  string // scram or x509
}

const defaultPayloadCap = 32768

func newLab(t *testing.T) *lab {
	t.Helper()
	if os.Getenv("MCP_ITEST_URL") == "" {
		t.Skip("MCP_ITEST_URL is not set: scripts/lab/lab.sh test <version> sets it")
	}
	l := &lab{
		t:          t,
		prefix:     os.Getenv("MCP_ITEST_PREFIX"),
		version:    os.Getenv("MCP_ITEST_VERSION"),
		rootDSN:    os.Getenv("MCP_ITEST_CMDB_ROOT_DSN"),
		cmdbCAFile: os.Getenv("MCP_ITEST_CMDB_TLS_CA_FILE"),
		password:   os.Getenv("MCP_ITEST_MONGO_PASSWORD"),
		mongoTLS:   os.Getenv("MCP_ITEST_MONGO_TLS") == "1",
		mongoAuth:  os.Getenv("MCP_ITEST_MONGO_AUTH"),
	}
	if l.prefix == "" || l.version == "" {
		t.Fatal("MCP_ITEST_PREFIX and MCP_ITEST_VERSION must be set with MCP_ITEST_URL")
	}
	l.main = connect(t, os.Getenv("MCP_ITEST_URL"), defaultPayloadCap)
	if url := os.Getenv("MCP_ITEST_BADAUTH_URL"); url != "" {
		l.badAuth = connect(t, url, defaultPayloadCap)
	}
	if url := os.Getenv("MCP_ITEST_SMALLCAP_URL"); url != "" {
		l.smallCap = connect(t, url, 4096)
	}
	return l
}

// connect opens one MCP session with the server at url.
func connect(t *testing.T, url string, limit int) *peer {
	t.Helper()
	client := mcp.NewClient(&mcp.Implementation{Name: "integration-test", Version: "dev"}, nil)
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: url}, nil)
	if err != nil {
		t.Fatalf("connect to %s: %v", url, err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return &peer{session: session, limit: limit}
}

// sub is the same lab for a subtest, so that its failures are reported
// there.
func (l *lab) sub(t *testing.T) *lab {
	shallow := *l
	shallow.t = t
	return &shallow
}

func (l *lab) node(role string) string { return l.prefix + "-" + role }

// major is the lab's MongoDB major release.
func (l *lab) major() string { return strings.SplitN(l.version, ".", 2)[0] }

// --- calling the tools ---

// callOn runs one tool on one server and returns its envelope. It fails the
// test on a protocol error: a tool never fails that way.
func (l *lab) callOn(p *peer, tool string, args map[string]any) envelope.Envelope {
	l.t.Helper()
	return l.callJSONOn(p, tool, show(args))
}

// callJSONOn sends the arguments as written, for the fields whose key order
// matters.
func (l *lab) callJSONOn(p *peer, tool, arguments string) envelope.Envelope {
	l.t.Helper()
	res, err := p.session.CallTool(l.t.Context(), &mcp.CallToolParams{Name: tool, Arguments: json.RawMessage(arguments)})
	if err != nil {
		l.t.Fatalf("%s: a tool never fails at the protocol level: %v", tool, err)
	}
	env, err := envelopeOf(res)
	if err != nil {
		l.t.Fatalf("%s: %v", tool, err)
	}
	structured := []byte(show(env))
	// IsError agrees with the status (SPEC.md §6.1) ...
	if res.IsError != (env.Status != envelope.StatusOK) {
		l.t.Errorf("%s: isError = %v with status %q", tool, res.IsError, env.Status)
	}
	// ... and the text content carries the same envelope, in the server's
	// own encoding: the one that must fit the cap.
	text, ok := res.Content[0].(*mcp.TextContent)
	if !ok {
		l.t.Fatalf("%s: the first content block is not text: %+v", tool, res.Content)
	}
	var copy envelope.Envelope
	if err := json.Unmarshal([]byte(text.Text), &copy); err != nil || !reflect.DeepEqual(copy, env) {
		l.t.Errorf("%s: the text content is not the envelope:\n  text:        %s\n  structured: %s", tool, text.Text, structured)
	}
	if len(text.Text) > p.limit {
		l.t.Errorf("%s: the envelope is %d bytes, past the %d-byte cap", tool, len(text.Text), p.limit)
	}
	if env.Status != envelope.StatusOK && env.Data != nil {
		l.t.Errorf("%s: data must be omitted on failure: %s", tool, show(env.Data))
	}
	return env
}

// envelopeOf reads the envelope out of a tool result. It returns an error
// rather than failing the test, so that a goroutine may use it.
func envelopeOf(res *mcp.CallToolResult) (envelope.Envelope, error) {
	structured, err := json.Marshal(res.StructuredContent)
	if err != nil {
		return envelope.Envelope{}, fmt.Errorf("structuredContent cannot be encoded: %w", err)
	}
	if string(structured) == "null" {
		return envelope.Envelope{}, fmt.Errorf("the result carries no structuredContent: %+v", res)
	}
	var env envelope.Envelope
	if err := json.Unmarshal(structured, &env); err != nil {
		return envelope.Envelope{}, fmt.Errorf("structuredContent is not an envelope: %w (%s)", err, structured)
	}
	return env, nil
}

// ok runs a tool on the server with the right password and requires a
// successful envelope.
func (l *lab) ok(tool string, args map[string]any) envelope.Envelope {
	l.t.Helper()
	return l.okOn(l.main, tool, args)
}

func (l *lab) okOn(p *peer, tool string, args map[string]any) envelope.Envelope {
	l.t.Helper()
	env := l.callOn(p, tool, args)
	if env.Status != envelope.StatusOK {
		l.t.Fatalf("%s %s: %s: %+v\n  envelope: %s", tool, show(args), env.Status, env.Error, show(env))
	}
	return env
}

// fails runs a tool and requires the given error code. It checks what every
// failure has in common and returns the envelope for what is specific to it.
func (l *lab) fails(tool string, args map[string]any, want envelope.Code) envelope.Envelope {
	l.t.Helper()
	env := l.callOn(l.main, tool, args)
	if env.Error == nil || env.Error.Code != want {
		l.t.Fatalf("%s %s: got %s, want %s\n  envelope: %s", tool, show(args), show(env.Error), want, show(env))
	}
	if env.Meta.ServerName != args["server_name"] {
		l.t.Errorf("%s: meta.server_name = %q, want the request echoed as %v", tool, env.Meta.ServerName, args["server_name"])
	}
	if env.Meta.InvocationID == "" || env.Meta.ToolName != tool || env.Meta.ExecutedAt == "" {
		l.t.Errorf("%s: meta = %+v", tool, env.Meta)
	}
	return env
}

// --- values out of an envelope ---

func show(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}

func str(v any) string {
	s, _ := v.(string)
	return s
}

func num(v any) float64 {
	n, _ := v.(float64)
	return n
}

// arr returns a data field as an array.
func (l *lab) arr(m map[string]any, key string) []any {
	l.t.Helper()
	v, ok := m[key].([]any)
	if !ok {
		l.t.Fatalf("%s is not an array: %s", key, show(m[key]))
	}
	return v
}

// obj returns a data field as a document.
func (l *lab) obj(m map[string]any, key string) map[string]any {
	l.t.Helper()
	v, ok := m[key].(map[string]any)
	if !ok {
		l.t.Fatalf("%s is not a document: %s", key, show(m[key]))
	}
	return v
}

// doc returns one array entry as a document.
func (l *lab) doc(item any) map[string]any {
	l.t.Helper()
	m, ok := item.(map[string]any)
	if !ok {
		l.t.Fatalf("entry is not a document: %s", show(item))
	}
	return m
}

// each calls fn on every document of an array.
func (l *lab) each(items []any, fn func(i int, m map[string]any)) {
	l.t.Helper()
	for i, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			l.t.Fatalf("entry %d is not a document: %s", i, show(item))
		}
		fn(i, m)
	}
}

// toStages returns the flat stage list of one winning-plan entry.
func toStages(l *lab, plan any) []map[string]any {
	l.t.Helper()
	m, ok := plan.(map[string]any)
	if !ok {
		l.t.Fatalf("plan = %s", show(plan))
	}
	var out []map[string]any
	l.each(l.arr(m, "stages"), func(_ int, s map[string]any) { out = append(out, s) })
	return out
}

func hasStage(stages []map[string]any, stage string) bool {
	return slices.ContainsFunc(stages, func(s map[string]any) bool { return s["stage"] == stage })
}

// mongosh runs a script inside the container of one lab node, as the service
// account, and returns the last line it printed; the scripts here print
// extended JSON.
//
// The nodes are reached through the lab's own shell rather than through a Go
// client in this process: their names resolve only inside the lab network,
// and a replica-set member answers a client that connects through a
// published port with its own name, which this process cannot reach.
func (l *lab) mongosh(t *testing.T, role, script string) string {
	t.Helper()
	podman, err := exec.LookPath("podman")
	if err != nil || l.password == "" {
		t.Skip("the lab's nodes are reached through podman, with MCP_ITEST_MONGO_PASSWORD set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	args := []string{"exec", l.node(role), "mongosh", "--port", "27017", "--quiet", "--norc"}
	if l.mongoTLS {
		args = append(args, "--tls", "--tlsCAFile", "/etc/mongo-tls/ca.pem", "--tlsCertificateKeyFile", "/etc/mongo-tls/client.pem")
	}
	args = append(args, "-u", "svc_ai_ops_ro", "-p", l.password, "--authenticationDatabase", "admin", "--eval", script)
	out, err := exec.CommandContext(ctx, podman, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("mongosh on %s: %v\n%s", role, err, out)
	}
	var last string
	for line := range strings.SplitSeq(string(out), "\n") {
		if strings.TrimSpace(line) != "" {
			last = line
		}
	}
	return last
}

// ask runs a script on a lab node and reads what it printed into T.
func ask[T any](l *lab, t *testing.T, role, script string) T {
	t.Helper()
	var v T
	if err := bson.UnmarshalExtJSON([]byte(l.mongosh(t, role, script)), false, &v); err != nil {
		t.Fatalf("%s did not print extended JSON: %v", role, err)
	}
	return v
}

// field returns the value of name in a document, or nil.
func field(doc bson.D, name string) any {
	for _, e := range doc {
		if e.Key == name {
			return e.Value
		}
	}
	return nil
}

// sub returns the document at name, or an empty one.
func sub(doc bson.D, name string) bson.D {
	d, _ := field(doc, name).(bson.D)
	return d
}

// count reads an integer of any BSON width.
func count(v any) int {
	switch n := v.(type) {
	case int32:
		return int(n)
	case int64:
		return int(n)
	case float64:
		return int(n)
	}
	return 0
}

func sorted(ss []string) []string {
	out := slices.Clone(ss)
	slices.Sort(out)
	return out
}

func names(ss ...string) []string { return ss }

func without(ss []string, drop ...string) []string {
	return slices.DeleteFunc(slices.Clone(ss), func(s string) bool { return slices.Contains(drop, s) })
}

func toStrings(items []any) []string {
	out := make([]string, len(items))
	for i, item := range items {
		out[i] = str(item)
	}
	return out
}

func firstLines(s string, n int) string {
	lines := strings.Split(s, "\n")
	if len(lines) > n {
		lines = lines[:n]
	}
	return strings.Join(lines, "\n")
}

// --- the operational endpoints ---

func TestIntegrationEndpoints(t *testing.T) {
	base := strings.TrimSuffix(os.Getenv("MCP_ITEST_URL"), "/")
	if base == "" {
		t.Skip("MCP_ITEST_URL is not set: scripts/lab/lab.sh test <version> sets it")
	}
	get := func(path string) (int, string) {
		t.Helper()
		res, err := http.Get(base + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(body)
	}

	if status, body := get("/healthz"); status != http.StatusOK || body != "ok\n" {
		t.Errorf("healthz = %d %q", status, body)
	}

	// Until the first tool call created a MongoDB client, the server is
	// alive but not ready (SPEC.md §7.3).
	if status, body := get("/metrics"); status == http.StatusOK && counterValue(body, "mongodb_ops_mcp_client_pool_size") == "0" {
		status, body := get("/readyz")
		if status != http.StatusServiceUnavailable || !strings.Contains(body, "no mongodb client created yet") {
			t.Errorf("readyz before the first client = %d %q, want 503 naming the missing client", status, body)
		}
	}
	l := newLab(t)
	l.ok("resolve_server_topology", map[string]any{"server_name": l.node("rs-a")})
	if status, body := get("/readyz"); status != http.StatusOK || body != "ready\n" {
		t.Errorf("readyz = %d %q, want 200 ready: the CMDB is up and a MongoDB client exists", status, body)
	}

	// The probes answer GET only; anything else on their path is not routed
	// to the MCP endpoint.
	res, err := http.Post(base+"/healthz", "text/plain", strings.NewReader(""))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST /healthz = %d, want 405", res.StatusCode)
	}

	if status, body := get("/metrics"); status != http.StatusOK {
		t.Errorf("metrics = %d", status)
	} else {
		for _, want := range []string{
			"mongodb_ops_mcp_build_info",
			"mongodb_ops_mcp_tool_calls_total",
			"mongodb_ops_mcp_tool_duration_seconds_bucket",
			"mongodb_ops_mcp_cmdb_cache_lookups_total",
			"mongodb_ops_mcp_client_pool_size",
			"mongodb_ops_mcp_audit_written_total",
		} {
			if !strings.Contains(body, want) {
				t.Errorf("/metrics does not report %s:\n%s", want, firstLines(body, 12))
			}
		}
	}
}

// --- the catalog ---

func TestIntegrationCatalog(t *testing.T) {
	l := newLab(t)
	list, err := l.main.session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, tool := range list.Tools {
		got = append(got, tool.Name)
		if tool.Annotations == nil || !tool.Annotations.ReadOnlyHint {
			t.Errorf("%s: not annotated read-only", tool.Name)
		}
		if tool.OutputSchema == nil || tool.Description == "" {
			t.Errorf("%s: needs an output schema and a description", tool.Name)
		}
		var schema struct {
			Properties           map[string]property `json:"properties"`
			AdditionalProperties *bool               `json:"additionalProperties"`
		}
		raw, err := json.Marshal(tool.InputSchema)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &schema); err != nil {
			t.Fatalf("%s: input schema is not JSON: %v", tool.Name, err)
		}
		if schema.AdditionalProperties == nil || *schema.AdditionalProperties {
			t.Errorf("%s: the input schema accepts fields it does not define", tool.Name)
		}
		if _, ok := schema.Properties["server_name"]; !ok {
			t.Errorf("%s: has no server_name", tool.Name)
		}
		if tool.Name == "explain_query" {
			pipeline := schema.Properties["pipeline"]
			if pipeline.Type != "array" || pipeline.Items == nil || pipeline.Items.Type != "object" {
				t.Errorf("explain_query's pipeline is %s, want an array of objects", show(schema.Properties["pipeline"]))
			}
		}
	}
	want := names(
		"explain_query", "get_coll_stats", "get_collection_chunk_distribution", "get_current_op", "get_db_stats",
		"get_index_stats", "get_replset_config", "get_replset_status", "get_server_logs", "get_server_status",
		"get_sharding_overview", "list_collections", "list_databases", "resolve_server_topology",
	)
	if !slices.Equal(sorted(got), want) {
		t.Errorf("tools = %v", got)
	}

	// A tool that does not exist is a protocol error, not an envelope: there
	// is no call to audit.
	if _, err := l.main.session.CallTool(t.Context(), &mcp.CallToolParams{Name: "drop_database"}); err == nil {
		t.Error("a call to a tool that does not exist succeeded")
	}
}

type property struct {
	Type  any       `json:"type"` // a string, or an array for a union such as hint's
	Items *property `json:"items"`
}

// --- what the catalog promises, against real nodes ---

// The tools each node type serves: a replica-set member (or a config server,
// or a shard member), a mongos, and a standalone.
var (
	memberTools = names(
		"resolve_server_topology", "get_server_status", "get_server_logs", "get_replset_status",
		"get_replset_config", "list_databases", "list_collections", "get_db_stats", "get_coll_stats",
		"get_index_stats", "get_current_op", "explain_query",
	)
	standaloneTools = without(memberTools, "get_replset_status", "get_replset_config")
	mongosTools     = names(
		"resolve_server_topology", "get_server_status", "get_server_logs", "get_sharding_overview",
		"get_collection_chunk_distribution", "list_databases", "list_collections", "get_db_stats",
		"get_coll_stats", "get_index_stats", "get_current_op", "explain_query",
	)
	either = []string{"PRIMARY", "SECONDARY"}
)

func TestIntegrationTopology(t *testing.T) {
	l := newLab(t)
	tests := []struct {
		role       string
		nodeType   string
		live       []string // the live roles the node may report
		peers      bool
		arbiters   int // the arbiters its set lists
		tools      []string
		deployment string
		mode, tier string
	}{
		{"rs-a", "mongod", either, true, 1, memberTools, "lab-rs", "replica_set", "staging"},
		{"rs-b", "mongod", either, true, 1, memberTools, "lab-rs", "replica_set", "staging"},
		{"rs-arb", "arbiter", []string{"ARBITER"}, true, 1, names("resolve_server_topology"), "lab-rs", "replica_set", "staging"},
		{"s-a", "mongos", []string{"MONGOS"}, false, 0, mongosTools, "lab-sharded", "sharded", "prod"},
		{"s-b", "mongos", []string{"MONGOS"}, false, 0, mongosTools, "lab-sharded", "sharded", "prod"},
		{"cfg", "config_server", []string{"PRIMARY"}, true, 0, memberTools, "lab-sharded", "sharded", "prod"},
		{"sh1", "mongod", either, true, 0, memberTools, "lab-sharded", "sharded", "prod"},
		{"sh1-b", "mongod", []string{"SECONDARY"}, true, 0, memberTools, "lab-sharded", "sharded", "prod"},
		{"sh2", "mongod", either, true, 0, memberTools, "lab-sharded", "sharded", "prod"},
		{"sh2-b", "mongod", []string{"SECONDARY"}, true, 0, memberTools, "lab-sharded", "sharded", "prod"},
		{"solo", "mongod", []string{"STANDALONE"}, false, 0, standaloneTools, "lab-solo", "standalone", "dev"},
	}
	for _, tt := range tests {
		t.Run(tt.role, func(t *testing.T) {
			l := l.sub(t)
			name := l.node(tt.role)
			env := l.ok("resolve_server_topology", map[string]any{"server_name": name})
			server := l.obj(env.Data, "server")

			if role := str(server["role"]); !slices.Contains(tt.live, role) {
				t.Errorf("role = %q, want one of %v", role, tt.live)
			}
			if env.Meta.NodeType != tt.nodeType || env.Meta.DeploymentName != tt.deployment || env.Meta.EnvTier != tt.tier ||
				env.Meta.FQDN != name || env.Meta.Port != 27017 {
				t.Errorf("meta = %+v, want %s in deployment %s, %s tier", env.Meta, name, tt.deployment, tt.tier)
			}
			if env.Meta.ResolvedRole == nil || *env.Meta.ResolvedRole != str(server["role"]) {
				t.Errorf("resolved_role = %v, want the live role %q", env.Meta.ResolvedRole, server["role"])
			}
			if str(server["name"]) != name || str(server["fqdn"]) != name || num(server["port"]) != 27017 ||
				server["node_type"] != tt.nodeType || num(server["max_wire_version"]) == 0 {
				t.Errorf("server = %s", show(server))
			}

			deployment := l.obj(env.Data, "deployment")
			if deployment["name"] != tt.deployment || deployment["mode"] != tt.mode || deployment["env_tier"] != tt.tier {
				t.Errorf("deployment = %s", show(deployment))
			}

			_, hasPeers := env.Data["peers"]
			if hasPeers != tt.peers {
				t.Fatalf("peers present = %v, want %v: %s", hasPeers, tt.peers, show(env.Data))
			}
			if hasPeers {
				peers := l.obj(env.Data, "peers")
				if str(peers["set"]) != str(server["rs_name"]) || str(peers["primary"]) == "" || len(l.arr(peers, "hosts")) == 0 {
					t.Errorf("peers = %s", show(peers))
				}
				if arbiters := len(l.arr(peers, "arbiters")); arbiters != tt.arbiters {
					t.Errorf("arbiters = %s, want %d", show(peers["arbiters"]), tt.arbiters)
				}
			} else if _, listed := server["rs_name"]; listed {
				t.Errorf("a node outside a replica set lists no rs_name: %s", show(server))
			}

			if got := sorted(toStrings(l.arr(env.Data, "available_tools"))); !slices.Equal(got, sorted(tt.tools)) {
				t.Errorf("available_tools = %v", got)
			}

			// A name resolves as "host:port" too.
			env = l.ok("resolve_server_topology", map[string]any{"server_name": name + ":27017"})
			if env.Meta.ServerName != name+":27017" {
				t.Errorf("meta.server_name = %q, want the request echoed", env.Meta.ServerName)
			}
		})
	}
}

// TestIntegrationDeploymentRoutes: the deployment-scoped tools connect
// through the deployment whatever member of it the alert named.
func TestIntegrationDeploymentRoutes(t *testing.T) {
	l := newLab(t)
	for _, member := range []string{"cfg", "sh1-b", "sh2", "s-a"} {
		env := l.ok("get_db_stats", map[string]any{"server_name": l.node(member), "db_name": "labdb"})
		if env.Meta.ResolvedRole == nil || *env.Meta.ResolvedRole != "MONGOS" {
			t.Errorf("%s: resolved_role = %v, want MONGOS: a shard or config-server member never answers for itself", member, env.Meta.ResolvedRole)
		}
		if len(l.arr(env.Data, "per_shard")) != 2 {
			t.Errorf("%s: per_shard = %s", member, show(env.Data["per_shard"]))
		}
	}
	// The replica set's members answer through the set.
	env := l.ok("get_db_stats", map[string]any{"server_name": l.node("rs-b"), "db_name": "labdb"})
	if env.Meta.ResolvedRole != nil {
		t.Errorf("resolved_role = %q, want null for a replica-set route", *env.Meta.ResolvedRole)
	}
	if _, ok := env.Data["per_shard"]; ok {
		t.Error("a replica-set route reports no per_shard")
	}
	// A deployment-scoped tool on a replica set or a standalone route names
	// no single node behind the command (SPEC.md §6.1).
	env = l.ok("get_db_stats", map[string]any{"server_name": l.node("solo"), "db_name": "labdb"})
	if env.Meta.ResolvedRole != nil {
		t.Errorf("resolved_role = %q, want null for a standalone route", *env.Meta.ResolvedRole)
	}
}

// leastArgs is the smallest valid input of a tool for one server, so that a
// refusal comes from the server's capability table and not from the schema.
func leastArgs(tool, server string) map[string]any {
	args := map[string]any{"server_name": server}
	switch tool {
	case "get_db_stats", "list_collections":
		args["db_name"] = "labdb"
	case "get_coll_stats", "get_index_stats":
		args["db_name"], args["collection_name"] = "labdb", "c"
	case "get_collection_chunk_distribution":
		args["namespace"] = "labdb.c"
	case "explain_query":
		args["db_name"], args["collection_name"], args["operation_type"] = "labdb", "c", "find"
	}
	return args
}

// TestIntegrationRefusals is the capability table of SPEC.md §2.2 against
// real nodes: what a node type does not serve is refused before any
// connection, with a TOOL_NOT_APPLICABLE that says where to go instead.
func TestIntegrationRefusals(t *testing.T) {
	l := newLab(t)
	sharding := names("get_sharding_overview", "get_collection_chunk_distribution")
	replication := names("get_replset_status", "get_replset_config")

	t.Run("an arbiter answers hello and nothing else", func(t *testing.T) {
		l := l.sub(t)
		// Every tool of the catalog but the one every node serves.
		for _, tool := range without(append(slices.Clone(memberTools), mongosTools...), "resolve_server_topology") {
			env := l.fails(tool, leastArgs(tool, l.node("rs-arb")), envelope.ToolNotApplicable)
			if !strings.Contains(env.Error.Message, "arbiter") {
				t.Errorf("%s: the refusal does not say why: %q", tool, env.Error.Message)
			}
		}
	})
	t.Run("the sharding tools need a mongos", func(t *testing.T) {
		l := l.sub(t)
		{
			for member, want := range map[string]string{"rs-a": "lab-rs", "cfg": "lab-sharded", "sh1": "lab-sharded", "solo": "lab-solo"} {
				for _, tool := range sharding {
					env := l.fails(tool, leastArgs(tool, l.node(member)), envelope.ToolNotApplicable)
					if !strings.Contains(env.Error.Message, want) {
						t.Errorf("%s on %s: the refusal does not name the deployment: %q", tool, member, env.Error.Message)
					}
				}
			}
			// A member of a sharded deployment is pointed at its mongos; a
			// node outside one is told there is none to ask.
			env := l.fails("get_sharding_overview", leastArgs("get_sharding_overview", l.node("sh1")), envelope.ToolNotApplicable)
			if !strings.Contains(env.Error.Message, "mongos") {
				t.Errorf("the refusal does not say where to go: %q", env.Error.Message)
			}
			env = l.fails("get_sharding_overview", leastArgs("get_sharding_overview", l.node("rs-a")), envelope.ToolNotApplicable)
			if strings.Contains(env.Error.Message, "sharded deployment") {
				t.Errorf("a replica set is called a sharded deployment: %q", env.Error.Message)
			}
		}
	})
	t.Run("the replication tools need a member", func(t *testing.T) {
		l := l.sub(t)
		for _, member := range []string{"s-a", "solo"} {
			for _, tool := range replication {
				env := l.fails(tool, leastArgs(tool, l.node(member)), envelope.ToolNotApplicable)
				if !strings.Contains(env.Error.Message, "replica set") && !strings.Contains(env.Error.Message, "needs a member") {
					t.Errorf("%s on %s: the refusal says %q", tool, member, env.Error.Message)
				}
			}
		}
	})
	t.Run("everything else is served where the table says so", func(t *testing.T) {
		l := l.sub(t)
		for _, member := range []string{"rs-a", "cfg", "sh1-b", "solo", "s-a"} {
			l.ok("get_server_status", map[string]any{"server_name": l.node(member)})
			l.ok("get_server_logs", map[string]any{"server_name": l.node(member), "tail_lines": 2})
			l.ok("get_current_op", map[string]any{"server_name": l.node(member), "limit": 1})
			l.ok("explain_query", leastArgs("explain_query", l.node(member)))
		}
	})
}

// --- active operations ---

// TestIntegrationCurrentOp: lab.sh starts a bounded sleep on both data
// members of rs0 just before the tests, so the operation is there to be
// found on whichever is primary.
func TestIntegrationCurrentOp(t *testing.T) {
	l := newLab(t)
	const isSleep = "sleep admin" // a command on admin; $currentOp reports its ns as admin.$cmd
	var ops []any
	for range 30 {
		env := l.ok("get_current_op", map[string]any{"server_name": l.node("rs-a"), "min_secs_running": 0, "limit": 100})
		ops = l.arr(env.Data, "ops")
		if slices.ContainsFunc(ops, func(op any) bool {
			m, _ := op.(map[string]any)
			return m["command_summary"] == isSleep
		}) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	found := false
	l.each(ops, func(_ int, op map[string]any) {
		for key := range op {
			if !slices.Contains([]string{"opid", "secs_running", "op", "ns", "command_summary", "waitingForLock",
				"planSummary", "client", "appName", "shard"}, key) {
				t.Errorf("an operation carries %q, which is not in the tool's list: %s", key, show(op))
			}
		}
		if op["command_summary"] == isSleep {
			found = true
			if op["op"] != "command" || op["ns"] != "admin.$cmd" || num(op["secs_running"]) < 0 {
				t.Errorf("the sleep operation = %s", show(op))
			}
		}
	})
	if !found {
		t.Fatalf("the sleep operation was not reported: %s", show(ops))
	}
	env := l.ok("get_current_op", map[string]any{"server_name": l.node("rs-a"), "min_secs_running": 0, "limit": 100})
	if filters := l.obj(env.Data, "filters"); filters["min_secs_running"] != float64(0) || filters["active_only"] != true || num(env.Data["limit"]) != 100 {
		t.Errorf("filters = %s, limit = %v", show(filters), env.Data["limit"])
	}
	// Fewer than asked for: the limit is the find's.
	env = l.ok("get_current_op", map[string]any{"server_name": l.node("rs-a"), "limit": 1})
	if n := len(l.arr(env.Data, "ops")); n > 1 {
		t.Errorf("limit 1 returned %d operations", n)
	}
	// Against a mongos the shards' operations are reported; localOps is a
	// mongos-only switch.
	l.ok("get_current_op", map[string]any{"server_name": l.node("s-a"), "mongos_local_only": true})
	l.fails("get_current_op", map[string]any{"server_name": l.node("rs-a"), "mongos_local_only": true}, envelope.InvalidArgument)
	l.fails("get_current_op", map[string]any{"server_name": l.node("rs-a"), "limit": 101}, envelope.InvalidArgument)
}

// --- server status ---

func TestIntegrationServerStatus(t *testing.T) {
	l := newLab(t)
	groups := names("connections", "opcounters", "queues", "memory", "cache", "latency", "asserts", "flow_control", "replication")

	t.Run("a replica-set member reports every default group", func(t *testing.T) {
		l := l.sub(t)
		env := l.ok("get_server_status", map[string]any{"server_name": l.node("rs-a")})
		if !strings.HasPrefix(str(env.Data["version"]), l.version+".") || str(env.Data["process"]) != "mongod" {
			t.Errorf("version = %v, process = %v, want %s.x mongod", env.Data["version"], env.Data["process"], l.version)
		}
		if missing := l.arr(env.Data, "missing_sections"); len(missing) != 0 {
			t.Errorf("missing_sections = %v", missing)
		}
		sections := l.obj(env.Data, "sections")
		for _, group := range groups {
			if sections[group] == nil {
				t.Errorf("group %s is absent", group)
			}
		}
		if conn := l.obj(l.obj(sections, "connections"), "connections"); num(conn["current"]) < 1 {
			t.Errorf("connections = %s", show(conn))
		}
		// 7.0 reports the tickets under wiredTiger; 8.0 moved them to
		// queues.execution, and the key follows the server.
		queues := l.obj(sections, "queues")
		if l.major() == "7" {
			if queues["wiredTiger.concurrentTransactions.read.available"] == nil || queues["queues.execution.read.available"] != nil {
				t.Errorf("queues = %s", show(queues))
			}
		} else if queues["queues.execution.read.available"] == nil || queues["queues.execution.write.available"] == nil {
			t.Errorf("queues = %s", show(queues))
		}
		cache := l.obj(l.obj(sections, "cache"), "wiredTiger.cache")
		if num(cache["bytes currently in the cache"]) <= 0 || num(cache["maximum bytes configured"]) <= 0 {
			t.Errorf("cache = %s", show(cache))
		}
		memory := l.obj(sections, "memory")
		if num(l.obj(memory, "mem")["resident"]) <= 0 || memory["extra_info.page_faults"] == nil {
			t.Errorf("memory = %s", show(memory))
		}
	})

	t.Run("a mongos reports what it has and names what it lacks", func(t *testing.T) {
		l := l.sub(t)
		env := l.ok("get_server_status", map[string]any{"server_name": l.node("s-a")})
		if str(env.Data["process"]) != "mongos" {
			t.Errorf("process = %v", env.Data["process"])
		}
		sections := l.obj(env.Data, "sections")
		for _, group := range names("connections", "opcounters", "latency") {
			if sections[group] == nil {
				t.Errorf("group %s is absent", group)
			}
		}
		// Every default group is either reported or named as missing. A mongos
		// has no WiredTiger cache, and what else it lacks depends on the
		// version: 9.0 reports no globalLock either.
		missing := toStrings(l.arr(env.Data, "missing_sections"))
		for _, group := range groups {
			if _, has := sections[group]; !has && !slices.Contains(missing, group) {
				t.Errorf("group %s is neither reported nor named as missing: %v", group, missing)
			}
		}
		if _, ok := sections["cache"]; ok || !slices.Contains(missing, "cache") {
			t.Errorf("cache: sections = %v, missing_sections = %v", sections["cache"], missing)
		}
		// Read and write tickets belong to a mongod: a mongos has no
		// queues.execution, on 8.0 and 9.0 as on 7.0.
		if queues, ok := sections["queues"].(map[string]any); ok && queues["queues.execution.read.available"] != nil {
			t.Errorf("queues = %s", show(queues))
		}
	})

	t.Run("a dotted path selects one part of the reply", func(t *testing.T) {
		l := l.sub(t)
		env := l.ok("get_server_status", map[string]any{"server_name": l.node("rs-a"), "sections": []any{"metrics.operation"}})
		if len(l.arr(env.Data, "missing_sections")) != 0 {
			t.Errorf("missing_sections = %v", env.Data["missing_sections"])
		}
		operation := l.obj(l.obj(env.Data, "sections"), "metrics.operation")
		if num(operation["scanAndOrder"]) < 0 || num(operation["writeConflicts"]) < 0 {
			t.Errorf("metrics.operation = %s", show(operation))
		}
		// A path the node does not have is reported, not returned empty.
		env = l.ok("get_server_status", map[string]any{"server_name": l.node("rs-a"), "sections": []any{"no.such.path"}})
		if missing := l.arr(env.Data, "missing_sections"); len(missing) != 1 || missing[0] != "no.such.path" || len(env.Warnings) == 0 {
			t.Errorf("missing_sections = %v, warnings = %v", missing, env.Warnings)
		}
	})

	t.Run("an arbiter is not asked", func(t *testing.T) {
		l := l.sub(t)
		l.fails("get_server_status", map[string]any{"server_name": l.node("rs-arb")}, envelope.ToolNotApplicable)
	})
}

// --- server logs ---

// TestIntegrationServerLogs runs a slow query first, so that there is a
// slow-query entry whose statement text must not come back.
func TestIntegrationServerLogs(t *testing.T) {
	l := newLab(t)
	primary := l.rsPrimary(t)
	l.slowQuery(t, primary)
	primary = l.node(primary)

	env := l.ok("get_server_logs", map[string]any{
		"server_name": primary, "filter_pattern": "slow query", "min_severity": "I", "tail_lines": 3,
	})
	if lines := l.arr(env.Data, "lines"); len(lines) == 0 {
		t.Fatalf("the slow query left no log entry: %s", show(env.Data))
	} else {
		line := l.doc(lines[0])
		if num(line["id"]) != 51803 || line["s"] != "I" || line["msg"] != "Slow query" || str(line["c"]) == "" || str(line["t"]) == "" {
			t.Errorf("line = %s", show(line))
		}
		attr := str(line["attr"])
		if !strings.Contains(attr, `"type":"command"`) {
			t.Errorf("attr = %s", attr)
		}
		for _, statement := range []string{`"command":`, `"originatingCommand":`} {
			if strings.Contains(attr, statement) {
				t.Errorf("the slow-query entry carries the statement text (%s): %s", statement, attr)
			}
		}
		if env.Data["log_name"] != "global" || num(env.Data["returned_lines"]) != float64(len(lines)) || num(env.Data["lines_in_buffer"]) < float64(len(lines)) {
			t.Errorf("data = %s", show(env.Data))
		}
	}

	// The severity filter runs before the pattern's tail is taken.
	env = l.ok("get_server_logs", map[string]any{"server_name": primary, "filter_pattern": "slow query", "min_severity": "W"})
	if num(env.Data["matched_lines"]) != 0 || num(env.Data["returned_lines"]) != 0 || len(l.arr(env.Data, "lines")) != 0 {
		t.Errorf("a slow query is severity I: %s", show(env.Data))
	}

	// Newest first, and the tail is the newest matching lines.
	env = l.ok("get_server_logs", map[string]any{
		"server_name": primary, "filter_pattern": "connection accepted", "min_severity": "I", "tail_lines": 2,
	})
	lines := l.arr(env.Data, "lines")
	if len(lines) != 2 || num(env.Data["matched_lines"]) < 2 || num(env.Data["returned_lines"]) != 2 {
		t.Fatalf("data = %s", show(env.Data))
	}
	l.each(lines, func(i int, line map[string]any) {
		if !strings.EqualFold(str(line["msg"]), "Connection accepted") {
			t.Errorf("line %d = %s", i, show(line))
		}
	})
	if newest, older := str(l.doc(lines[0])["t"]), str(l.doc(lines[1])["t"]); newest < older {
		t.Errorf("lines are not newest first: %s before %s", newest, older)
	}
	if matched := num(env.Data["matched_lines"]); matched > 2 && len(env.Warnings) == 0 {
		t.Errorf("the tail dropped %v matching lines without a warning", matched-2)
	}

	// startupWarnings exists only when startup produced warnings: either
	// answer is a successful envelope.
	env = l.ok("get_server_logs", map[string]any{"server_name": primary, "log_name": "startupWarnings", "min_severity": "I"})
	if env.Data["log_name"] != "startupWarnings" {
		t.Errorf("data = %s", show(env.Data))
	}
}

// rsPrimary returns the role of rs0's primary, which is the name lab.sh gave
// its container.
func (l *lab) rsPrimary(t *testing.T) string {
	t.Helper()
	for _, role := range []string{"rs-a", "rs-b"} {
		hello := ask[bson.D](l, t, role, `const h = db.hello(); print(EJSON.stringify({me: h.me, primary: h.isWritablePrimary}))`)
		if field(hello, "primary") == true {
			return role
		}
	}
	t.Fatal("no data member of rs0 reports as the primary")
	return ""
}

// slowQuery runs a find on labdb.c that takes about a second on the node
// named by role, so that the node logs it as a slow query. It is bounded by
// its own maxTimeMS.
func (l *lab) slowQuery(t *testing.T, role string) {
	t.Helper()
	filter, _ := json.Marshal(slowFilter(10000))
	reply := ask[bson.D](l, t, role, fmt.Sprintf(`
		const started = Date.now();
		const n = db.getSiblingDB("labdb").c.find(%s, {_id: 1}).maxTimeMS(10000).itcount();
		print(EJSON.stringify({n: n, ms: Date.now() - started}));`, filter))
	ms := count(field(reply, "ms"))
	t.Logf("the slow query matched %d documents in %d ms", count(field(reply, "n")), ms)
	if ms < 200 || ms > 9000 {
		t.Errorf("the query took %d ms: over the 100 ms slow-query line and under its 10 s limit is what it is for", ms)
	}
}

// --- replication ---

func TestIntegrationReplication(t *testing.T) {
	l := newLab(t)
	status := l.ok("get_replset_status", map[string]any{"server_name": l.node("rs-a")})
	if status.Data["set"] != "rs0" || status.Data["primary"] == nil || status.Data["date"] == nil {
		t.Fatalf("status = %s", show(status.Data))
	}
	primary := str(status.Data["primary"])
	members := l.arr(status.Data, "members")
	if len(members) != 3 {
		t.Fatalf("members = %s", show(members))
	}
	l.each(members, func(_ int, m map[string]any) {
		state, lag := str(m["stateStr"]), m["lag_seconds"]
		switch state {
		case "PRIMARY":
			if str(m["name"]) != primary || lag != nil {
				t.Errorf("primary %s: name = %v, lag = %v", primary, m["name"], lag)
			}
		case "SECONDARY":
			if _, ok := lag.(float64); !ok {
				t.Errorf("%s: lag = %v, want a number", m["name"], lag)
			}
			if m["optimeDate"] == nil || m["syncSourceHost"] == nil {
				t.Errorf("%s = %s", m["name"], show(m))
			}
		case "ARBITER":
			if lag != nil {
				t.Errorf("arbiter: lag = %v, want null", lag)
			}
		default:
			t.Errorf("unexpected state %s", state)
		}
		if num(m["health"]) != 1 || num(m["uptime"]) <= 0 {
			t.Errorf("%s = %s", m["name"], show(m))
		}
	})
	if num(status.Data["term"]) < 1 {
		t.Errorf("term = %v", status.Data["term"])
	}

	// A secondary answers with its own view of the same set.
	for _, member := range []string{"rs-a", "rs-b"} {
		env := l.ok("get_replset_status", map[string]any{"server_name": l.node(member)})
		if env.Data["set"] != "rs0" || str(env.Data["primary"]) != primary {
			t.Errorf("%s: set/primary = %v/%v", member, env.Data["set"], env.Data["primary"])
		}
	}

	config := l.ok("get_replset_config", map[string]any{"server_name": l.node("rs-b")})
	if config.Data["set"] != "rs0" || num(config.Data["version"]) < 1 {
		t.Errorf("config = %s", show(config.Data))
	}
	cfgMembers := l.arr(config.Data, "members")
	if len(cfgMembers) != 3 {
		t.Fatalf("members = %s", show(cfgMembers))
	}
	l.each(cfgMembers, func(_ int, m map[string]any) {
		if str(m["host"]) == "" || m["arbiter_only"] == nil || m["priority"] == nil || m["votes"] == nil || m["hidden"] == nil {
			t.Errorf("member = %s", show(m))
		}
	})
	settings := l.obj(config.Data, "settings")
	for _, key := range []string{"chaining_allowed", "heartbeat_interval_ms", "heartbeat_timeout_secs", "election_timeout_ms"} {
		if settings[key] == nil {
			t.Errorf("settings.%s is absent: %s", key, show(settings))
		}
	}
	for _, raw := range []string{"chainingAllowed", "heartbeatIntervalMillis"} {
		if settings[raw] != nil {
			t.Errorf("settings.%s came back under its server name: %s", raw, show(settings))
		}
	}

	// The config server and the shards answer as replica sets too.
	for _, member := range []string{"cfg", "sh1", "sh2-b"} {
		env := l.ok("get_replset_status", map[string]any{"server_name": l.node(member)})
		if str(env.Data["set"]) != strings.SplitN(member, "-", 2)[0] {
			t.Errorf("%s: set = %v", member, env.Data["set"])
		}
	}
}

// --- sharding ---

func TestIntegrationSharding(t *testing.T) {
	l := newLab(t)
	overview := l.ok("get_sharding_overview", map[string]any{"server_name": l.node("s-a")})
	if shards := l.arr(overview.Data, "shards"); len(shards) != 2 {
		t.Errorf("shards = %s", show(shards))
	} else {
		l.each(shards, func(_ int, shard map[string]any) {
			if str(shard["name"]) == "" || str(shard["host"]) == "" || shard["tags"] == nil {
				t.Errorf("shard = %s", show(shard))
			}
		})
		// sh1 carries the zone the lab set.
		var tags []string
		l.each(shards, func(_ int, shard map[string]any) {
			if shard["name"] == "sh1" {
				tags = toStrings(l.arr(shard, "tags"))
			}
		})
		if !slices.Equal(tags, []string{"zoneA"}) {
			t.Errorf("sh1's tags = %v", tags)
		}
	}
	mongoses := l.arr(overview.Data, "mongos")
	if len(mongoses) != 2 {
		t.Errorf("mongos = %s: both mongos must have registered", show(mongoses))
	}
	l.each(mongoses, func(_ int, m map[string]any) {
		if _, ok := m["last_ping_seconds"].(float64); !ok {
			t.Errorf("mongos entry has no last_ping_seconds: %s", show(m))
		}
		if !strings.HasPrefix(str(m["version"]), l.version+".") || m["up"] == nil || m["up"] == false {
			t.Errorf("mongos entry = %s", show(m))
		}
	})
	balancer := l.obj(overview.Data, "balancer")
	if balancer["mode"] == nil || balancer["in_balancer_round"] == nil || balancer["num_balancer_rounds"] == nil {
		t.Errorf("balancer = %s", show(balancer))
	}
	var labdb map[string]any
	l.each(l.arr(overview.Data, "databases"), func(_ int, db map[string]any) {
		if db["name"] == "labdb" {
			labdb = db
		}
	})
	if labdb == nil || num(labdb["sharded_collections"]) != 1 || labdb["primary"] == nil {
		t.Errorf("labdb = %s", show(labdb))
	}
	// Every sharded collection of the cluster counts, config.system.sessions
	// among them.
	if total := num(overview.Data["sharded_collections"]); total < num(labdb["sharded_collections"]) {
		t.Errorf("sharded_collections = %v, labdb alone has %v", total, labdb["sharded_collections"])
	}

	dist := l.ok("get_collection_chunk_distribution", map[string]any{
		"server_name": l.node("s-b"), "namespace": "labdb.c_sharded", "include_chunk_ranges": true, "max_ranges": 3,
	})
	if dist.Data["sharded"] != true || dist.Data["unique"] != false || str(dist.Data["uuid"]) == "" {
		t.Errorf("distribution = %s", show(dist.Data))
	}
	if key := l.obj(dist.Data, "key"); len(key) != 1 || num(key["sk"]) != 1 {
		t.Errorf("key = %s", show(key))
	}
	// Seven splits of the key range made eight chunks, and the balancer may
	// have split or moved some since; one chunk is flagged jumbo by the lab.
	if total, jumbo := num(dist.Data["total_chunks"]), num(dist.Data["jumbo_chunks"]); total < 8 || jumbo != 1 {
		t.Errorf("total_chunks = %v, jumbo_chunks = %v, want at least 8 and 1", total, jumbo)
	}
	sum, percent := 0.0, 0.0
	l.each(l.arr(dist.Data, "shards"), func(_ int, shard map[string]any) {
		sum += num(shard["chunks"])
		percent += num(shard["percent"])
		if shard["jumbo_chunks"] == nil || str(shard["shard"]) == "" {
			t.Errorf("shard entry = %s", show(shard))
		}
	})
	if sum != num(dist.Data["total_chunks"]) || percent < 99.9 || percent > 100.1 {
		t.Errorf("shards = %s", show(dist.Data["shards"]))
	}
	zones := l.arr(dist.Data, "zones")
	if len(zones) != 1 {
		t.Fatalf("zones = %s", show(zones))
	}
	if zone := l.doc(zones[0]); zone["zone"] != "zoneA" || num(l.obj(zone, "min")["sk"]) != 0 || num(l.obj(zone, "max")["sk"]) != 5000 {
		t.Errorf("zone = %s", show(zone))
	}
	if ranges := l.arr(dist.Data, "chunk_ranges"); len(ranges) != 3 {
		t.Errorf("chunk_ranges = %d entries, want max_ranges", len(ranges))
	}
	// Without the switch no ranges travel.
	if _, ok := l.ok("get_collection_chunk_distribution", map[string]any{
		"server_name": l.node("s-a"), "namespace": "labdb.c_sharded",
	}).Data["chunk_ranges"]; ok {
		t.Error("chunk_ranges came back unasked")
	}
	onlyJumbo := l.ok("get_collection_chunk_distribution", map[string]any{
		"server_name": l.node("s-a"), "namespace": "labdb.c_sharded", "only_jumbo_chunks": true,
	})
	if num(onlyJumbo.Data["total_chunks"]) != 1 || num(onlyJumbo.Data["jumbo_chunks"]) != 1 {
		t.Errorf("only_jumbo_chunks = %s", show(onlyJumbo.Data))
	}

	// The counts are the config server's.
	groups := ask[bson.A](l, t, "s-a", `
		const config = db.getSiblingDB("config");
		const coll = config.collections.findOne({_id: "labdb.c_sharded"}, {uuid: 1});
		print(EJSON.stringify(config.chunks.aggregate([
			{$match: {uuid: coll.uuid}},
			{$group: {_id: {jumbo: {$ifNull: ["$jumbo", false]}}, n: {$sum: 1}}},
		]).toArray()));`)
	var truth [2]int // total, jumbo
	for _, group := range groups {
		doc, _ := group.(bson.D)
		n := count(field(doc, "n"))
		truth[0] += n
		if jumbo, _ := field(sub(doc, "_id"), "jumbo").(bool); jumbo {
			truth[1] += n
		}
	}
	if truth[0] == 0 || num(dist.Data["total_chunks"]) != float64(truth[0]) || num(dist.Data["jumbo_chunks"]) != float64(truth[1]) {
		t.Errorf("tool reports %v chunks and %v jumbo; config.chunks holds %d and %d",
			dist.Data["total_chunks"], dist.Data["jumbo_chunks"], truth[0], truth[1])
	}

	// A collection that is not sharded says so instead of counting zero.
	unsharded := l.ok("get_collection_chunk_distribution", map[string]any{
		"server_name": l.node("s-a"), "namespace": "labdb.c_unsharded",
	})
	if unsharded.Data["sharded"] != false || len(unsharded.Warnings) == 0 {
		t.Errorf("an unsharded collection: %s %v", show(unsharded.Data), unsharded.Warnings)
	}
}

// --- statistics ---

func TestIntegrationStatistics(t *testing.T) {
	l := newLab(t)
	t.Run("dbStats", func(t *testing.T) {
		l := l.sub(t)
		sharded := l.ok("get_db_stats", map[string]any{"server_name": l.node("s-a"), "db_name": "labdb"})
		if sharded.Data["exists"] != true || num(sharded.Data["scale"]) != 1048576 {
			t.Errorf("dbStats = %s", show(sharded.Data))
		}
		// c_sharded's 40000 documents and c_unsharded's 20000, summed over
		// the shards that hold the database. A sharded collection counts once
		// on every shard that holds it: two on sh1, one on sh2. The objects
		// can exceed the documents: a shard counts the copy of a chunk it
		// gave away until it deletes it.
		if num(sharded.Data["objects"]) < 60000 || num(sharded.Data["collections"]) != 3 {
			t.Errorf("dbStats = %s", show(sharded.Data))
		}
		for _, field := range []string{"dataSize", "storageSize", "indexes", "indexSize"} {
			if sharded.Data[field] == nil {
				t.Errorf("dbStats lacks %s: %s", field, show(sharded.Data))
			}
		}
		l.each(l.arr(sharded.Data, "per_shard"), func(_ int, entry map[string]any) {
			if str(entry["shard"]) == "" || str(entry["host"]) == "" || entry["objects"] == nil {
				t.Errorf("per_shard entry = %s", show(entry))
			}
		})
		plain := l.ok("get_db_stats", map[string]any{"server_name": l.node("s-a"), "db_name": "plaindb", "scale": 1})
		if num(plain.Data["scale"]) != 1 || num(plain.Data["objects"]) != 5000 {
			t.Errorf("plaindb = %s", show(plain.Data))
		}
		// Through mongos every dbStats reply names the shard that answered:
		// one, for a database that is not sharded.
		l.each(l.arr(plain.Data, "per_shard"), func(_ int, entry map[string]any) {
			if str(entry["shard"]) == "" || entry["objects"] == nil {
				t.Errorf("per_shard entry = %s", show(entry))
			}
		})
		missing := l.ok("get_db_stats", map[string]any{"server_name": l.node("rs-a"), "db_name": "no_such_db"})
		if missing.Data["exists"] != false || len(missing.Warnings) == 0 {
			t.Errorf("a missing database: %s %v", show(missing.Data), missing.Warnings)
		}
	})

	t.Run("collStats", func(t *testing.T) {
		l := l.sub(t)
		sharded := l.ok("get_coll_stats", map[string]any{
			"server_name": l.node("s-a"), "db_name": "labdb", "collection_name": "c_sharded", "scale": 1,
		})
		// mongos counts 40000 documents: it leaves out the copy a shard
		// keeps of a chunk it gave away, which the storage statistics still
		// count on that shard.
		logical := count(field(ask[bson.D](l, t, "s-a",
			`print(EJSON.stringify({n: db.getSiblingDB("labdb").c_sharded.countDocuments({})}))`), "n"))
		total := l.obj(sharded.Data, "total")
		if logical != 40000 || num(total["count"]) < float64(logical) || total["ns"] != "labdb.c_sharded" || total["capped"] != false {
			t.Errorf("total = %s, mongos counts %d", show(total), logical)
		}
		if extra := num(total["count"]) - float64(logical); extra > 0 {
			t.Logf("the shards hold %v documents more than mongos counts: a copy not deleted yet", extra)
		}
		// _id_, the shard key, a and (b, c).
		if num(total["nindexes"]) != 4 || len(l.obj(total, "indexSizes")) != 4 {
			t.Errorf("total = %s", show(total))
		}
		shards := l.arr(sharded.Data, "shards")
		if len(shards) != 2 {
			t.Fatalf("shards = %s", show(shards))
		}
		sum := 0.0
		l.each(shards, func(_ int, entry map[string]any) {
			if str(entry["shard"]) == "" || str(entry["host"]) == "" {
				t.Errorf("shard entry = %s", show(entry))
			}
			sum += num(entry["count"])
		})
		if sum != num(total["count"]) {
			t.Errorf("the shards hold %v documents, the total says %v", sum, total["count"])
		}
		direct := l.ok("get_coll_stats", map[string]any{
			"server_name": l.node("rs-b"), "db_name": "labdb", "collection_name": "c", "scale": 1,
		})
		if num(l.obj(direct.Data, "total")["count"]) != 20000 {
			t.Errorf("total = %s", show(direct.Data["total"]))
		}
		if _, ok := direct.Data["shards"]; ok {
			t.Error("a replica-set route reports no shards")
		}
		missing := l.ok("get_coll_stats", map[string]any{
			"server_name": l.node("s-a"), "db_name": "labdb", "collection_name": "no_such_coll",
		})
		if missing.Data["exists"] != false || len(missing.Warnings) == 0 {
			t.Errorf("a missing collection: %s %v", show(missing.Data), missing.Warnings)
		}
	})

	t.Run("indexStats", func(t *testing.T) {
		l := l.sub(t)
		env := l.ok("get_index_stats", map[string]any{
			"server_name": l.node("s-a"), "db_name": "labdb", "collection_name": "c_unsharded",
		})
		indexes := l.arr(env.Data, "indexes")
		var names, used []string
		last := -1.0
		l.each(indexes, func(_ int, m map[string]any) {
			names = append(names, str(m["name"]))
			if ops := num(m["ops_count"]); ops < last {
				t.Errorf("not sorted by usage: %s", show(indexes))
			}
			last = num(m["ops_count"])
			if num(m["ops_count"]) > 0 {
				used = append(used, str(m["name"]))
			}
			if m["since"] == nil || m["host"] == nil || m["shard"] == nil || l.obj(m, "key") == nil {
				t.Errorf("entry = %s", show(m))
			}
		})
		if !slices.Equal(sorted(names), []string{"_id_", "a_1", "b_1_c_1"}) {
			t.Errorf("indexes = %v", names)
		}
		// The lab ran one indexed find on a: the (b, c) index is unused.
		if !slices.Contains(used, "a_1") || slices.Contains(used, "b_1_c_1") {
			t.Errorf("used indexes = %v", used)
		}
		missing := l.ok("get_index_stats", map[string]any{
			"server_name": l.node("s-a"), "db_name": "labdb", "collection_name": "no_such_coll",
		})
		if missing.Data["exists"] != false {
			t.Errorf("a missing collection: %s", show(missing.Data))
		}
	})
}

// TestIntegrationListing: the two listing tools on every route. The service
// account holds clusterMonitor and read on labdb alone, so plaindb through
// mongos is where only authorizedCollections lets it list at all.
func TestIntegrationListing(t *testing.T) {
	l := newLab(t)
	// listed returns the name of every entry of a data array.
	listed := func(l *lab, env envelope.Envelope, key string) []string {
		l.t.Helper()
		var out []string
		l.each(l.arr(env.Data, key), func(_ int, m map[string]any) { out = append(out, str(m["name"])) })
		return out
	}

	t.Run("list_databases", func(t *testing.T) {
		t.Run("through mongos, from any member of the sharded deployment", func(t *testing.T) {
			l := l.sub(t)
			for _, member := range []string{"s-a", "s-b", "cfg", "sh1-b", "sh2"} {
				env := l.ok("list_databases", map[string]any{"server_name": l.node(member)})
				if env.Meta.ResolvedRole == nil || *env.Meta.ResolvedRole != "MONGOS" {
					t.Errorf("%s: resolved_role = %v, want MONGOS", member, env.Meta.ResolvedRole)
				}
				got := listed(l, env, "databases")
				// mongos leaves local out: it belongs to each shard.
				if !slices.Contains(got, "labdb") || !slices.Contains(got, "plaindb") || slices.Contains(got, "local") {
					t.Errorf("%s: databases = %v", member, got)
				}
				if !slices.IsSorted(got) {
					t.Errorf("%s: not sorted by name: %v", member, got)
				}
				l.each(l.arr(env.Data, "databases"), func(_ int, entry map[string]any) {
					// Through mongos a database carries its size per shard.
					if _, has := entry["shards"].(map[string]any); num(entry["sizeOnDisk"]) <= 0 || !has {
						t.Errorf("%s: entry = %s", member, show(entry))
					}
				})
				if num(env.Data["totalSize"]) <= 0 {
					t.Errorf("%s: totalSize = %v", member, env.Data["totalSize"])
				}
			}
		})

		t.Run("through the replica set and the standalone", func(t *testing.T) {
			l := l.sub(t)
			for _, member := range []string{"rs-a", "rs-b", "solo"} {
				env := l.ok("list_databases", map[string]any{"server_name": l.node(member)})
				if env.Meta.ResolvedRole != nil {
					t.Errorf("%s: resolved_role = %v, want none: the route names no single node", member, *env.Meta.ResolvedRole)
				}
				got := listed(l, env, "databases")
				if !slices.Contains(got, "labdb") || !slices.Contains(got, "local") || slices.Contains(got, "plaindb") {
					t.Errorf("%s: databases = %v", member, got)
				}
				l.each(l.arr(env.Data, "databases"), func(_ int, entry map[string]any) {
					if _, has := entry["shards"]; has || num(entry["sizeOnDisk"]) <= 0 {
						t.Errorf("%s: entry = %s, want one size and no per-shard breakdown", member, show(entry))
					}
				})
			}
		})

		t.Run("a pattern keeps the matching names", func(t *testing.T) {
			l := l.sub(t)
			env := l.ok("list_databases", map[string]any{"server_name": l.node("s-a"), "name_pattern": "^lab", "target_primary": true})
			if got := listed(l, env, "databases"); !slices.Equal(got, []string{"labdb"}) {
				t.Errorf("databases = %v", got)
			}
			if _, has := env.Data["totalSize"]; has {
				t.Error("totalSize sums every database, so it is left out with a pattern")
			}
		})

		t.Run("a pattern RE2 rejects", func(t *testing.T) {
			l := l.sub(t)
			l.fails("list_databases", map[string]any{"server_name": l.node("s-a"), "name_pattern": "(unclosed"}, envelope.InvalidArgument)
		})
	})

	t.Run("list_collections", func(t *testing.T) {
		t.Run("the database the account may read, on every route", func(t *testing.T) {
			l := l.sub(t)
			for _, tt := range []struct {
				member string
				want   []string
			}{
				{"s-a", []string{"c_sharded", "c_unsharded"}},
				{"sh1", []string{"c_sharded", "c_unsharded"}},
				{"rs-b", []string{"c"}},
				{"solo", []string{"c"}},
			} {
				env := l.ok("list_collections", map[string]any{"server_name": l.node(tt.member), "db_name": "labdb"})
				if env.Data["db"] != "labdb" || env.Data["exists"] != true {
					t.Errorf("%s: data = %s", tt.member, show(env.Data))
				}
				if got := listed(l, env, "collections"); !slices.Equal(got, tt.want) {
					t.Errorf("%s: collections = %v, want %v", tt.member, got, tt.want)
				}
				l.each(l.arr(env.Data, "collections"), func(_ int, m map[string]any) {
					if m["type"] != "collection" {
						t.Errorf("%s: entry = %s", tt.member, show(m))
					}
				})
			}
		})

		t.Run("a database the account holds no read grant on", func(t *testing.T) {
			l := l.sub(t)
			// clusterMonitor does not grant listCollections on a user database.
			// It holds collStats on every collection, and authorizedCollections
			// accepts that: the plain command would be refused with 13.
			for _, member := range []string{"s-a", "cfg"} {
				env := l.ok("list_collections", map[string]any{"server_name": l.node(member), "db_name": "plaindb"})
				if got := listed(l, env, "collections"); env.Data["exists"] != true || !slices.Equal(got, []string{"c_plain"}) {
					t.Errorf("%s: plaindb = %s", member, show(env.Data))
				}
			}
		})

		t.Run("a database that holds no data", func(t *testing.T) {
			l := l.sub(t)
			env := l.ok("list_collections", map[string]any{"server_name": l.node("rs-a"), "db_name": "no_such_db"})
			if env.Data["exists"] != false || len(env.Warnings) == 0 {
				t.Errorf("a missing database: %s %v", show(env.Data), env.Warnings)
			}
		})

		t.Run("a pattern keeps the matching names", func(t *testing.T) {
			l := l.sub(t)
			env := l.ok("list_collections", map[string]any{
				"server_name": l.node("s-a"), "db_name": "labdb", "name_pattern": "^c_s", "target_primary": true,
			})
			if got := listed(l, env, "collections"); !slices.Equal(got, []string{"c_sharded"}) {
				t.Errorf("collections = %v", got)
			}
		})

		t.Run("each kind of collection, and the system one behind a time-series", func(t *testing.T) {
			l := l.sub(t)
			// kindsdb holds a collection, a view and a time-series collection,
			// whose buckets live in system.buckets.ts. authorizedCollections
			// shows the service account only what clusterMonitor holds a
			// privilege on, and of that database's system collections that is
			// the buckets one on 8.0 alone: there the tool leaves it out
			// unless asked. On 7.0 and 9.0 the account is shown no system
			// collection, so include_system has nothing to add.
			plain := []string{"c", "ts", "v"}
			withSystem, system := plain, 0.0
			if l.major() == "8" {
				withSystem, system = []string{"c", "system.buckets.ts", "ts", "v"}, 1
			}
			for _, member := range []string{"s-a", "rs-b", "solo"} {
				hidden := l.ok("list_collections", map[string]any{"server_name": l.node(member), "db_name": "kindsdb"})
				want := []any{
					map[string]any{"name": "c", "type": "collection"},
					map[string]any{"name": "ts", "type": "timeseries"},
					map[string]any{"name": "v", "type": "view"},
				}
				if !reflect.DeepEqual(hidden.Data["collections"], want) || num(hidden.Data["system_collections"]) != system {
					t.Errorf("%s: data = %s", member, show(hidden.Data))
				}
				all := l.ok("list_collections", map[string]any{"server_name": l.node(member), "db_name": "kindsdb", "include_system": true})
				if got := listed(l, all, "collections"); !slices.Equal(got, withSystem) || num(all.Data["system_collections"]) != system {
					t.Errorf("%s with include_system: data = %s", member, show(all.Data))
				}
			}
		})
	})
}

// --- explain ---

// slowFilter is a find filter that runs for seconds on a collection of
// twenty thousand documents without any JavaScript: for every document it
// builds an array of n + a numbers, and nothing matches, so every document
// is evaluated. It reads the document's a field, which keeps the server from
// folding it to a constant. It is only ever run under a time limit of the
// caller's: n = 10000 takes about a second on the lab, n = 150000 far longer
// than any limit here.
func slowFilter(n int) map[string]any {
	add := func(k int) map[string]any { return map[string]any{"$add": []any{k, "$a"}} }
	return map[string]any{"$expr": map[string]any{
		"$eq": []any{
			map[string]any{"$size": map[string]any{"$range": []any{0, add(n)}}},
			-1,
		},
	}}
}

func TestIntegrationExplain(t *testing.T) {
	l := newLab(t)
	rs, mongos, solo := l.node("rs-a"), l.node("s-a"), l.node("solo")
	find := func(server, coll string, extra map[string]any) map[string]any {
		args := map[string]any{"server_name": server, "db_name": "labdb", "collection_name": coll, "operation_type": "find"}
		maps.Copy(args, extra)
		return args
	}
	eq := map[string]any{"a": 5}                                                   // forty documents of c, all through a_1
	bothSides := map[string]any{"sk": map[string]any{"$gte": 24000, "$lt": 26000}} // two thousand documents

	t.Run("a plan from the replica set", func(t *testing.T) {
		l := l.sub(t)
		env := l.ok("explain_query", find(rs, "c", map[string]any{"filter": eq}))
		if _, ran := env.Data["execution_stats"]; ran {
			t.Error("queryPlanner does not run the query")
		}
		plans := l.arr(env.Data, "winning_plan")
		if len(plans) != 1 {
			t.Fatalf("winning_plan = %s", show(plans))
		}
		if stages := toStages(l, plans[0]); !hasStage(stages, "IXSCAN") || !hasStage(stages, "FETCH") {
			t.Errorf("stages = %s", show(stages))
		}
		if plan := l.doc(plans[0]); plan["shard"] != nil || plan["host"] != nil {
			t.Errorf("a direct plan names no shard: %s", show(plan))
		}
		raw := str(env.Data["raw_explain"])
		if !strings.Contains(raw, `"queryPlanner"`) || strings.Contains(raw, `"serverInfo"`) {
			t.Errorf("raw_explain = %s", show(raw))
		}
	})

	t.Run("execution statistics", func(t *testing.T) {
		l := l.sub(t)
		env := l.ok("explain_query", find(rs, "c", map[string]any{"filter": eq, "verbosity": "executionStats"}))
		stats := l.obj(env.Data, "execution_stats")
		if num(stats["nReturned"]) != 40 || num(stats["totalDocsExamined"]) != 40 || num(stats["totalKeysExamined"]) != 40 {
			t.Errorf("execution_stats = %s", show(stats))
		}
		if stats["executionTimeMillis"] == nil || num(stats["docs_to_returned_ratio"]) != 1 {
			t.Errorf("execution_stats = %s", show(stats))
		}
	})

	t.Run("a sorted find keeps its sort", func(t *testing.T) {
		l := l.sub(t)
		// The envelope re-encodes every object with its keys sorted, so the
		// order of the sort specification cannot be read back from it; what
		// can be is that the server saw a sort at all, and sorted by both
		// fields.
		env := l.ok("explain_query", find(rs, "c", map[string]any{"filter": eq, "sort": map[string]any{"b": -1, "a": 1}, "limit": 10}))
		stages := toStages(l, l.arr(env.Data, "winning_plan")[0])
		if !hasStage(stages, "SORT") {
			t.Errorf("stages = %s", show(stages))
		}
		if pattern := str(str(env.Data["raw_explain"])); !strings.Contains(pattern, `"sortPattern":{"a":1,"b":-1}`) {
			t.Errorf("the SORT stage reports its pattern: %s", pattern)
		}
	})

	t.Run("through mongos, per shard", func(t *testing.T) {
		l := l.sub(t)
		env := l.ok("explain_query", find(mongos, "c_sharded", map[string]any{
			"filter": bothSides, "verbosity": "executionStats", "confirm_prod_execution": true,
		}))
		plans := l.arr(env.Data, "winning_plan")
		if len(plans) == 0 {
			t.Fatalf("winning_plan = %s", show(env.Data))
		}
		var seen []string
		l.each(plans, func(_ int, plan map[string]any) {
			if str(plan["shard"]) == "" || str(plan["host"]) == "" {
				t.Errorf("plan entry = %s", show(plan))
			}
			seen = append(seen, str(plan["shard"]))
		})
		stats := l.obj(env.Data, "execution_stats")
		if num(stats["nReturned"]) != 2000 || num(stats["totalDocsExamined"]) != 2000 {
			t.Errorf("execution_stats = %s", show(stats))
		}
		perShard := l.arr(stats, "shards")
		if len(perShard) != len(plans) {
			t.Fatalf("execution_stats.shards = %s, winning_plan has %d entries", show(perShard), len(plans))
		}
		l.each(perShard, func(_ int, s map[string]any) {
			if !slices.Contains(seen, str(s["shard"])) || s["executionSuccess"] != true || num(s["nReturned"]) <= 0 {
				t.Errorf("shard statistics = %s", show(s))
			}
		})
		t.Logf("the query ran on %d shard(s): %v", len(plans), sorted(seen))
	})

	t.Run("an aggregate through mongos", func(t *testing.T) {
		l := l.sub(t)
		env := l.ok("explain_query", map[string]any{
			"server_name": mongos, "db_name": "labdb", "collection_name": "c_sharded", "operation_type": "aggregate",
			"pipeline": []any{
				map[string]any{"$match": map[string]any{"sk": map[string]any{"$lt": 100}}},
				map[string]any{"$group": map[string]any{"_id": "$c", "n": map[string]any{"$sum": 1}}},
			},
		})
		version := env.Data["explain_version"]
		if version != "1" && version != "2" {
			t.Errorf("explain_version = %v", version)
		}
		plans := l.arr(env.Data, "winning_plan")
		if len(plans) == 0 {
			t.Fatalf("winning_plan = %s", show(env.Data))
		}
		l.each(plans, func(_ int, plan map[string]any) {
			if stages := toStages(l, plan); str(plan["shard"]) == "" || !hasStage(stages, "COLLSCAN") && !hasStage(stages, "IXSCAN") {
				t.Errorf("plan entry = %s", show(plan))
			}
		})
		t.Logf("explain_version %v on MongoDB %s", version, l.version)
	})

	t.Run("the prod guardrails", func(t *testing.T) {
		l := l.sub(t)
		executing := map[string]any{"verbosity": "executionStats", "target_primary": true}
		refused := l.fails("explain_query", find(mongos, "c_sharded", executing), envelope.GuardrailBlocked)
		if !strings.Contains(refused.Error.Message, "confirm_prod_execution") {
			t.Errorf("the refusal does not name the confirmation: %q", refused.Error.Message)
		}
		l.fails("explain_query", find(mongos, "c_sharded", map[string]any{"max_time_ms": 2001}), envelope.GuardrailBlocked)
		l.ok("explain_query", find(mongos, "c_sharded", map[string]any{
			"verbosity": "executionStats", "target_primary": true, "confirm_prod_execution": true,
		}))
		// Off prod the primary needs no confirmation.
		l.ok("explain_query", find(rs, "c", executing))
	})

	t.Run("a standalone always needs the confirmation", func(t *testing.T) {
		l := l.sub(t)
		executing := map[string]any{"verbosity": "executionStats"}
		l.fails("explain_query", find(solo, "c", executing), envelope.GuardrailBlocked)
		l.ok("explain_query", find(solo, "c", map[string]any{
			"verbosity": "executionStats", "confirm_prod_execution": true,
		}))
	})

	t.Run("what the gate refuses before any connection", func(t *testing.T) {
		l := l.sub(t)
		l.fails("explain_query", find(rs, "c", map[string]any{"filter": map[string]any{"$where": "sleep(100)"}}), envelope.GuardrailBlocked)
		l.fails("explain_query", map[string]any{
			"server_name": rs, "db_name": "labdb", "collection_name": "c", "operation_type": "aggregate",
			"pipeline": []any{map[string]any{"$out": "elsewhere"}},
		}, envelope.GuardrailBlocked)
		l.fails("explain_query", find(rs, "system.profile", nil), envelope.InvalidArgument)
		l.fails("explain_query", find(rs, "c", map[string]any{"max_time_ms": 0}), envelope.InvalidArgument)
		l.fails("explain_query", map[string]any{
			"server_name": rs, "db_name": "labdb", "collection_name": "c", "operation_type": "delete",
		}, envelope.InvalidArgument)
	})

	t.Run("a collection that does not exist", func(t *testing.T) {
		l := l.sub(t)
		env := l.ok("explain_query", find(rs, "no_such_coll", nil))
		if env.Data["exists"] != false || len(env.Warnings) == 0 {
			t.Errorf("%s %v", show(env.Data), env.Warnings)
		}
	})

	t.Run("a query that hits its time limit", func(t *testing.T) {
		l := l.sub(t)
		slow := map[string]any{"filter": slowFilter(150000), "verbosity": "executionStats", "max_time_ms": 1}
		started := time.Now()
		env := l.fails("explain_query", find(rs, "c", slow), envelope.CommandTimeout)
		took := time.Since(started)
		t.Logf("replica-set route: %s in %s: %s", env.Error.Code, took.Round(time.Millisecond), env.Error.Message)
		// The limit is the wire's: max_time_ms plus the operation overhead.
		if took < 1900*time.Millisecond || took > 15*time.Second {
			t.Errorf("a 1 ms limit took %s", took.Round(time.Millisecond))
		}
		started = time.Now()
		env = l.fails("explain_query", find(mongos, "c_sharded", merge(slow, map[string]any{"confirm_prod_execution": true})), envelope.CommandTimeout)
		t.Logf("mongos route: %s in %s: %s", env.Error.Code, time.Since(started).Round(time.Millisecond), env.Error.Message)
	})

	t.Run("the engine version is the one the server reported", func(t *testing.T) {
		l := l.sub(t)
		// Which engine a query runs on is the server's choice, and it
		// differs by version. What must hold is that explain_version names
		// the engine that ran: on a route where the reply names it itself
		// (a replica set), and on one where only the shards' entries do
		// (mongos).
		shapes := []struct {
			name string
			args map[string]any
		}{
			{"a find", map[string]any{"operation_type": "find", "filter": eq}},
			{"an aggregate with $group", map[string]any{"operation_type": "aggregate", "pipeline": []any{
				map[string]any{"$group": map[string]any{"_id": "$c", "n": map[string]any{"$sum": 1}}},
			}}},
			{"an aggregate with $match, $sort and $limit", map[string]any{"operation_type": "aggregate", "pipeline": []any{
				map[string]any{"$match": eq},
				map[string]any{"$sort": map[string]any{"b": -1}},
				map[string]any{"$limit": 5},
			}}},
		}
		routes := []struct{ name, server, role, coll string }{
			{"replica set", rs, l.rsPrimary(t), "c"},
			{"mongos", mongos, "s-a", "c_unsharded"},
		}
		seen := map[string]bool{}
		for _, route := range routes {
			for _, shape := range shapes {
				args := merge(map[string]any{"server_name": route.server, "db_name": "labdb", "collection_name": route.coll}, shape.args)
				got := str(l.ok("explain_query", args).Data["explain_version"])
				want := engines(explained(l, t, route.role, route.coll, shape.args))
				if !slices.Equal(sorted(strings.Split(got, ",")), sorted(strings.Split(want, ","))) {
					t.Errorf("%s on the %s route: explain_version = %q, the server reported %q", shape.name, route.name, got, want)
				}
				for version := range strings.SplitSeq(got, ",") {
					seen[version] = true
				}
				t.Logf("%s on the %s route ran on engine %s", shape.name, route.name, got)
			}
		}
		// 8.0 and later have the slot-based engine: one of the shapes must
		// have reached it, or the suite exercised nothing of it.
		if l.major() != "7" && !seen["2"] {
			t.Errorf("no query ran on the slot-based engine on MongoDB %s", l.version)
		}
	})
}

// explained runs the same explain through the lab's shell, on one node, and
// returns the reply as the service account sees it.
func explained(l *lab, t *testing.T, role, coll string, in map[string]any) bson.D {
	t.Helper()
	var inner bson.D
	if in["operation_type"] == "aggregate" {
		inner = bson.D{{Key: "aggregate", Value: coll}, {Key: "pipeline", Value: in["pipeline"]}, {Key: "cursor", Value: bson.D{}}}
	} else {
		inner = bson.D{{Key: "find", Value: coll}}
		for _, name := range []string{"filter", "sort", "projection"} {
			if v, set := in[name]; set {
				inner = append(inner, bson.E{Key: name, Value: v})
			}
		}
		if n, set := in["limit"].(int); set {
			inner = append(inner, bson.E{Key: "limit", Value: n})
		}
	}
	raw, err := json.Marshal(inner)
	if err != nil {
		t.Fatal(err)
	}
	return ask[bson.D](l, t, role, fmt.Sprintf(
		`print(EJSON.stringify(db.getSiblingDB("labdb").runCommand({explain: %s, verbosity: "queryPlanner"})))`, raw))
}

// engines names the engine versions of an explain reply: the reply's own
// when it carries one, else its shards'.
func engines(reply bson.D) string {
	if v, ok := field(reply, "explainVersion").(string); ok && v != "" {
		return v
	}
	var versions []string
	add := func(v any) {
		if s, ok := v.(string); ok && s != "" && !slices.Contains(versions, s) {
			versions = append(versions, s)
		}
	}
	// A find through mongos: one entry per shard under the merge stage.
	if shards, ok := field(sub(sub(reply, "queryPlanner"), "winningPlan"), "shards").(bson.A); ok {
		for _, shard := range shards {
			doc, _ := shard.(bson.D)
			add(field(doc, "explainVersion"))
		}
	}
	// An aggregate through mongos: a document per shard, by shard name.
	if shards, ok := field(reply, "shards").(bson.D); ok {
		for _, shard := range shards {
			doc, _ := shard.Value.(bson.D)
			add(field(doc, "explainVersion"))
		}
	}
	if len(versions) == 0 {
		return "1"
	}
	return strings.Join(versions, ",")
}

func merge(base, extra map[string]any) map[string]any {
	out := map[string]any{}
	maps.Copy(out, base)
	maps.Copy(out, extra)
	return out
}

// --- the concurrency limit ---

// TestIntegrationConcurrency: at most MAX_INFLIGHT_PER_DEPLOYMENT calls of
// one deployment run at once (the lab's server keeps the default of 2). A
// call over the limit fails at once with a retryable SERVER_BUSY instead of
// queueing behind the others (SPEC.md §4.2).
func TestIntegrationConcurrency(t *testing.T) {
	l := newLab(t)
	const callers, limit = 5, 2
	args := show(map[string]any{
		"server_name": l.node("rs-a"), "db_name": "labdb", "collection_name": "c", "operation_type": "find",
		"filter": slowFilter(150000), "verbosity": "executionStats", "max_time_ms": 1000,
	})
	type outcome struct {
		env  envelope.Envelope
		took time.Duration
		err  error
	}
	results := make(chan outcome, callers)
	start := make(chan struct{})
	for range callers {
		go func() {
			<-start
			began := time.Now()
			res, err := l.main.session.CallTool(t.Context(), &mcp.CallToolParams{Name: "explain_query", Arguments: json.RawMessage(args)})
			if err != nil {
				results <- outcome{took: time.Since(began), err: err}
				return
			}
			env, err := envelopeOf(res)
			results <- outcome{env: env, took: time.Since(began), err: err}
		}()
	}
	close(start)

	var ran []time.Duration // a call that ran: the slow query under its limit
	var refused []time.Duration
	for range callers {
		got := <-results
		if got.err != nil {
			t.Fatalf("a concurrent call failed: %v", got.err)
		}
		if got.env.Error == nil {
			t.Errorf("a concurrent call succeeded: the query takes longer than its limit")
			continue
		}
		switch got.env.Error.Code {
		case envelope.ServerBusy:
			refused = append(refused, got.took)
			if !got.env.Error.Retryable {
				t.Errorf("SERVER_BUSY is not retryable: %+v", got.env.Error)
			}
		case envelope.CommandTimeout:
			ran = append(ran, got.took)
		default:
			t.Errorf("a concurrent call came back as %s: %s", got.env.Error.Code, got.env.Error.Message)
		}
	}
	if len(refused) == 0 {
		t.Fatalf("%d calls ran at once where the limit is %d: nothing was refused", len(ran), limit)
	}
	if len(ran) > limit {
		t.Errorf("%d calls ran at once; the limit is %d", len(ran), limit)
	}
	// The refusals came at once, not after a place in the queue opened.
	if slowest := slices.Max(refused); slowest >= slices.Min(ran) {
		t.Errorf("a refusal took %s, a call that ran only %s", slowest.Round(time.Millisecond), slices.Min(ran).Round(time.Millisecond))
	}
	t.Logf("%d calls ran (%s each), %d were refused at once (within %s)",
		len(ran), slices.Min(ran).Round(time.Millisecond), len(refused), slices.Max(refused).Round(time.Millisecond))
}

// --- the payload cap ---

// TestIntegrationTruncation runs against the server instance whose payload
// cap is 4 KB (SPEC.md §4.2).
func TestIntegrationTruncation(t *testing.T) {
	l := newLab(t)
	if l.smallCap == nil {
		t.Skip("MCP_ITEST_SMALLCAP_URL is not set")
	}

	t.Run("the longest array gives way first", func(t *testing.T) {
		l := l.sub(t)
		env := l.okOn(l.smallCap, "get_server_logs", map[string]any{
			"server_name": l.node("rs-a"), "min_severity": "I", "tail_lines": 200,
		})
		if !env.Meta.Truncated || len(env.Meta.Omitted) == 0 || len(env.Warnings) == 0 {
			t.Fatalf("truncated = %v, omitted = %v, warnings = %v", env.Meta.Truncated, env.Meta.Omitted, env.Warnings)
		}
		lines := l.arr(env.Data, "lines")
		if returned := num(env.Data["returned_lines"]); float64(len(lines)) >= returned {
			t.Errorf("kept %d of %v lines: the longest array is cut first", len(lines), returned)
		}
		if len(env.Meta.Omitted) != 1 || !strings.HasPrefix(env.Meta.Omitted[0], "lines: kept ") {
			t.Errorf("omitted = %v", env.Meta.Omitted)
		}
		if !strings.Contains(strings.Join(env.Warnings, "\n"), "response truncated to fit 4096 bytes") {
			t.Errorf("warnings = %v", env.Warnings)
		}
		// meta is never cut.
		if env.Meta.InvocationID == "" || env.Meta.Truncated != true {
			t.Errorf("meta = %+v", env.Meta)
		}
	})

	t.Run("the optional blocks are dropped before any array is cut", func(t *testing.T) {
		l := l.sub(t)
		env := l.okOn(l.smallCap, "explain_query", map[string]any{
			"server_name": l.node("s-a"), "db_name": "labdb", "collection_name": "c_sharded", "operation_type": "find",
			"filter":    map[string]any{"sk": map[string]any{"$gte": 24000, "$lt": 26000}},
			"verbosity": "executionStats", "confirm_prod_execution": true,
		})
		if !env.Meta.Truncated {
			t.Fatalf("the explain fitted in 4 KB; nothing to truncate: %s", show(env))
		}
		if _, ok := env.Data["raw_explain"]; ok || len(env.Meta.Omitted) == 0 || env.Meta.Omitted[0] != "raw_explain" {
			t.Errorf("omitted = %v, raw_explain present = %v", env.Meta.Omitted, env.Data["raw_explain"] != nil)
		}
		// The plan and the statistics stay.
		if len(l.arr(env.Data, "winning_plan")) == 0 || env.Data["execution_stats"] == nil {
			t.Errorf("data = %s", show(env.Data))
		}
	})

	t.Run("a section too large is elided with a hint", func(t *testing.T) {
		l := l.sub(t)
		env := l.okOn(l.smallCap, "get_server_status", map[string]any{
			"server_name": l.node("rs-a"), "sections": []any{"connections", "metrics"},
		})
		sections := l.obj(env.Data, "sections")
		if elided, ok := sections["metrics"].(map[string]any); !ok || elided["elided"] != true {
			t.Errorf("metrics = %s", show(sections["metrics"]))
		}
		if sections["connections"] == nil {
			t.Errorf("connections = %s", show(sections["connections"]))
		}
		if hint := strings.Join(env.Warnings, "\n"); !strings.Contains(hint, "request a narrower path such as") {
			t.Errorf("warnings = %v", env.Warnings)
		}
	})
}

// --- failures ---

func TestIntegrationFailures(t *testing.T) {
	l := newLab(t)
	tests := []struct {
		name   string
		server string
		want   envelope.Code
	}{
		{"unknown", "no-such-host", envelope.ServerNotFound},
		{"inactive", l.node("rs-b") + ":27018", envelope.ServerNotFound},
		{"wrong port", l.node("rs-a") + ":27019", envelope.ServerNotFound},
		{"a name that does not resolve", l.node("ghost"), envelope.ConnectionTimeout},
		{"a port nobody listens on", l.node("s-a") + ":27999", envelope.ConnectionTimeout},
		{"a URI that breaks the contract", l.node("broken") + ":27018", envelope.CmdbDataError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := l.sub(t)
			started := time.Now()
			env := l.fails("resolve_server_topology", map[string]any{"server_name": tt.server}, tt.want)
			took := time.Since(started)
			if tt.want == envelope.ConnectionTimeout && took > 15*time.Second {
				t.Errorf("an unreachable node took %s", took)
			}
			switch tt.want {
			case envelope.ConnectionTimeout:
				if !env.Error.Retryable {
					t.Error("the node may come back: retryable = false")
				}
			case envelope.ServerNotFound, envelope.CmdbDataError:
				if env.Error.Retryable {
					t.Error("the same name fails the same way again: retryable = true")
				}
			}
			if strings.Contains(show(env), l.password) {
				t.Error("the failure carries the MongoDB password")
			}
			t.Logf("%s in %s: %s (%s)", env.Error.Code, took.Round(time.Millisecond), env.Error.Message, env.Error.Detail)
		})
	}

	t.Run("input the schema refuses", func(t *testing.T) {
		l := l.sub(t)
		l.fails("resolve_server_topology", map[string]any{"server_name": "bad host"}, envelope.InvalidArgument)
		l.fails("get_server_logs", map[string]any{"server_name": l.node("rs-a"), "filter_pattern": "(unclosed"}, envelope.InvalidArgument)
		l.fails("get_server_logs", map[string]any{"server_name": l.node("rs-a"), "tail_lines": 201}, envelope.InvalidArgument)
		l.fails("get_coll_stats", map[string]any{"server_name": l.node("rs-a"), "db_name": "labdb", "collection_name": "system.profile"}, envelope.InvalidArgument)
		l.fails("get_current_op", map[string]any{"server_name": l.node("rs-a"), "nope": true}, envelope.InvalidArgument)
		// The detail explains the schema rejection without the whole
		// schema.
		env := l.fails("get_current_op", map[string]any{"server_name": l.node("rs-a"), "limit": 0}, envelope.InvalidArgument)
		if env.Error.Message == "" {
			t.Errorf("the rejection says nothing: %+v", env.Error)
		}
	})
}

// TestIntegrationWrongPassword: the server with invalid credentials (a wrong
// password under SCRAM, or an unregistered client cert under MONGODB-X509)
// fails at hello, on every node type and every tier, whatever tool is asked for.
func TestIntegrationWrongPassword(t *testing.T) {
	l := newLab(t)
	if l.badAuth == nil {
		t.Skip("MCP_ITEST_BADAUTH_URL is not set")
	}
	tests := []struct {
		role  string
		tools []string // one more tool the node serves, besides hello
	}{
		{"rs-a", names("resolve_server_topology", "get_server_status", "get_replset_status", "list_databases")}, // staging
		{"s-a", names("resolve_server_topology", "get_sharding_overview")},                                      // prod
		{"cfg", names("resolve_server_topology")},
		{"sh1-b", names("resolve_server_topology")},
		{"solo", names("resolve_server_topology", "get_coll_stats", "list_collections")}, // dev
	}
	for _, tt := range tests {
		t.Run(tt.role, func(t *testing.T) {
			l := l.sub(t)
			for _, tool := range tt.tools {
				env := l.callOn(l.badAuth, tool, leastArgs(tool, l.node(tt.role)))
				if env.Error == nil || env.Error.Code != envelope.AuthFailed {
					t.Errorf("%s: got %s, want AUTH_FAILED", tool, show(env.Error))
				}
				// The role is the hello role of the node that was asked, and
				// nothing was; a tool routed through mongos_uri says MONGOS
				// for the route it took, connection or no connection
				// (SPEC.md §6.1).
				if routed := tt.role == "s-a" && tool != "resolve_server_topology"; (env.Meta.ResolvedRole != nil) != routed {
					t.Errorf("%s: resolved_role = %v", tool, env.Meta.ResolvedRole)
				}
			}
		})
	}

	t.Run("an arbiter cannot tell", func(t *testing.T) {
		// hello needs no credential, and the Go driver never authenticates
		// to an arbiter, so a wrong password is not detected against one.
		// The call is answered, and nothing else can be asked of the node.
		l := l.sub(t)
		env := l.callOn(l.badAuth, "resolve_server_topology", map[string]any{"server_name": l.node("rs-arb")})
		if env.Status != envelope.StatusOK || env.Meta.ResolvedRole == nil || *env.Meta.ResolvedRole != "ARBITER" {
			t.Fatalf("got %s: %+v", env.Status, env.Error)
		}
		for _, tool := range names("get_server_status", "get_db_stats", "get_sharding_overview", "list_databases") {
			env := l.callOn(l.badAuth, tool, leastArgs(tool, l.node("rs-arb")))
			if env.Error == nil || env.Error.Code != envelope.ToolNotApplicable {
				t.Errorf("%s on an arbiter: got %s, want TOOL_NOT_APPLICABLE before any connection", tool, show(env.Error))
			}
		}
	})
}

// TestIntegrationMongoTLS verifies that the TLS lab enforces mTLS (rejecting
// plaintext and cert-less TLS handshakes) and, when configured, X.509 auth.
func TestIntegrationMongoTLS(t *testing.T) {
	l := newLab(t)
	if !l.mongoTLS {
		t.Skip("MCP_ITEST_MONGO_TLS is not 1")
	}
	podman, err := exec.LookPath("podman")
	if err != nil {
		t.Skip("podman is required to probe MongoDB TLS enforcement")
	}

	t.Run("plaintext connection is rejected", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		out, err := exec.CommandContext(ctx, podman, "exec", l.node("rs-a"),
			"mongosh", "--port", "27017", "--quiet", "--norc", "--eval", "db.hello()").CombinedOutput()
		if err == nil {
			t.Fatalf("expected plaintext mongosh to fail on TLS-enforced node, got output:\n%s", out)
		}
	})

	t.Run("TLS without client certificate is rejected", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		out, err := exec.CommandContext(ctx, podman, "exec", l.node("rs-a"),
			"mongosh", "--port", "27017", "--quiet", "--norc",
			"--tls", "--tlsCAFile", "/etc/mongo-tls/ca.pem",
			"--eval", "db.hello()").CombinedOutput()
		if err == nil {
			t.Fatalf("expected mongosh without client certificate to fail mTLS handshake, got output:\n%s", out)
		}
	})

	if l.mongoAuth == "x509" {
		t.Run("X.509 client certificate authenticates on $external", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			out, err := exec.CommandContext(ctx, podman, "exec", l.node("rs-a"),
				"mongosh", "--port", "27017", "--quiet", "--norc",
				"--tls", "--tlsCAFile", "/etc/mongo-tls/ca.pem",
				"--tlsCertificateKeyFile", "/etc/mongo-tls/client.pem",
				"--authenticationDatabase", "$external",
				"--authenticationMechanism", "MONGODB-X509",
				"--eval", "print(EJSON.stringify(db.runCommand({connectionStatus: 1})))").CombinedOutput()
			if err != nil {
				t.Fatalf("X.509 mongosh failed: %v\n%s", err, out)
			}
			var status struct {
				AuthInfo struct {
					AuthenticatedUsers []struct {
						User string `bson:"user"`
						DB   string `bson:"db"`
					} `bson:"authenticatedUsers"`
				} `bson:"authInfo"`
			}
			var last string
			for line := range strings.SplitSeq(string(out), "\n") {
				if strings.TrimSpace(line) != "" {
					last = line
				}
			}
			if err := bson.UnmarshalExtJSON([]byte(last), false, &status); err != nil {
				t.Fatalf("parse connectionStatus: %v (%s)", err, last)
			}
			if len(status.AuthInfo.AuthenticatedUsers) == 0 ||
				status.AuthInfo.AuthenticatedUsers[0].User != "CN=svc_ai_ops_ro" ||
				status.AuthInfo.AuthenticatedUsers[0].DB != "$external" {
				t.Fatalf("authenticatedUsers = %+v, want CN=svc_ai_ops_ro on $external", status.AuthInfo.AuthenticatedUsers)
			}
		})
	}
}

// --- the audit trail ---

// TestIntegrationAudit: every call leaves a row, and the row says what the
// envelope said, including the calls that were refused.
func TestIntegrationAudit(t *testing.T) {
	l := newLab(t)
	if l.rootDSN == "" {
		t.Skip("MCP_ITEST_CMDB_ROOT_DSN is not set: the audit table is not readable without it")
	}
	ok := l.ok("resolve_server_topology", map[string]any{"server_name": l.node("rs-a"), "alert_id": "ITEST-42"})
	refused := l.fails("get_replset_status", map[string]any{"server_name": l.node("rs-arb")}, envelope.ToolNotApplicable)
	blocked := l.fails("explain_query", map[string]any{
		"server_name": l.node("s-a"), "db_name": "labdb", "collection_name": "c_sharded", "operation_type": "find",
		"verbosity": "executionStats", "target_primary": true, "confirm_prod_execution": false,
	}, envelope.GuardrailBlocked)
	invalid := l.fails("get_current_op", map[string]any{"server_name": l.node("rs-a"), "limit": 0}, envelope.InvalidArgument)
	calls := []envelope.Envelope{ok, refused, blocked, invalid}

	var tlsCfg cmdb.TLSConfig
	if l.cmdbCAFile != "" {
		pemBytes, err := os.ReadFile(l.cmdbCAFile)
		if err != nil {
			t.Fatal(err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			t.Fatalf("%s holds no PEM certificate", l.cmdbCAFile)
		}
		tlsCfg.RootCAs = pool
	}
	store, err := cmdb.Open(l.rootDSN, "", tlsCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	db := store.DB()
	if l.cmdbCAFile != "" {
		var name, cipher string
		if err := db.QueryRowContext(t.Context(), "SHOW SESSION STATUS LIKE 'Ssl_cipher'").Scan(&name, &cipher); err != nil {
			t.Fatalf("checking MariaDB TLS cipher: %v", err)
		}
		if cipher == "" {
			t.Fatal("MariaDB root connection reported empty Ssl_cipher despite CMDB TLS CA")
		}
	}
	// The rows are written asynchronously.
	var rows map[string]auditRow
	for range 50 {
		if rows, err = auditRows(db, t.Context(), calls); err != nil {
			t.Fatal(err)
		}
		if len(rows) == len(calls) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	for _, env := range calls {
		row, found := rows[env.Meta.InvocationID]
		if !found {
			t.Errorf("no audit row for %s (%s)", env.Meta.InvocationID, env.Meta.ToolName)
			continue
		}
		wantCode := ""
		if env.Error != nil {
			wantCode = string(env.Error.Code)
		}
		if row.Status != string(env.Status) || row.ErrorCode != wantCode ||
			row.ToolName != env.Meta.ToolName || row.ServerName != env.Meta.ServerName {
			t.Errorf("row = %+v, envelope = %s/%s", row, env.Status, wantCode)
		}
		if row.Params == "{}" {
			t.Errorf("params_json = %s", row.Params)
		}
	}
	if row := rows[blocked.Meta.InvocationID]; !strings.Contains(row.Params, `"confirm_prod_execution":false`) {
		t.Errorf("the confirmation is recorded as it was given: %s", row.Params)
	}
	if row := rows[ok.Meta.InvocationID]; row.AlertID != "ITEST-42" {
		t.Errorf("alert_id = %q", row.AlertID)
	}
	if row := rows[refused.Meta.InvocationID]; row.AlertID != "" {
		t.Errorf("alert_id = %q, want NULL", row.AlertID)
	}
	for _, row := range rows {
		if strings.Contains(row.Params, l.password) || strings.Contains(row.Params, "LabOps") {
			t.Errorf("params_json carries a password: %s", row.Params)
		}
	}
}

type auditRow struct {
	InvocationID, ToolName, ServerName, Status, ErrorCode, Params, AlertID string
}

func auditRows(db *sql.DB, ctx context.Context, envs []envelope.Envelope) (map[string]auditRow, error) {
	ids := make([]string, len(envs))
	args := make([]any, len(envs))
	for i, env := range envs {
		ids[i], args[i] = "?", env.Meta.InvocationID
	}
	rows, err := db.QueryContext(ctx,
		"SELECT invocation_id, tool_name, server_name, status, COALESCE(error_code, ''), params_json, COALESCE(alert_id, '') "+
			"FROM agent_cmdb.mcp_audit_log WHERE invocation_id IN ("+strings.Join(ids, ",")+")", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]auditRow{}
	for rows.Next() {
		var r auditRow
		if err := rows.Scan(&r.InvocationID, &r.ToolName, &r.ServerName, &r.Status, &r.ErrorCode, &r.Params, &r.AlertID); err != nil {
			return nil, err
		}
		out[r.InvocationID] = r
	}
	return out, rows.Err()
}

// --- caller identity ---

// TestIntegrationCallerIdentity: behind a trusted gateway the caller the
// gateway asserts is logged with the call (the lab script reads it back from
// the server's log), and the envelope is exactly what an anonymous caller
// gets.
func TestIntegrationCallerIdentity(t *testing.T) {
	l := newLab(t)
	client := mcp.NewClient(&mcp.Implementation{Name: "lab-agent", Version: "dev"}, nil)
	transport := &mcp.StreamableClientTransport{
		Endpoint: os.Getenv("MCP_ITEST_URL"),
		HTTPClient: &http.Client{Transport: withHeader{
			next:  http.DefaultTransport,
			name:  "X-Forwarded-User",
			value: "lab-agent",
		}},
	}
	session, err := client.Connect(t.Context(), transport, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = session.Close() }()

	asCaller := l.sub(t)
	asCaller.main = &peer{session: session, limit: defaultPayloadCap}
	for _, tool := range names("resolve_server_topology", "get_server_status") {
		args := map[string]any{"server_name": l.node("rs-a")}
		env := asCaller.ok(tool, args)
		if strings.Contains(show(env), "lab-agent") {
			t.Errorf("%s: the caller identity reached the envelope", tool)
		}
	}
}

type withHeader struct {
	next        http.RoundTripper
	name, value string
}

func (w withHeader) RoundTrip(r *http.Request) (*http.Response, error) {
	r.Header.Set(w.name, w.value)
	return w.next.RoundTrip(r)
}

// --- raw probes: what the tools rely on ---

// TestIntegrationRawReplies looks at the replies the tools are shaped from,
// as the service account sees them, and checks the properties the shaping
// relies on.
func TestIntegrationRawReplies(t *testing.T) {
	l := newLab(t)

	t.Run("a replica-set config names its settings in camel case", func(t *testing.T) {
		l := l.sub(t)
		var reply struct {
			Config struct {
				Settings bson.D `bson:"settings"`
			} `bson:"config"`
		}
		decodeInto(t, l.mongosh(t, "rs-a", `const r = db.adminCommand({replSetGetConfig: 1}); print(EJSON.stringify(r))`), &reply)
		for _, key := range []string{"chainingAllowed", "heartbeatIntervalMillis", "heartbeatTimeoutSecs", "electionTimeoutMillis"} {
			if field(reply.Config.Settings, key) == nil {
				t.Errorf("settings lacks %s: %v", key, reply.Config.Settings)
			}
		}
	})

	t.Run("where a mongod reports its read and write tickets", func(t *testing.T) {
		l := l.sub(t)
		var status struct {
			ExtraInfo  bson.D `bson:"extra_info"`
			Queues     bson.D `bson:"queues"`
			WiredTiger bson.D `bson:"wiredTiger"`
		}
		decodeInto(t, l.mongosh(t, "rs-a", `const s = db.adminCommand({serverStatus: 1});
			print(EJSON.stringify({extra_info: s.extra_info, queues: s.queues, wiredTiger: s.wiredTiger && s.wiredTiger.concurrentTransactions}))`), &status)
		if field(status.ExtraInfo, "page_faults") == nil {
			t.Errorf("extra_info = %v", status.ExtraInfo)
		}
		// 7.0 reports the tickets under wiredTiger.concurrentTransactions,
		// which the script already narrowed to; 8.0 moved them to
		// queues.execution.
		var tickets bson.D
		if l.major() == "7" {
			tickets = status.WiredTiger
		} else {
			tickets = sub(status.Queues, "execution")
		}
		if field(sub(tickets, "read"), "available") == nil || field(sub(tickets, "write"), "available") == nil {
			t.Errorf("the tickets of %s: read = %v, write = %v", l.version, sub(tickets, "read"), sub(tickets, "write"))
		}
	})

	t.Run("an explain that hits its time limit comes back ok and unsuccessful", func(t *testing.T) {
		l := l.sub(t)
		filter, _ := json.Marshal(slowFilter(150000))
		out := ask[bson.D](l, t, l.rsPrimary(t), fmt.Sprintf(`
			const t0 = Date.now();
			let out;
			try {
				const r = db.getSiblingDB("labdb").runCommand({explain: {find: "c", filter: %s}, verbosity: "executionStats", maxTimeMS: 1});
				const s = r.executionStats || {};
				out = {ok: r.ok, executionSuccess: s.executionSuccess, stageSuccess: s.executionStages && s.executionStages.executionSuccess, nReturned: s.nReturned};
			} catch (e) {
				out = {error: e.code, codeName: e.codeName, message: String(e.message).slice(0, 200)};
			}
			out.ms = Date.now() - t0;
			print(EJSON.stringify(out));`, filter))
		ms := count(field(out, "ms"))
		t.Logf("raw explain of the slow find: %s, in %d ms", out, ms)
		if ms > 10000 {
			t.Errorf("maxTimeMS 1 did not bound the explain: %d ms", ms)
		}
		// A command error, or ok with a query that did not run to the end:
		// the two shapes the explain tool reads as a timeout.
		if field(out, "error") == nil && field(out, "executionSuccess") != false && field(out, "stageSuccess") != false {
			t.Errorf("the reply does not say the query was cut short: %v", out)
		}
	})
}

// decodeInto reads the extended JSON a lab script printed.
func decodeInto(t *testing.T, text string, v any) {
	t.Helper()
	if err := bson.UnmarshalExtJSON([]byte(text), false, v); err != nil {
		t.Fatalf("%s is not extended JSON: %v", text, err)
	}
}
