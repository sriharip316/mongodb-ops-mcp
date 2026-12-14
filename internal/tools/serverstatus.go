package tools

import (
	"encoding/json"
	"math"
	"slices"
	"strings"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sriharip316/mongodb-ops-mcp/internal/bsonjson"
)

type statusInput struct {
	base
	Sections []string `json:"sections,omitempty" jsonschema:"Groups or dotted serverStatus paths to return. Groups: connections, opcounters, queues, memory, cache, latency, asserts, flow_control, replication, locks. A dotted path such as metrics.operation returns that part of serverStatus. Default: every group except locks."`
}

// defaultStatusSections is what get_server_status returns when no section
// is named (SPEC.md §5.1).
var defaultStatusSections = []string{
	"connections", "opcounters", "queues", "memory", "cache",
	"latency", "asserts", "flow_control", "replication",
}

func addGetServerStatus(s *mcp.Server, d *Deps) error {
	return add(s, d, toolSpec{
		name:        ToolGetServerStatus,
		title:       "Get server status",
		description: "Reads selected serverStatus groups from the exact node named by server_name: connections, opcounters, ticket queues, memory, WiredTiger cache, latency, asserts, flow control and replication, plus uptime and version. Read-only. Not served by arbiters.",
		nodeScoped:  true,
		constrain: func(s *jsonschema.Schema) {
			setStringArray(s, "sections", 128)
		},
	}, noChecks[statusInput], serverStatus)
}

// serverStatus runs serverStatus and keeps only what was asked for. The
// full document is 84-267 KB, far past the payload cap, so the reply is
// shaped here and never returned whole.
func serverStatus(c *call, in *statusInput) error {
	doc, err := c.runDoc("admin", bson.D{{Key: "serverStatus", Value: 1}})
	if err != nil {
		return err
	}

	sections, missing := shapeStatus(doc, in.Sections)
	for _, m := range missing {
		if !strings.Contains(m, " (") {
			// A whole section is absent; a partly reported one is only listed.
			c.warn("the node does not report the %s section of serverStatus", m)
		}
	}
	c.data = map[string]any{
		"host":             doc["host"],
		"version":          doc["version"],
		"process":          doc["process"],
		"pid":              doc["pid"],
		"uptime_seconds":   bsonjson.Float(doc, "uptime"),
		"sections":         sections,
		"missing_sections": list(toAny(missing)),
	}
	c.fitSections(sections)
	return nil
}

// statusPath is one serverStatus field that a group selects.
type statusPath struct {
	// path is a dotted path into serverStatus, and the key the value is
	// returned under.
	path string
	// fallback replaces path when the node does not report it.
	fallback string
	// field, when set, keeps only that field of the sub-document at path.
	field string
	// optional marks a field that depends on the platform, such as the
	// page-fault counters of extra_info. Its absence is not reported.
	optional bool
}

// statusGroups lists the serverStatus paths behind each group name
// (SPEC.md §5.1). The groups pick individual fields because whole
// sub-documents such as wiredTiger.cache (17 KB) and queues (23 KB) would
// use up the payload on their own.
var statusGroups = map[string][]statusPath{
	"connections": {{path: "connections"}},
	"opcounters":  {{path: "opcounters"}},
	"queues": {
		{path: "globalLock.currentQueue"},
		{path: "globalLock.activeClients"},
		// 7.0 reports read and write tickets under wiredTiger; 8.0 moved
		// them to queues.execution and dropped the old location.
		{path: "queues.execution.read.available", fallback: "wiredTiger.concurrentTransactions.read.available"},
		{path: "queues.execution.write.available", fallback: "wiredTiger.concurrentTransactions.write.available"},
	},
	"memory": {
		{path: "mem"},
		// "fields vary by platform": Windows reports neither.
		{path: "extra_info.page_faults", optional: true},
		{path: "extra_info.maximum_resident_set_kb", optional: true},
	},
	"cache": {
		{path: "wiredTiger.cache", field: "bytes currently in the cache"},
		{path: "wiredTiger.cache", field: "maximum bytes configured"},
		{path: "wiredTiger.cache", field: "tracked dirty bytes in the cache"},
		{path: "wiredTiger.cache", field: "pages read into cache"},
		{path: "wiredTiger.cache", field: "pages written from cache"},
		{path: "wiredTiger.cache", field: "modified pages evicted"},
		{path: "wiredTiger.cache", field: "unmodified pages evicted"},
	},
	"latency": {{path: "opLatencies"}},
	"asserts": {{path: "asserts"}},
	"flow_control": {
		{path: "flowControl.enabled"},
		{path: "flowControl.isLagged"},
		{path: "flowControl.isLaggedCount"},
	},
	"replication": {
		{path: "opcountersRepl"},
		{path: "metrics.repl.buffer"},
		{path: "metrics.repl.apply.batches"},
	},
	// Not in the default set: 6 KB of per-namespace lock counters on 9.0.
	"locks": {{path: "locks"}},
}

// shapeStatus selects the requested sections from a serverStatus reply. A
// section is a group name or a dotted path; the key of every entry is the
// serverStatus path it came from, so the names are the ones the MongoDB
// documentation uses.
//
// missing lists what the node does not report: a whole section by name, and
// a path a group could not find as "group (path)", each path once. A group
// that reports nothing counts as a missing section.
func shapeStatus(doc map[string]any, requested []string) (sections map[string]any, missing []string) {
	if len(requested) == 0 {
		requested = defaultStatusSections
	}
	sections = map[string]any{}
	for _, name := range requested {
		name = strings.TrimSpace(name)
		if name == "" || slices.Contains(missing, name) {
			continue
		}
		if _, done := sections[name]; done {
			continue
		}
		value, found, absent := statusSection(doc, name)
		if !found {
			missing = append(missing, name)
			continue
		}
		sections[name] = value
		for _, path := range absent {
			missing = append(missing, name+" ("+path+")")
		}
	}
	return sections, missing
}

// statusSection resolves one section against the reply. absent lists the
// paths of a group that the node does not report, optional fields aside.
func statusSection(doc map[string]any, name string) (value any, found bool, absent []string) {
	group, ok := statusGroups[name]
	if !ok {
		// Not a group: a dotted path into serverStatus.
		value, found = bsonjson.Lookup(doc, name)
		return value, found, nil
	}
	out := map[string]any{}
	for _, sp := range group {
		v, used, ok := lookupStatus(doc, sp)
		if !ok {
			absent = noteAbsent(absent, sp)
			continue
		}
		if sp.field == "" {
			out[used] = v
			continue
		}
		sub, _ := v.(map[string]any)
		field, ok := sub[sp.field]
		if !ok {
			absent = noteAbsent(absent, sp)
			continue
		}
		picked, _ := out[used].(map[string]any)
		if picked == nil {
			picked = map[string]any{}
			out[used] = picked
		}
		picked[sp.field] = field
	}
	if len(out) == 0 {
		return nil, false, absent
	}
	return out, true, absent
}

// noteAbsent records a path a group could not find, once, unless the field
// is one the platform may not have.
func noteAbsent(absent []string, sp statusPath) []string {
	if sp.optional || slices.Contains(absent, sp.path) {
		return absent
	}
	return append(absent, sp.path)
}

func lookupStatus(doc map[string]any, sp statusPath) (v any, used string, ok bool) {
	if v, ok = bsonjson.Lookup(doc, sp.path); ok && v != nil {
		return v, sp.path, true
	}
	if sp.fallback != "" {
		if v, ok = bsonjson.Lookup(doc, sp.fallback); ok && v != nil {
			return v, sp.fallback, true
		}
	}
	return nil, "", false
}

// fitSections keeps a dotted-path section from crowding out the rest of the
// reply. The groups are small by construction, but a path can select
// something the size of all of metrics. While the data block is too large
// for the envelope, the largest such section is replaced by a note and the
// agent is pointed at narrower paths. envelope.Fit remains the authority on
// the cap; this only decides what gives way first.
func (c *call) fitSections(sections map[string]any) {
	for {
		over := jsonSize(c.data) - c.budget()
		if over <= 0 {
			return
		}
		largest, size := "", 0
		for name, value := range sections {
			_, isGroup := statusGroups[name]
			_, isDoc := value.(map[string]any)
			// Only a sub-document can be large, and one already replaced by
			// a note has nothing left to give.
			if isGroup || !isDoc || isElided(value) {
				continue
			}
			if n := jsonSize(value); n > size {
				largest, size = name, n
			}
		}
		if largest == "" {
			return
		}
		parts := largestParts(sections[largest])
		sections[largest] = map[string]any{"elided": true}
		if parts == "" {
			c.warn("section %s is %d bytes, too large for one response", largest, size)
			continue
		}
		c.warn("section %s is %d bytes, too large for one response; request a narrower path such as %s",
			largest, size, parts)
	}
}

// largestParts names the three biggest direct sub-documents of v, the
// paths an agent can narrow a request to. It returns "" when v has none.
func largestParts(v any) string {
	doc, _ := v.(map[string]any)
	type sized struct {
		name string
		size int
	}
	var parts []sized
	for name, sub := range doc {
		if _, isDoc := sub.(map[string]any); !isDoc {
			continue
		}
		parts = append(parts, sized{name, jsonSize(sub)})
	}
	slices.SortFunc(parts, func(a, b sized) int { return b.size - a.size })
	n := min(len(parts), 3)
	names := make([]string, n)
	for i, p := range parts[:n] {
		names[i] = p.name
	}
	return strings.Join(names, ", ")
}

// isElided reports whether a section was replaced by the fit note.
func isElided(v any) bool {
	m, ok := v.(map[string]any)
	return ok && len(m) == 1 && m["elided"] == true
}

// budget is the number of bytes the data block may use: the payload cap
// less what the envelope around it takes up.
func (c *call) budget() int {
	const (
		envelopeOverhead = 800 // meta with identifiers and role
		warningOverhead  = 160 // a bounded warning
	)
	return max(c.d.MaxPayloadBytes-envelopeOverhead-warningOverhead*len(c.warnings), 1024)
}

// jsonSize is the length of v's compact JSON form.
func jsonSize(v any) int {
	b, err := json.Marshal(v)
	if err != nil {
		// What cannot be serialized is as large as it gets: elide it.
		return math.MaxInt
	}
	return len(b)
}
