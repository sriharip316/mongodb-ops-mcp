// Package metrics collects the operational figures SPEC.md §7.3 asks for and
// exposes them in the Prometheus text format. It is deliberately small and
// dependency-free: the server needs a handful of counters, gauges and two
// histograms.
package metrics

import (
	"bytes"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const prefix = "mongodb_ops_mcp_"

// Registry holds every metric the server reports. All methods are safe for
// concurrent use.
type Registry struct {
	version   string
	startedAt time.Time

	mu    sync.Mutex
	tools map[toolKey]*toolStats
	// deployments holds the in-flight counter of each deployment that
	// currently has one; the entry is removed when it drops to zero so the
	// label set cannot grow without bound.
	deployments map[string]*atomic.Int64

	poolSize atomic.Int64

	cmdbHits   atomic.Uint64 // served from the cache within the TTL
	cmdbStale  atomic.Uint64 // served stale while a refresh was due
	cmdbMisses atomic.Uint64 // nothing was cached, so MariaDB was asked

	auditWritten atomic.Uint64
	auditDropped atomic.Uint64
	auditFailed  atomic.Uint64
	auditDepth   atomic.Int64
}

// toolKey identifies one tool_name/error_code label pair. An empty code is a
// successful call.
type toolKey struct {
	tool string
	code string
}

type toolStats struct {
	calls     uint64
	duration  histogram
	respBytes histogram
}

var (
	durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
	byteBuckets     = []float64{1024, 2048, 4096, 8192, 16384, 32768, 65536}
)

// New returns an empty registry. Version is reported as build information.
func New(version string, now time.Time) *Registry {
	return &Registry{
		version:     version,
		startedAt:   now,
		tools:       map[toolKey]*toolStats{},
		deployments: map[string]*atomic.Int64{},
	}
}

// ObserveCall records one finished tool call. code is the final error code,
// or empty for a success; size is the serialized envelope in bytes.
func (r *Registry) ObserveCall(tool, code string, d time.Duration, size int) {
	key := toolKey{tool: tool, code: code}
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.tools[key]
	if !ok {
		s = &toolStats{
			duration:  newHistogram(durationBuckets),
			respBytes: newHistogram(byteBuckets),
		}
		r.tools[key] = s
	}
	s.calls++
	s.duration.observe(d.Seconds())
	s.respBytes.observe(float64(size))
}

// ObserveCMDBLookup records one server resolution: a hit is served from the
// cache within the TTL, a stale one from an expired entry while a refresh
// was due, and anything else is a miss. One lookup counts in exactly one of
// the three. A miss is its own counter rather than the difference between
// the other two and a total: counters read while a lookup is half-recorded
// would subtract past zero and wrap.
func (r *Registry) ObserveCMDBLookup(hit, stale bool) {
	switch {
	case hit:
		r.cmdbHits.Add(1)
	case stale:
		r.cmdbStale.Add(1)
	default:
		r.cmdbMisses.Add(1)
	}
}

// SetPoolSize reports the number of cached MongoDB clients.
func (r *Registry) SetPoolSize(n int) { r.poolSize.Store(int64(n)) }

// AddInflight changes the number of running tool calls for a deployment by
// delta and returns the new per-deployment count.
func (r *Registry) AddInflight(deployment string, delta int) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.deployments[deployment]
	if !ok {
		if delta <= 0 {
			return 0
		}
		c = &atomic.Int64{}
		r.deployments[deployment] = c
	}
	n := c.Add(int64(delta))
	if n <= 0 {
		delete(r.deployments, deployment)
		return 0
	}
	return int(n)
}

// Inflight reports the per-deployment in-flight count; it is used by the
// limiter, which owns the global count.
func (r *Registry) Inflight(deployment string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.deployments[deployment]; ok {
		return int(c.Load())
	}
	return 0
}

// ObserveAudit records one audit record that reached MariaDB, was dropped
// from a full queue, or failed to insert.
func (r *Registry) ObserveAudit(written, dropped, failed bool) {
	if written {
		r.auditWritten.Add(1)
	}
	if dropped {
		r.auditDropped.Add(1)
	}
	if failed {
		r.auditFailed.Add(1)
	}
}

// AddAuditDepth changes the number of audit records waiting to be written.
func (r *Registry) AddAuditDepth(delta int) { r.auditDepth.Add(int64(delta)) }

// Handler serves every metric in the Prometheus text format.
//
// The page is rendered in full before any of it reaches the client.
// Rendering takes r.mu, and a scraper that reads slowly, or stops reading
// and keeps its connection open, would otherwise hold the lock for as long
// as the write blocks. Every tool call goes through the same lock to record
// its metric and its in-flight slot.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var page bytes.Buffer
		r.writeTo(&page)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write(page.Bytes())
	})
}

func (r *Registry) writeTo(w io.Writer) {
	now := time.Now()

	writeHelp(w, "build_info", "gauge", "Build information of mongodb-ops-mcp.")
	fmt.Fprintf(w, "%sbuild_info%s 1\n", prefix, labels("version", r.version))

	writeHelp(w, "uptime_seconds", "gauge", "Seconds since the process started.")
	fmt.Fprintf(w, "%suptime_seconds %.3f\n", prefix, now.Sub(r.startedAt).Seconds())

	writeHelp(w, "tool_calls_total", "counter", "Tool calls by tool name and final error code (empty for success).")
	r.eachTool(func(k toolKey, s *toolStats) {
		fmt.Fprintf(w, "%stool_calls_total%s %d\n", prefix, labels("error_code", k.code, "tool_name", k.tool), s.calls)
	})

	r.writeHistogram(w, "tool_duration_seconds", "Tool call duration in seconds by tool name and final error code.",
		func(s *toolStats) histogram { return s.duration })
	r.writeHistogram(w, "tool_response_bytes", "Serialized envelope size in bytes by tool name and final error code.",
		func(s *toolStats) histogram { return s.respBytes })

	writeHelp(w, "cmdb_cache_lookups_total", "counter", "Server resolutions by cache outcome.")
	for _, o := range []struct {
		result string
		n      uint64
	}{
		{"hit", r.cmdbHits.Load()},
		{"stale", r.cmdbStale.Load()},
		{"miss", r.cmdbMisses.Load()},
	} {
		fmt.Fprintf(w, "%scmdb_cache_lookups_total%s %d\n", prefix, labels("result", o.result), o.n)
	}

	writeHelp(w, "client_pool_size", "gauge", "MongoDB clients currently cached.")
	fmt.Fprintf(w, "%sclient_pool_size %d\n", prefix, r.poolSize.Load())

	writeHelp(w, "inflight_operations", "gauge", "Tool calls currently running, per deployment. The global count is the sum.")
	r.mu.Lock()
	for _, dep := range slices.Sorted(maps.Keys(r.deployments)) {
		fmt.Fprintf(w, "%sinflight_operations%s %d\n", prefix, labels("deployment_name", dep), r.deployments[dep].Load())
	}
	r.mu.Unlock()

	writeHelp(w, "audit_written_total", "counter", "Audit records inserted into MariaDB.")
	fmt.Fprintf(w, "%saudit_written_total %d\n", prefix, r.auditWritten.Load())
	writeHelp(w, "audit_dropped_total", "counter", "Audit records dropped because the queue was full.")
	fmt.Fprintf(w, "%saudit_dropped_total %d\n", prefix, r.auditDropped.Load())
	writeHelp(w, "audit_failed_total", "counter", "Audit inserts that failed; the tool result was unaffected.")
	fmt.Fprintf(w, "%saudit_failed_total %d\n", prefix, r.auditFailed.Load())
	writeHelp(w, "audit_queue_depth", "gauge", "Audit records waiting to be written.")
	fmt.Fprintf(w, "%saudit_queue_depth %d\n", prefix, r.auditDepth.Load())
}

func (r *Registry) eachTool(fn func(toolKey, *toolStats)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, k := range slices.SortedFunc(maps.Keys(r.tools), func(a, b toolKey) int {
		if c := strings.Compare(a.tool, b.tool); c != 0 {
			return c
		}
		return strings.Compare(a.code, b.code)
	}) {
		fn(k, r.tools[k])
	}
}

// writeHistogram writes one series per tool_name/error_code pair: the
// cumulative buckets, then the sum and count. Labels are in alphabetical
// order, as the exposition format convention asks.
func (r *Registry) writeHistogram(w io.Writer, name, help string, pick func(*toolStats) histogram) {
	writeHelp(w, name, "histogram", help)
	r.eachTool(func(k toolKey, s *toolStats) {
		h := pick(s)
		cumulative := uint64(0)
		for i, ub := range h.upper {
			cumulative += h.counts[i]
			upper := fmt.Sprintf("%g", ub)
			fmt.Fprintf(w, "%s%s_bucket%s %d\n", prefix, name,
				labels("error_code", k.code, "le", upper, "tool_name", k.tool), cumulative)
		}
		fmt.Fprintf(w, "%s%s_bucket%s %d\n", prefix, name,
			labels("error_code", k.code, "le", "+Inf", "tool_name", k.tool), h.count)
		base := labels("error_code", k.code, "tool_name", k.tool)
		fmt.Fprintf(w, "%s%s_sum%s %v\n", prefix, name, base, h.sum)
		fmt.Fprintf(w, "%s%s_count%s %d\n", prefix, name, base, h.count)
	})
}

func writeHelp(w io.Writer, name, typ, help string) {
	fmt.Fprintf(w, "# HELP %s%s %s\n# TYPE %s%s %s\n", prefix, name, help, prefix, name, typ)
}

// labels renders label pairs in the order they are given, with Prometheus
// escaping. Empty values are kept, because an empty error_code means
// success.
func labels(kv ...string) string {
	var b strings.Builder
	b.WriteByte('{')
	for i := 0; i < len(kv); i += 2 {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%s=\"%s\"", kv[i], quote(kv[i+1]))
	}
	b.WriteByte('}')
	return b.String()
}

func quote(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return r.Replace(s)
}

type histogram struct {
	upper  []float64
	counts []uint64
	sum    float64
	count  uint64
}

func newHistogram(upper []float64) histogram {
	return histogram{upper: upper, counts: make([]uint64, len(upper))}
}

func (h *histogram) observe(v float64) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return
	}
	for i, ub := range h.upper {
		if v <= ub {
			h.counts[i]++
			break
		}
	}
	h.sum += v
	h.count++
}
