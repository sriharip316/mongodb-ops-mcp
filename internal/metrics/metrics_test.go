package metrics

import (
	"bytes"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func scrape(t *testing.T, r *Registry) string {
	t.Helper()
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "text/plain") {
		t.Errorf("Content-Type = %q, want text/plain", got)
	}
	return rec.Body.String()
}

// wantLine fails the test unless output contains the exact exposition line.
func wantLine(t *testing.T, output, line string) {
	t.Helper()
	if !strings.Contains("\n"+output+"\n", "\n"+line+"\n") {
		t.Errorf("output lacks the line:\n%s", line)
	}
}

func TestEmptyRegistryStillDescribesEveryMetric(t *testing.T) {
	out := scrape(t, New("v1.2.3", time.Now()))

	for _, name := range []string{
		"build_info", "uptime_seconds", "tool_calls_total", "tool_duration_seconds",
		"tool_response_bytes", "cmdb_cache_lookups_total", "client_pool_size",
		"inflight_operations", "audit_written_total", "audit_dropped_total",
		"audit_failed_total", "audit_queue_depth",
	} {
		if !strings.Contains(out, "# TYPE mongodb_ops_mcp_"+name+" ") {
			t.Errorf("output lacks a TYPE line for %s", name)
		}
	}
	// A scrape with no traffic exports no per-tool series at all: histograms
	// have no series until something is observed, and a deployment at zero
	// in-flight calls is not exported.
	for l := range strings.SplitSeq(out, "\n") {
		if strings.HasPrefix(l, "mongodb_ops_mcp_tool_") || strings.Contains(l, "deployment_name") {
			t.Errorf("unexpected series in an empty scrape: %s", l)
		}
	}
	wantLine(t, out, `mongodb_ops_mcp_build_info{version="v1.2.3"} 1`)
	wantLine(t, out, "mongodb_ops_mcp_client_pool_size 0")
	wantLine(t, out, `mongodb_ops_mcp_cmdb_cache_lookups_total{result="miss"} 0`)
}

func TestObserveCallEmitsCounterAndHistograms(t *testing.T) {
	r := New("dev", time.Now())
	r.ObserveCall("get_db_stats", "", 20*time.Millisecond, 2048)
	r.ObserveCall("get_db_stats", "", 300*time.Millisecond, 4096)
	r.ObserveCall("get_db_stats", "SERVER_BUSY", 2*time.Millisecond, 310)
	out := scrape(t, r)

	wantLine(t, out, `mongodb_ops_mcp_tool_calls_total{error_code="",tool_name="get_db_stats"} 2`)
	wantLine(t, out, `mongodb_ops_mcp_tool_calls_total{error_code="SERVER_BUSY",tool_name="get_db_stats"} 1`)

	// Cumulative buckets: 20ms is in the 0.025 one and 300ms in the 0.5 one.
	const duration = `mongodb_ops_mcp_tool_duration_seconds_bucket{error_code="",le="`
	wantLine(t, out, duration+`0.005",tool_name="get_db_stats"} 0`)
	wantLine(t, out, duration+`0.025",tool_name="get_db_stats"} 1`)
	wantLine(t, out, duration+`0.25",tool_name="get_db_stats"} 1`)
	wantLine(t, out, duration+`0.5",tool_name="get_db_stats"} 2`)
	wantLine(t, out, duration+`+Inf",tool_name="get_db_stats"} 2`)
	wantLine(t, out, `mongodb_ops_mcp_tool_duration_seconds_count{error_code="",tool_name="get_db_stats"} 2`)

	// A size above every bucket lands only in +Inf.
	const size = `mongodb_ops_mcp_tool_response_bytes_bucket{error_code="",le="`
	wantLine(t, out, size+`2048",tool_name="get_db_stats"} 1`)
	wantLine(t, out, size+`4096",tool_name="get_db_stats"} 2`)
	wantLine(t, out, size+`65536",tool_name="get_db_stats"} 2`)
	wantLine(t, out, size+`+Inf",tool_name="get_db_stats"} 2`)
	wantLine(t, out, `mongodb_ops_mcp_tool_response_bytes_sum{error_code="",tool_name="get_db_stats"} 6144`)

	// The failed call has its own series: its 310 bytes fit the first bucket.
	wantLine(t, out, `mongodb_ops_mcp_tool_response_bytes_bucket{error_code="SERVER_BUSY",le="1024",tool_name="get_db_stats"} 1`)
}

func TestCMDBLookupsSplitIntoHitStaleAndMiss(t *testing.T) {
	r := New("dev", time.Now())
	r.ObserveCMDBLookup(true, false)
	r.ObserveCMDBLookup(true, false)
	r.ObserveCMDBLookup(false, true)
	r.ObserveCMDBLookup(false, false)
	out := scrape(t, r)

	wantLine(t, out, `mongodb_ops_mcp_cmdb_cache_lookups_total{result="hit"} 2`)
	wantLine(t, out, `mongodb_ops_mcp_cmdb_cache_lookups_total{result="stale"} 1`)
	wantLine(t, out, `mongodb_ops_mcp_cmdb_cache_lookups_total{result="miss"} 1`)
}

func TestInflightIsPerDeploymentAndCleansUp(t *testing.T) {
	r := New("dev", time.Now())
	if got := r.AddInflight("prod-orders", 1); got != 1 {
		t.Errorf("first add = %d, want 1", got)
	}
	r.AddInflight("prod-orders", 1)
	r.AddInflight("staging-rs", 1)
	out := scrape(t, r)
	wantLine(t, out, `mongodb_ops_mcp_inflight_operations{deployment_name="prod-orders"} 2`)
	wantLine(t, out, `mongodb_ops_mcp_inflight_operations{deployment_name="staging-rs"} 1`)
	if got := r.Inflight("prod-orders"); got != 2 {
		t.Errorf("Inflight = %d, want 2", got)
	}

	r.AddInflight("prod-orders", -2)
	if got := r.Inflight("prod-orders"); got != 0 {
		t.Errorf("Inflight after release = %d, want 0", got)
	}
	if out = scrape(t, r); strings.Contains(out, "prod-orders") {
		t.Error("a deployment at zero in-flight calls must not be exported")
	}
	// Releasing more than was acquired is clamped rather than going negative.
	if got := r.AddInflight("gone", -1); got != 0 {
		t.Errorf("AddInflight on an unknown deployment = %d, want 0", got)
	}
}

func TestAuditCounters(t *testing.T) {
	r := New("dev", time.Now())
	r.ObserveAudit(true, false, false)
	r.ObserveAudit(false, true, false)
	r.ObserveAudit(false, false, true)
	r.AddAuditDepth(3)
	out := scrape(t, r)

	wantLine(t, out, "mongodb_ops_mcp_audit_written_total 1")
	wantLine(t, out, "mongodb_ops_mcp_audit_dropped_total 1")
	wantLine(t, out, "mongodb_ops_mcp_audit_failed_total 1")
	wantLine(t, out, "mongodb_ops_mcp_audit_queue_depth 3")
}

func TestLabelsAreEscaped(t *testing.T) {
	if got := labels("error_code", `a"b\c`, "tool_name", "x"); got != `{error_code="a\"b\\c",tool_name="x"}` {
		t.Errorf("labels = %s", got)
	}
	if got := labels(); got != "{}" {
		t.Errorf("labels() = %s, want {}", got)
	}
	r := New("dev", time.Now())
	r.ObserveCall(`we"ird`, "", time.Second, 10)
	wantLine(t, scrape(t, r), `mongodb_ops_mcp_tool_calls_total{error_code="",tool_name="we\"ird"} 1`)
}

func TestConcurrentUseIsSafe(t *testing.T) {
	r := New("dev", time.Now())
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 200 {
				tool := "tool"
				if i%2 == 0 {
					tool = "other"
				}
				r.ObserveCall(tool, "", time.Duration(i)*time.Millisecond, i*10)
				r.AddInflight("dep", 1)
				r.ObserveCMDBLookup(g%2 == 0, false)
				r.AddInflight("dep", -1)
				if i%50 == 0 {
					_ = scrape(t, r)
				}
			}
		})
	}
	wg.Wait()

	out := scrape(t, r)
	wantLine(t, out, `mongodb_ops_mcp_tool_calls_total{error_code="",tool_name="tool"} 800`)
	// Half the goroutines resolved from the cache and half from MariaDB,
	// and every lookup counted in exactly one outcome.
	wantLine(t, out, `mongodb_ops_mcp_cmdb_cache_lookups_total{result="hit"} 800`)
	wantLine(t, out, `mongodb_ops_mcp_cmdb_cache_lookups_total{result="miss"} 800`)
	if strings.Contains(out, "inflight_operations{") {
		t.Error("in-flight calls leaked")
	}
}

// stalledScraper stands in for a client that stops reading the page and
// keeps its connection open. blocked is set when a tool call cannot record
// its metric while the page is being written to it.
type stalledScraper struct {
	reg     *Registry
	header  http.Header
	body    bytes.Buffer
	blocked bool
}

func (w *stalledScraper) Header() http.Header { return w.header }
func (w *stalledScraper) WriteHeader(int)     {}

func (w *stalledScraper) Write(p []byte) (int, error) {
	if !w.blocked {
		done := make(chan struct{})
		go func() { w.reg.ObserveCall("meanwhile", "", 0, 0); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			w.blocked = true
		}
	}
	w.body.Write(p)
	return len(p), nil
}

// TestScrapeHoldsNoLockWhileWriting: a tool call records its metric and its
// in-flight slot under the registry's lock, so the lock must be released
// before the page is written to a client whose socket may accept nothing
// for as long as it stays open.
func TestScrapeHoldsNoLockWhileWriting(t *testing.T) {
	r := New("dev", time.Now())
	// Enough series for the page to reach the client in more than one write.
	for i := range 10 {
		r.ObserveCall(fmt.Sprintf("tool%d", i), "", time.Second, 10)
	}
	rec := &stalledScraper{reg: r, header: http.Header{}}
	r.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))

	if rec.blocked {
		t.Error("a tool call could not record its metric while a scrape was being written")
	}
	if got := rec.header.Get("Content-Type"); !strings.HasPrefix(got, "text/plain") {
		t.Errorf("Content-Type = %q, want text/plain", got)
	}
	// The page still reaches the client whole.
	wantLine(t, rec.body.String(), `mongodb_ops_mcp_tool_calls_total{error_code="",tool_name="tool9"} 1`)
	wantLine(t, rec.body.String(), `mongodb_ops_mcp_tool_response_bytes_count{error_code="",tool_name="tool9"} 1`)
}

func TestHistogramIgnoresNonFiniteValues(t *testing.T) {
	h := newHistogram([]float64{1, 2})
	for _, v := range []float64{0.5, 1.5, 3} {
		h.observe(v)
	}
	h.observe(math.Inf(1))
	h.observe(math.NaN())
	if h.count != 3 || h.counts[0] != 1 || h.counts[1] != 1 {
		t.Errorf("histogram = %+v, want three finite observations", h)
	}
}
