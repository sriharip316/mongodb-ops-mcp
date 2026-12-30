package httpserver

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
)

// loopback marks a request as served by a loopback listener, which is what
// http.Server puts in the context for a connection accepted on 127.0.0.1.
func loopback(r *http.Request) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), http.LocalAddrContextKey,
		&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8080}))
}

// private marks a request as served by a listener on a private address.
func private(r *http.Request) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), http.LocalAddrContextKey,
		&net.TCPAddr{IP: net.IPv4(10, 20, 0, 5), Port: 8080}))
}

// mcpStub stands in for the SDK handler and reports that a request reached it.
func mcpStub() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	})
}

func get(h http.Handler, target string, prepare func(*http.Request) *http.Request) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, target, nil)
	if prepare != nil {
		r = prepare(r)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec
}

func TestOperationalEndpoints(t *testing.T) {
	ready := false
	var reasons []string
	h := New(Options{
		MCP:     mcpStub(),
		Metrics: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("mongodb_ops_mcp_build_info 1\n")) }),
		Ready:   func() (bool, []string) { return ready, reasons },
	})

	if rec := get(h, "/healthz", nil); rec.Code != http.StatusOK || rec.Body.String() != "ok\n" {
		t.Errorf("healthz = %d %q", rec.Code, rec.Body.String())
	}

	// Not ready until the first MongoDB client exists: the process is
	// alive before it can serve a tool call.
	reasons = []string{"no mongodb client yet"}
	if rec := get(h, "/readyz", nil); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("readyz before the first client = %d, want 503", rec.Code)
	}
	ready, reasons = true, nil
	if rec := get(h, "/readyz", nil); rec.Code != http.StatusOK || rec.Body.String() != "ready\n" {
		t.Errorf("readyz = %d %q", rec.Code, rec.Body.String())
	}
	if cache := get(h, "/readyz", nil).Header().Get("Cache-Control"); cache != "no-store" {
		t.Errorf("a probe's answer must not be cached: %q", cache)
	}

	if rec := get(h, "/metrics", nil); rec.Code != http.StatusOK || rec.Body.String() != "mongodb_ops_mcp_build_info 1\n" {
		t.Errorf("metrics = %d %q", rec.Code, rec.Body.String())
	}

	// The MCP endpoint owns the root, and whatever else is not reserved.
	for _, path := range []string{"/", "/anything"} {
		if rec := get(h, path, nil); rec.Code != http.StatusTeapot {
			t.Errorf("%s = %d, want the MCP handler to answer", path, rec.Code)
		}
	}
	// The operational endpoints are read-only, and a request to them in
	// another method does not fall through to the MCP endpoint.
	post := func(r *http.Request) *http.Request {
		r.Method = http.MethodPost
		return r
	}
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		if rec := get(h, path, post); rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST %s = %d %q, want 405", path, rec.Code, rec.Body.String())
		}
	}
}

// TestHostAllowList covers the SDK's DNS-rebinding rule with the allow-list
// in front of it.
func TestHostAllowList(t *testing.T) {
	tests := []struct {
		name     string
		allowed  []string
		host     string
		listener func(*http.Request) *http.Request
		want     int
	}{
		// Without a list, loopback Hosts pass and other Hosts are rejected on a loopback listener.
		{"no list: unlisted Host on a loopback listener", nil, "mcp.corp.example", loopback, http.StatusForbidden},
		{"no list: loopback Host", nil, "127.0.0.1:8080", loopback, http.StatusTeapot},
		{"no list: unlisted Host from a private listener", nil, "mcp.corp.example", private, http.StatusTeapot},

		{"listed Host, any case", []string{"mcp.corp.example"}, "MCP.Corp.Example", loopback, http.StatusTeapot},
		{"listed Host with a port", []string{"mcp.corp.example"}, "mcp.corp.example:8443", loopback, http.StatusTeapot},
		{"listed Host and port", []string{"mcp.corp.example:8443"}, "mcp.corp.example:8443", loopback, http.StatusTeapot},
		{"listed Host with a port, sent without one", []string{"mcp.corp.example:8443"}, "mcp.corp.example", loopback, http.StatusTeapot},
		{"listed IPv6 Host with a port", []string{"[fd00::1]:8443"}, "[fd00::1]:8443", loopback, http.StatusTeapot},
		{"a listed port admits no other Host", []string{"mcp.corp.example:8443"}, "rebind.evil.example:8443", loopback, http.StatusForbidden},
		{"a port alone lists no Host", []string{":8443"}, "", loopback, http.StatusForbidden},
		{"loopback Host", []string{"mcp.corp.example"}, "localhost:8080", loopback, http.StatusTeapot},
		{"IPv6 loopback Host", []string{"mcp.corp.example"}, "[::1]:8080", loopback, http.StatusTeapot},
		{"unlisted Host on a loopback listener", []string{"mcp.corp.example"}, "rebind.evil.example", loopback, http.StatusForbidden},
		{"private IP Host on a loopback listener", []string{"mcp.corp.example"}, "10.0.0.9:8080", loopback, http.StatusForbidden},
		{"unlisted Host from a private listener", []string{"mcp.corp.example"}, "rebind.evil.example", private, http.StatusTeapot},
		{"empty list entries are ignored", []string{" ,"}, "127.0.0.1:8080", loopback, http.StatusTeapot},
		{"empty list entries do not allow others", []string{" ,"}, "rebind.evil.example", loopback, http.StatusForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := New(Options{MCP: mcpStub(), AllowedHosts: tt.allowed})
			r := httptest.NewRequest(http.MethodPost, "http://"+tt.host+"/", nil)
			r.Host = tt.host
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, tt.listener(r))
			if rec.Code != tt.want {
				t.Errorf("Host %q with %v = %d %q, want %d", tt.host, tt.allowed, rec.Code, rec.Body.String(), tt.want)
			}
		})
	}
}

// TestHostAllowListCoversEveryPath verifies that the Host check covers the
// operational endpoints as well as every MCP path, with or without an
// allow-list.
func TestHostAllowListCoversEveryPath(t *testing.T) {
	rebind := func(r *http.Request) *http.Request {
		r.Host = "rebind.evil.example"
		return loopback(r)
	}
	metrics := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("mongodb_ops_mcp_build_info 1\n"))
	})
	ready := func() (bool, []string) { return false, []string{"x"} }
	for _, allowed := range [][]string{nil, {"mcp.corp.example"}} {
		h := New(Options{MCP: mcpStub(), Metrics: metrics, AllowedHosts: allowed, Ready: ready})
		for _, path := range []string{"/", "/mcp", "/some/other/path", "/healthz", "/readyz", "/metrics"} {
			if rec := get(h, path, rebind); rec.Code != http.StatusForbidden {
				t.Errorf("allowed=%v %s = %d, want 403", allowed, path, rec.Code)
			}
		}
		local := func(r *http.Request) *http.Request {
			r.Host = "127.0.0.1:8080"
			return loopback(r)
		}
		for path, want := range map[string]int{
			"/healthz": http.StatusOK,
			"/readyz":  http.StatusServiceUnavailable,
			"/metrics": http.StatusOK,
		} {
			if rec := get(h, path, local); rec.Code != want {
				t.Errorf("allowed=%v loopback %s = %d, want %d", allowed, path, rec.Code, want)
			}
			if rec := get(h, path, func(r *http.Request) *http.Request {
				r.Host = "rebind.evil.example"
				return private(r)
			}); rec.Code != want {
				t.Errorf("allowed=%v private %s = %d, want %d", allowed, path, rec.Code, want)
			}
		}
	}
}

func TestServerTimeouts(t *testing.T) {
	srv := Server("127.0.0.1:8080", mcpStub())
	if srv.ReadHeaderTimeout <= 0 || srv.ReadTimeout <= 0 || srv.IdleTimeout <= 0 {
		t.Errorf("a client that never finishes a request must not hold a connection: %+v", srv)
	}
	if srv.WriteTimeout != 0 {
		t.Errorf("responses are not timed: a tool call takes seconds and an SSE stream stays open")
	}
	if srv.Addr != "127.0.0.1:8080" {
		t.Errorf("Addr = %q", srv.Addr)
	}
}

// TestServerServesAndShutsDown runs a real listener: one request answered,
// then a clean shutdown.
func TestServerServesAndShutsDown(t *testing.T) {
	srv := Server("127.0.0.1:0", New(Options{MCP: mcpStub(), Ready: func() (bool, []string) { return true, nil }}))
	ln, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()

	res, err := http.Get("http://" + ln.Addr().String() + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Errorf("readyz = %d", res.StatusCode)
	}

	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	// Serve reports the shutdown rather than failing.
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		t.Errorf("Serve returned %v, want http.ErrServerClosed", err)
	}
}
