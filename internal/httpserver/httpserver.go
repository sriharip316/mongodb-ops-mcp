// Package httpserver exposes the server over HTTP: the MCP endpoint at the
// root, and beside it the endpoints a deployment checks and scrapes.
package httpserver

import (
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"
)

// Options configures the root handler.
type Options struct {
	// MCP is the SDK's streamable HTTP handler. It owns "/" and every
	// path that is not one of the endpoints below.
	MCP http.Handler
	// Metrics serves the Prometheus page.
	Metrics http.Handler
	// AllowedHosts holds the Host header values that MCP_ALLOWED_HOSTS
	// names, in lower case. A port, on an entry or on a request, is
	// ignored. When empty, only loopback Hosts pass on a loopback
	// listener.
	AllowedHosts []string
	// Ready reports whether the server can serve a tool call, and why not.
	Ready func() (bool, []string)
}

// New returns the root handler.
//
//	GET /healthz  the process is alive
//	GET /readyz   the CMDB is reachable and a MongoDB client exists
//	GET /metrics  tool, cache, pool, in-flight and audit metrics
//	/             the MCP endpoint
func New(o Options) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", getOnly(func(w http.ResponseWriter, _ *http.Request) {
		text(w, http.StatusOK, "ok")
	}))
	mux.HandleFunc("/readyz", getOnly(func(w http.ResponseWriter, _ *http.Request) {
		if ready, reasons := o.Ready(); !ready {
			text(w, http.StatusServiceUnavailable, "not ready: "+strings.Join(reasons, ", "))
			return
		}
		text(w, http.StatusOK, "ready")
	}))
	if o.Metrics != nil {
		mux.Handle("/metrics", getOnly(o.Metrics.ServeHTTP))
	}
	mux.Handle("/", o.MCP)
	return allowHosts(o.AllowedHosts, mux)
}

// Server returns the http.Server to listen with. A client must send its
// headers and body promptly; how long a response may take is not limited,
// because a tool call takes seconds and an SSE stream stays open by design.
func Server(addr string, h http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       time.Minute,
		IdleTimeout:       2 * time.Minute,
	}
}

// getOnly answers 405 to anything but GET and HEAD. The operational paths
// are registered for every method so that a request to them never falls
// through to the MCP endpoint.
func getOnly(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		next(w, r)
	}
}

func text(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	// A probe's answer is only true for the moment it was asked for.
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	fmt.Fprintln(w, body)
}

// allowHosts wraps h in the SDK's DNS-rebinding rule with an allow-list in
// front of it.
//
// The SDK rejects a request served by a loopback listener whose Host header
// names anything but a loopback address: a page in a browser could
// otherwise reach the server through a name that resolves to 127.0.0.1. It
// only wraps the MCP endpoint, so we enforce the same rule across the whole
// mux — covering /healthz, /readyz and /metrics as well. With
// MCP_ALLOWED_HOSTS set, the SDK's switch is turned off so listed Hosts
// pass; without it, the SDK's check stays on for / and this keeps the rule
// on every path.
func allowHosts(allowed []string, next http.Handler) http.Handler {
	list := make(map[string]bool, len(allowed))
	for _, host := range allowed {
		// The port is dropped from an entry exactly as from a request: a
		// Host header carries the port the client used, which the list
		// does not have to repeat.
		if host = hostOf(strings.ToLower(strings.TrimSpace(host))); host != "" {
			list[host] = true
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !hostAllowed(r, list) {
			http.Error(w, fmt.Sprintf("Forbidden: Host %q is not in MCP_ALLOWED_HOSTS", r.Host), http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// hostAllowed reports whether a request's Host header may reach the server. A loopback Host always may. Any other Host must be listed when
// the connection was served by a loopback listener; from a listener on a
// private address the rule does not apply, exactly as in the SDK.
func hostAllowed(r *http.Request, allowed map[string]bool) bool {
	if isLoopback(r.Host) {
		return true
	}
	local, _ := r.Context().Value(http.LocalAddrContextKey).(net.Addr)
	if local == nil || !isLoopback(local.String()) {
		return true
	}
	return allowed[strings.ToLower(hostOf(r.Host))]
}

// hostOf strips the port from a Host header value.
func hostOf(hostPort string) string {
	host, _, err := net.SplitHostPort(hostPort)
	if err != nil {
		return strings.Trim(hostPort, "[]")
	}
	return host
}

// isLoopback reports whether addr, with or without a port, is localhost or
// a loopback address. It is the SDK's own rule, repeated because its helper
// is internal.
func isLoopback(addr string) bool {
	host := hostOf(addr)
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
