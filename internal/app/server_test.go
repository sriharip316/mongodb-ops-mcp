package app

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"maps"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/sriharip316/mongodb-ops-mcp/internal/config"
)

// cmdbless is a complete configuration pointing at a CMDB that is not
// there: port 1 refuses every connection at once.
func cmdbless(extra map[string]string) func(string) string {
	env := map[string]string{
		"CMDB_DSN":       "mcp_ops:not-the-password@tcp(127.0.0.1:1)/agent_cmdb",
		"MONGO_USERNAME": "svc_ai_ops_ro",
		"MONGO_PASSWORD": "also-not-logged",
		"LISTEN_ADDR":    "127.0.0.1:0",
	}
	maps.Copy(env, extra)
	return func(key string) string { return env[key] }
}

// quietLogger is the logger the servers under test log to.
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// startHTTP serves the real wiring on a loopback listener until the test
// ends, and returns its base URL.
func startHTTP(t *testing.T, cfg *config.Config) string {
	t.Helper()
	srv, err := newServer(cfg, quietLogger(), "test")
	if err != nil {
		t.Fatalf("newServer: %v", err)
	}
	t.Cleanup(srv.close)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- srv.serveHTTP(ctx, listener) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-served:
			if err != nil {
				t.Errorf("serveHTTP returned %v after the context was canceled", err)
			}
		case <-time.After(shutdownGrace + 5*time.Second):
			t.Error("serveHTTP did not return after the context was canceled")
		}
	})
	return "http://" + listener.Addr().String()
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, string(body)
}

func TestRunArguments(t *testing.T) {
	t.Run("version", func(t *testing.T) {
		if err := Run([]string{"--version"}, "1.2.3"); err != nil {
			t.Fatalf("Run(--version) = %v", err)
		}
	})
	t.Run("an unknown argument is refused", func(t *testing.T) {
		err := Run([]string{"--listen", ":8080"}, "dev")
		if err == nil || !strings.Contains(err.Error(), "--listen") {
			t.Errorf("Run = %v, want a complaint about --listen", err)
		}
	})
}

// TestRunReportsConfigurationWithoutSecrets: every missing or contradictory
// setting is named, and a secret's value never reaches the error.
func TestRunReportsConfigurationWithoutSecrets(t *testing.T) {
	t.Setenv("CMDB_DSN", "mcp_ops:dsn-password-marker@tcp(db)/agent_cmdb")
	t.Setenv("MONGO_USERNAME", "svc")
	t.Setenv("MONGO_PASSWORD", "mongo-password-marker")
	t.Setenv("MONGO_PASSWORD_FILE", "/run/secrets/mongo")
	t.Setenv("MAX_TIME_MS_CEILING", "100")

	err := Run(nil, "dev")
	if err == nil {
		t.Fatal("Run succeeded with a contradictory and out-of-range configuration")
	}
	for _, want := range []string{"configuration:", "MONGO_PASSWORD", "MAX_TIME_MS_CEILING"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error lacks %q: %v", want, err)
		}
	}
	for _, secret := range []string{"dsn-password-marker", "mongo-password-marker"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error carries the secret %q: %v", secret, err)
		}
	}
}

// TestServeHTTPWithoutCMDB runs the real wiring against a CMDB that cannot
// be reached: the process is alive and not ready, the catalog is served,
// and a tool call comes back as the envelope an agent branches on.
func TestServeHTTPWithoutCMDB(t *testing.T) {
	cfg, err := config.Load(cmdbless(nil))
	if err != nil {
		t.Fatal(err)
	}
	base := startHTTP(t, cfg)

	// The listener accepts before the server serves on it.
	var status int
	var body string
	for range 50 {
		if status, body = get(t, base+"/healthz"); status == http.StatusOK {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if status != http.StatusOK || body != "ok\n" {
		t.Errorf("healthz = %d %q", status, body)
	}

	// Not ready: the CMDB cannot be reached and no MongoDB client exists.
	status, body = get(t, base+"/readyz")
	if status != http.StatusServiceUnavailable {
		t.Errorf("readyz = %d, want 503", status)
	}
	for _, reason := range []string{"cmdb unreachable", "no mongodb client created yet"} {
		if !strings.Contains(body, reason) {
			t.Errorf("readyz = %q, want it to say %q", body, reason)
		}
	}

	status, body = get(t, base+"/metrics")
	if status != http.StatusOK || !strings.Contains(body, "mongodb_ops_mcp_build_info") {
		t.Errorf("metrics = %d %q", status, body)
	}

	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "dev"}, nil)
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: base}, nil)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = session.Close() }()

	list, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	if len(list.Tools) != 14 {
		t.Errorf("tools listed = %d, want 14", len(list.Tools))
	}

	call, err := session.CallTool(t.Context(), &mcp.CallToolParams{
		Name:      "resolve_server_topology",
		Arguments: map[string]any{"server_name": "mongo-a"},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if !call.IsError {
		t.Fatalf("a call that cannot reach the CMDB is an error result: %+v", call)
	}
	envelope, _ := call.StructuredContent.(map[string]any)
	failure, _ := envelope["error"].(map[string]any)
	if failure["code"] != "CMDB_UNAVAILABLE" || failure["retryable"] != true {
		t.Errorf("error = %v, want a retryable CMDB_UNAVAILABLE", envelope["error"])
	}
}

// TestAllowedHostsThroughTheSDK: without MCP_ALLOWED_HOSTS the SDK rejects
// a public Host header on its own; with the list, the SDK's check gives way
// to the server's, and a listed Host reaches the MCP endpoint.
func TestAllowedHostsThroughTheSDK(t *testing.T) {
	// The MCP handler answers an empty POST with 400; the host guard, when
	// it refuses, answers 403 first.
	const reachedMCP = http.StatusBadRequest
	tests := []struct {
		name    string
		allowed string
		host    string
		want    int
	}{
		{"no list: the SDK rejects a public Host", "", "mcp.corp.example", http.StatusForbidden},
		{"listed Host passes", "mcp.corp.example, other.corp.example", "mcp.corp.example", reachedMCP},
		{"unlisted Host is rejected", "mcp.corp.example", "rebind.evil.example", http.StatusForbidden},
		{"loopback Host always passes", "mcp.corp.example", "127.0.0.1", reachedMCP},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := config.Load(cmdbless(map[string]string{"MCP_ALLOWED_HOSTS": tt.allowed}))
			if err != nil {
				t.Fatal(err)
			}
			base := startHTTP(t, cfg)

			req, err := http.NewRequest(http.MethodPost, base+"/", strings.NewReader("{}"))
			if err != nil {
				t.Fatal(err)
			}
			req.Host = tt.host
			req.Header.Set("Content-Type", "application/json")
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			res.Body.Close()
			if res.StatusCode != tt.want {
				t.Errorf("Host %q with MCP_ALLOWED_HOSTS=%q = %d, want %d",
					tt.host, tt.allowed, res.StatusCode, tt.want)
			}
		})
	}
}

func TestPingerCachesItsAnswer(t *testing.T) {
	calls := 0
	now := time.Unix(0, 0)
	p := newPinger(func(context.Context) error { calls++; return nil })
	p.now = func() time.Time { return now }

	if !p.ok() || calls != 1 {
		t.Fatalf("the first check pinged %d times and reported %v", calls, p.ok())
	}
	for range 20 {
		p.ok()
	}
	if calls != 1 {
		t.Errorf("within the interval one ping serves every probe: %d pings", calls)
	}
	now = now.Add(pingInterval)
	p.ok()
	if calls != 2 {
		t.Errorf("an aged answer is replaced: %d pings", calls)
	}

	down := newPinger(func(context.Context) error { return errors.New("connection refused") })
	if down.ok() {
		t.Error("a CMDB that cannot be reached is reported as such")
	}
	// The failure stands until it ages out rather than being retried on
	// every probe.
	down.ping = func(context.Context) error { calls++; return nil }
	if down.ok() || calls != 2 {
		t.Errorf("a failed answer is cached too: ok = %v, extra pings = %d", down.ok(), calls-2)
	}
}

func TestReadiness(t *testing.T) {
	down := errors.New("connection refused")
	// Each scenario gets a pinger of its own: a ping's answer stands for
	// pingInterval, so one pinger cannot change its mind within a test.
	ping := func(err error) *pinger {
		return newPinger(func(context.Context) error { return err })
	}
	tests := []struct {
		name    string
		ping    *pinger
		clients int
		ready   bool
		reasons []string
	}{
		{"nothing is up", ping(down), 0, false, []string{"cmdb unreachable", "no mongodb client created yet"}},
		{"CMDB down", ping(down), 1, false, []string{"cmdb unreachable"}},
		{"no MongoDB client yet", ping(nil), 0, false, []string{"no mongodb client created yet"}},
		{"everything is up", ping(nil), 1, true, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newReadiness(tt.ping, func() int { return tt.clients })
			ready, reasons := r.check()
			if ready != tt.ready || !slices.Equal(reasons, tt.reasons) {
				t.Errorf("check = %v, %v; want %v, %v", ready, reasons, tt.ready, tt.reasons)
			}
		})
	}
}

// TestLoadCA reads a CA file the way a deployment hands one over. The
// certificate is generated here: a real CA's key is not something a test
// keeps.
func TestLoadCA(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "mongodb-lab-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if pool, err := loadCA(path); err != nil || pool == nil {
		t.Errorf("loadCA = %v, %v", pool, err)
	}

	empty := filepath.Join(t.TempDir(), "empty.pem")
	if err := os.WriteFile(empty, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadCA(empty); err == nil {
		t.Error("a file without a certificate is refused at startup")
	}
	if _, err := loadCA(filepath.Join(t.TempDir(), "missing.pem")); err == nil {
		t.Error("a missing file is refused at startup")
	}

	// Combined client cert+key PEM for mTLS.
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	combined := filepath.Join(t.TempDir(), "client.pem")
	if err := os.WriteFile(combined, append(certPEM, keyPEM...), 0o600); err != nil {
		t.Fatal(err)
	}
	if cert, err := loadClientCertPair(combined, combined); err != nil || cert == nil {
		t.Errorf("loadClientCertPair(combined) = %v, %v", cert, err)
	}
	if _, err := loadClientCertPair(path, path); err == nil {
		t.Error("a cert-only file without a private key is refused at startup")
	}
	if _, err := loadClientCertPair(filepath.Join(t.TempDir(), "missing.pem"), combined); err == nil {
		t.Error("a missing client cert file is refused at startup")
	}

	// Separate client cert and key PEM files for MariaDB CMDB mTLS.
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if cert, err := loadClientCertPair(certFile, keyFile); err != nil || cert == nil {
		t.Errorf("loadClientCertPair(separate) = %v, %v", cert, err)
	}
	if _, err := loadClientCertPair(certFile, filepath.Join(dir, "missing-key.pem")); err == nil {
		t.Error("a missing client key file is refused at startup")
	}

	// newServer accepts valid CMDB TLS config and rejects tls=false conflict without leaking DSN secret.
	cfg, err := config.Load(cmdbless(map[string]string{
		"CMDB_TLS_CA_FILE":   path,
		"CMDB_TLS_CERT_FILE": certFile,
		"CMDB_TLS_KEY_FILE":  keyFile,
	}))
	if err != nil {
		t.Fatalf("config.Load with CMDB TLS: %v", err)
	}
	srv, err := newServer(cfg, quietLogger(), "test")
	if err != nil {
		t.Fatalf("newServer with CMDB TLS: %v", err)
	}
	srv.close()

	conflictCfg, err := config.Load(cmdbless(map[string]string{
		"CMDB_DSN":         "mcp_ops:secret-marker@tcp(127.0.0.1:1)/agent_cmdb?tls=false",
		"CMDB_TLS_CA_FILE": path,
	}))
	if err != nil {
		t.Fatalf("config.Load conflict case: %v", err)
	}
	if _, err := newServer(conflictCfg, quietLogger(), "test"); err == nil {
		t.Fatal("newServer accepted tls=false alongside CMDB_TLS_CA_FILE")
	} else if strings.Contains(err.Error(), "secret-marker") {
		t.Errorf("error %q leaks DSN password", err)
	}
}
