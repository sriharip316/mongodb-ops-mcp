// Package app wires the server together and runs it until the process is
// asked to stop.
package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/sriharip316/mongodb-ops-mcp/internal/audit"
	"github.com/sriharip316/mongodb-ops-mcp/internal/cmdb"
	"github.com/sriharip316/mongodb-ops-mcp/internal/config"
	"github.com/sriharip316/mongodb-ops-mcp/internal/guard"
	"github.com/sriharip316/mongodb-ops-mcp/internal/httpserver"
	"github.com/sriharip316/mongodb-ops-mcp/internal/metrics"
	"github.com/sriharip316/mongodb-ops-mcp/internal/mongox"
	"github.com/sriharip316/mongodb-ops-mcp/internal/tools"
)

// Time limits of the shutdown sequence.
const (
	shutdownGrace  = 10 * time.Second // in-flight HTTP requests and MCP sessions
	auditDrainTime = 5 * time.Second  // audit rows still queued
)

// Run loads the configuration, wires the server, and serves until the
// process receives SIGINT or SIGTERM.
//
// args are the command-line arguments after the program name. The server is
// configured by environment variables alone (SPEC.md §7.2); the only
// argument is --version.
func Run(args []string, version string) error {
	if len(args) > 0 {
		switch args[0] {
		case "-version", "--version":
			fmt.Println("mongodb-ops-mcp", version)
			return nil
		default:
			return fmt.Errorf("unknown argument %q: the server is configured by environment variables", args[0])
		}
	}

	cfg, err := config.Load(os.Getenv)
	if err != nil {
		// The one error carries every problem, and never a secret's value.
		return fmt.Errorf("configuration: %w", err)
	}
	// In stdio mode stdout carries the MCP frames, so every log line goes
	// to stderr whatever the transport.
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv, err := newServer(cfg, logger, version)
	if err != nil {
		return err
	}
	defer srv.close()

	logger.InfoContext(ctx, "starting", "version", version, "transport", cfg.Transport)
	if err := srv.run(ctx); err != nil {
		return err
	}
	logger.Info("stopped")
	return nil
}

// server holds the parts of the process that release something.
type server struct {
	cfg    *config.Config
	logger *slog.Logger
	ready  *readiness
	pool   *mongox.Pool
	audit  *audit.Writer
	mcp    *mcp.Server
	deps   *tools.Deps

	// releases run in order at shutdown.
	releases []func() error
}

// newServer opens the CMDB connection and wires the tools to it.
func newServer(cfg *config.Config, logger *slog.Logger, version string) (*server, error) {
	reg := metrics.New(version, time.Now())

	var ca *x509.CertPool
	if cfg.MongoTLSCAFile != "" {
		var err error
		if ca, err = loadCA(cfg.MongoTLSCAFile); err != nil {
			return nil, fmt.Errorf("MONGO_TLS_CA_FILE: %w", err)
		}
	}
	var clientCert *tls.Certificate
	if cfg.MongoTLSCertKeyFile != "" {
		var err error
		if clientCert, err = loadClientCertPair(cfg.MongoTLSCertKeyFile, cfg.MongoTLSCertKeyFile); err != nil {
			return nil, fmt.Errorf("MONGO_TLS_CERT_KEY_FILE: %w", err)
		}
	}

	var cmdbCA *x509.CertPool
	if cfg.CMDBTLSCAFile != "" {
		var err error
		if cmdbCA, err = loadCA(cfg.CMDBTLSCAFile); err != nil {
			return nil, fmt.Errorf("CMDB_TLS_CA_FILE: %w", err)
		}
	}
	var cmdbClientCert *tls.Certificate
	if cfg.CMDBTLSCertFile != "" || cfg.CMDBTLSKeyFile != "" {
		var err error
		if cmdbClientCert, err = loadClientCertPair(cfg.CMDBTLSCertFile, cfg.CMDBTLSKeyFile); err != nil {
			return nil, fmt.Errorf("CMDB_TLS_CERT_FILE/CMDB_TLS_KEY_FILE: %w", err)
		}
	}

	store, err := cmdb.Open(cfg.CMDBDSN, cfg.MongoAuthSource, cmdb.TLSConfig{
		RootCAs:    cmdbCA,
		ClientCert: cmdbClientCert,
	})
	if err != nil {
		// cmdb.Open says what is wrong with the DSN without repeating it.
		return nil, fmt.Errorf("CMDB: %w", err)
	}

	resolver := cmdb.NewResolver(store, store.Validate, cfg.CMDBCacheTTL, reg)
	pool := mongox.NewPool(cfg.ClientPoolMax, reg)
	limiter := guard.NewLimiter(cfg.MaxInflightGlobal, cfg.MaxInflightPerDep, reg)
	creds := mongox.NewCredentials(cfg.MongoAuthMechanism, cfg.MongoUsername, cfg.MongoPassword, cfg.MongoPassFile,
		cfg.MongoAuthSource, cfg.TierPasswords)
	// The audit rows travel to the CMDB under the same account, on a writer
	// of its own so a slow insert never holds up a lookup.
	auditWriter := audit.NewWriter(store.DB(), cfg.AuditQueueSize, cfg.AuditTimeout, reg, logger)
	auditWriter.Start()

	srv := &server{
		cfg: cfg, logger: logger, pool: pool, audit: auditWriter,
		ready: newReadiness(newPinger(store.Ping), pool.Len),
	}
	// The audit rows still in memory are written first: they need the CMDB
	// connection that carries them.
	srv.releases = []func() error{srv.drainAudit, func() error { pool.Close(); return nil }, store.Close}

	srv.deps = &tools.Deps{
		Resolver: resolver,
		Pool:     clientPool{pool},
		Limiter:  limiter,
		Creds:    creds,
		TLS:      mongox.TLSConfig{RootCAs: ca, ClientCert: clientCert},

		MaxPayloadBytes:    cfg.MaxPayloadBytes,
		OpOverheadMS:       cfg.OpOverheadMS,
		MaxTimeMSCeiling:   cfg.MaxTimeMSCeiling,
		MaxLogTailLines:    cfg.MaxLogTailLines,
		MaxLogAttrChars:    cfg.MaxLogAttrChars,
		MaxChunkRanges:     cfg.MaxChunkRanges,
		MaxCurrentOpLimit:  cfg.MaxCurrentOpLimit,
		MaxRawExplainBytes: cfg.MaxRawExplainBytes,
		MaxPipelineStages:  cfg.MaxPipelineStages,
		MaxPipelineBytes:   cfg.MaxPipelineBytes,
		ExplainMaxTimeMS:   cfg.ExplainMaxTimeMS,
		ExplainProdMaxTime: cfg.ExplainProdMaxTime,

		Metrics: reg,
		Audit:   auditWriter,
		Logger:  logger,
		// A gateway-asserted identity is read only from a trusted gateway.
		TrustProxy:   cfg.TrustProxy,
		CallerHeader: cfg.CallerHeader,
	}
	// A record that changed, or went away, disconnects the clients its old
	// form implied.
	resolver.OnChange = srv.deps.OnRecordChange

	srv.mcp = mcp.NewServer(&mcp.Implementation{
		Name:    "mongodb-ops-mcp",
		Title:   "MongoDB Operations Diagnostics",
		Version: version,
	}, &mcp.ServerOptions{Logger: logger})
	srv.mcp.AddReceivingMiddleware(srv.deps.Middleware())
	if err := tools.Register(srv.mcp, srv.deps); err != nil {
		pool.Close()
		_ = store.Close()
		return nil, err
	}
	return srv, nil
}

// run serves on the configured transport until ctx is done.
func (s *server) run(ctx context.Context) error {
	if s.cfg.Transport == config.TransportStdio {
		// A canceled context is how a stdio server is told to stop.
		if err := s.mcp.Run(ctx, &mcp.StdioTransport{}); err != nil && !errors.Is(err, context.Canceled) {
			return fmt.Errorf("stdio transport: %w", err)
		}
		return nil
	}
	listener, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listening on %s: %w", s.cfg.ListenAddr, err)
	}
	return s.serveHTTP(ctx, listener)
}

// serveHTTP serves the MCP endpoint and the operational endpoints on
// listener until ctx is done, then stops taking requests and lets the ones
// in flight finish.
func (s *server) serveHTTP(ctx context.Context, listener net.Listener) error {
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s.mcp },
		&mcp.StreamableHTTPOptions{
			JSONResponse:                 s.cfg.JSONResponse,
			Logger:                       s.logger,
			SessionTimeout:               s.cfg.SessionTimeout,
			MaxRequestBodyBytes:          s.cfg.MaxRequestBytes,
			PropagateRequestCancellation: true,
			// With MCP_ALLOWED_HOSTS set, the SDK's DNS-rebinding check is
			// turned off and applied by httpserver with the allow-list in
			// front of it. Without the list the SDK's own check stays on.
			DisableLocalhostProtection: len(s.cfg.AllowedHosts) > 0,
		})
	root := httpserver.New(httpserver.Options{
		MCP:          handler,
		Metrics:      s.deps.Metrics.Handler(),
		AllowedHosts: s.cfg.AllowedHosts,
		Ready:        s.ready.check,
	})
	srv := httpserver.Server(s.cfg.ListenAddr, root)
	s.logger.InfoContext(ctx, "listening", "addr", listener.Addr().String())

	served := make(chan error, 1)
	go func() { served <- srv.Serve(listener) }()

	select {
	case err := <-served:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
	}

	// The signal context is over, so the grace period runs on its own clock.
	grace, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	// Closing the sessions ends the SSE streams that a plain Shutdown would
	// wait on for as long as the client keeps them open.
	for session := range s.mcp.Sessions() {
		_ = session.Close()
	}
	if err := srv.Shutdown(grace); err != nil {
		return fmt.Errorf("http shutdown: %w", err)
	}
	// Serve has returned by now, with http.ErrServerClosed; anything else it
	// might say is worth a line, since the listener is already gone.
	if serveErr := <-served; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		s.logger.Warn("http server stopped with an error", "error", serveErr)
	}
	return nil
}

// drainAudit writes the rows still queued and stops the writer.
func (s *server) drainAudit() error {
	ctx, cancel := context.WithTimeout(context.Background(), auditDrainTime)
	defer cancel()
	return s.audit.Close(ctx)
}

// close releases what the server holds. A part that fails to release does
// not stop the parts after it.
func (s *server) close() {
	for _, release := range s.releases {
		if err := release(); err != nil {
			s.logger.Warn("shutdown step failed", "error", err)
		}
	}
}

// clientPool fits *mongox.Pool to the pool the tools depend on. The pool's
// Acquire returns its own handle type, and a method can only implement an
// interface method by returning the interface type itself.
type clientPool struct{ *mongox.Pool }

func (p clientPool) Acquire(key mongox.Key, build func() (*options.ClientOptions, error)) (tools.ClientHandle, error) {
	return p.Pool.Acquire(key, build)
}

// loadCA reads the PEM certificates every MongoDB connection trusts.
func loadCA(path string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("no PEM certificate found in the file")
	}
	return pool, nil
}

// loadClientCertPair reads the client certificate chain and private key PEM
// files for mTLS. certPath and keyPath may name the same combined PEM file.
func loadClientCertPair(certPath, keyPath string) (*tls.Certificate, error) {
	certPEM, err := os.ReadFile(certPath)
	if err != nil {
		return nil, err
	}
	keyPEM := certPEM
	if keyPath != certPath {
		keyPEM, err = os.ReadFile(keyPath)
		if err != nil {
			return nil, err
		}
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, err
	}
	return &cert, nil
}

// readiness answers /readyz (SPEC.md §7.3): the CMDB must be reachable and
// at least one MongoDB client must have been created.
type readiness struct {
	ping    *pinger
	clients func() int
}

func newReadiness(ping *pinger, clients func() int) *readiness {
	return &readiness{ping: ping, clients: clients}
}

// check reports whether a tool call can be served, and lists what is
// missing when it cannot.
func (r *readiness) check() (bool, []string) {
	var reasons []string
	if !r.ping.ok() {
		reasons = append(reasons, "cmdb unreachable")
	}
	if r.clients() == 0 {
		reasons = append(reasons, "no mongodb client created yet")
	}
	return len(reasons) == 0, reasons
}

// pingInterval is how long one CMDB ping's answer stands, so that a
// frequent probe does not become a load of its own.
const pingInterval = 5 * time.Second

// pinger caches the outcome of pinging the CMDB.
type pinger struct {
	ping func(context.Context) error
	now  func() time.Time

	mu    sync.Mutex
	last  time.Time // when the CMDB was last pinged; zero before the first
	alive bool      // whether it answered
}

func newPinger(ping func(context.Context) error) *pinger {
	return &pinger{ping: ping, now: time.Now}
}

// ok reports whether the CMDB answered the most recent ping, pinging again
// only when the last answer has aged out.
func (p *pinger) ok() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.last.IsZero() && p.now().Sub(p.last) < pingInterval {
		return p.alive
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	p.alive = p.ping(ctx) == nil
	p.last = p.now()
	return p.alive
}
