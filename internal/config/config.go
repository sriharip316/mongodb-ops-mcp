// Package config loads the server's settings from environment variables and
// validates them. Every variable is read once at startup; nothing can be
// changed by a tool call.
package config

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Environment variable names, as documented in SPEC.md §7.2.
const (
	EnvListenAddr          = "LISTEN_ADDR"
	EnvTransport           = "MCP_TRANSPORT"
	EnvJSONResponse        = "MCP_JSON_RESPONSE"
	EnvMaxRequestBytes     = "MCP_MAX_REQUEST_BYTES"
	EnvSessionTimeout      = "MCP_SESSION_TIMEOUT"
	EnvTrustProxy          = "TRUST_PROXY"
	EnvAllowedHosts        = "MCP_ALLOWED_HOSTS"
	EnvCallerHeader        = "MCP_CALLER_HEADER"
	EnvCMDBDSN             = "CMDB_DSN"
	EnvCMDBCacheTTLSeconds = "CMDB_CACHE_TTL_SECONDS"
	EnvCMDBTLSCAFile       = "CMDB_TLS_CA_FILE"
	EnvCMDBTLSCertFile     = "CMDB_TLS_CERT_FILE"
	EnvCMDBTLSKeyFile      = "CMDB_TLS_KEY_FILE"
	EnvClientPoolMax       = "CLIENT_POOL_MAX"
	EnvMongoUsername       = "MONGO_USERNAME"
	EnvMongoPassword       = "MONGO_PASSWORD"
	EnvMongoPasswordFile   = "MONGO_PASSWORD_FILE"
	EnvMongoAuthSource     = "MONGO_AUTH_SOURCE"
	EnvMongoAuthMechanism  = "MONGO_AUTH_MECHANISM"
	EnvMongoTLSCAFile      = "MONGO_TLS_CA_FILE"
	EnvMongoTLSCertKeyFile = "MONGO_TLS_CERT_KEY_FILE"
	EnvMaxTimeMSCeiling    = "MAX_TIME_MS_CEILING"
	EnvOpOverheadMS        = "OP_OVERHEAD_MS"
	EnvMaxPayloadBytes     = "MAX_PAYLOAD_BYTES"
	EnvMaxLogTailLines     = "MAX_LOG_TAIL_LINES"
	EnvMaxLogAttrChars     = "MAX_LOG_ATTR_CHARS"
	EnvMaxChunkRanges      = "MAX_CHUNK_RANGES"
	EnvMaxCurrentOpLimit   = "MAX_CURRENT_OP_LIMIT"
	EnvMaxRawExplainBytes  = "MAX_RAW_EXPLAIN_BYTES"
	EnvMaxPipelineStages   = "MAX_PIPELINE_STAGES"
	EnvMaxPipelineBytes    = "MAX_PIPELINE_BYTES"
	EnvExplainMaxTimeMS    = "EXPLAIN_MAX_TIME_MS"
	EnvExplainProdMaxTime  = "EXPLAIN_PROD_MAX_TIME_MS"
	EnvMaxInflightGlobal   = "MAX_INFLIGHT_GLOBAL"
	EnvMaxInflightPerDep   = "MAX_INFLIGHT_PER_DEPLOYMENT"
	EnvAuditQueueSize      = "AUDIT_QUEUE_SIZE"
	EnvAuditTimeoutMS      = "AUDIT_TIMEOUT_MS"
)

// EnvMongoTierPassword returns the name of the per-tier password override
// for an env_tier, for example MONGO_PASSWORD_PROD.
func EnvMongoTierPassword(tier string) string {
	return "MONGO_PASSWORD_" + strings.ToUpper(tier)
}

// Transports.
const (
	TransportHTTP  = "http"
	TransportStdio = "stdio"
)

// Supported MongoDB authentication mechanisms.
const (
	AuthMechanismX509 = "MONGODB-X509"
)

// DefaultCallerHeader is the gateway identity header read when TRUST_PROXY
// is true and MCP_CALLER_HEADER is not set.
const DefaultCallerHeader = "X-Forwarded-User"

// Config holds every runtime setting. The zero values are never used: build
// one with Load.
type Config struct {
	// MCP endpoint.
	ListenAddr      string        // LISTEN_ADDR
	Transport       string        // MCP_TRANSPORT: "http" or "stdio"
	JSONResponse    bool          // MCP_JSON_RESPONSE
	MaxRequestBytes int64         // MCP_MAX_REQUEST_BYTES
	SessionTimeout  time.Duration // MCP_SESSION_TIMEOUT
	TrustProxy      bool          // TRUST_PROXY
	AllowedHosts    []string      // MCP_ALLOWED_HOSTS, lower-cased
	CallerHeader    string        // MCP_CALLER_HEADER

	// MariaDB access and caching.
	CMDBDSN         string        // CMDB_DSN; holds a password, never log it
	CMDBCacheTTL    time.Duration // CMDB_CACHE_TTL_SECONDS
	CMDBTLSCAFile   string        // CMDB_TLS_CA_FILE
	CMDBTLSCertFile string        // CMDB_TLS_CERT_FILE
	CMDBTLSKeyFile  string        // CMDB_TLS_KEY_FILE
	// The TLS files above, read and parsed once; each is nil when its
	// variable is unset.
	CMDBTLSCA     *x509.CertPool   // CMDB_TLS_CA_FILE
	CMDBTLSCert   *tls.Certificate // CMDB_TLS_CERT_FILE and CMDB_TLS_KEY_FILE
	ClientPoolMax int              // CLIENT_POOL_MAX

	// Shared MongoDB credentials and TLS.
	MongoUsername       string            // MONGO_USERNAME
	MongoPassword       string            // MONGO_PASSWORD; secret
	MongoPassFile       string            // MONGO_PASSWORD_FILE
	TierPasswords       map[string]string // MONGO_PASSWORD_<ENV_TIER>; secrets
	MongoAuthSource     string            // MONGO_AUTH_SOURCE
	MongoAuthMechanism  string            // MONGO_AUTH_MECHANISM
	MongoTLSCAFile      string            // MONGO_TLS_CA_FILE
	MongoTLSCertKeyFile string            // MONGO_TLS_CERT_KEY_FILE
	MongoTLSCA          *x509.CertPool    // MONGO_TLS_CA_FILE, parsed
	MongoTLSCert        *tls.Certificate  // MONGO_TLS_CERT_KEY_FILE, parsed

	// Deadline and payload guardrails.
	MaxTimeMSCeiling int // MAX_TIME_MS_CEILING
	OpOverheadMS     int // OP_OVERHEAD_MS
	MaxPayloadBytes  int // MAX_PAYLOAD_BYTES

	// Per-tool ceilings.
	MaxLogTailLines    int // MAX_LOG_TAIL_LINES
	MaxLogAttrChars    int // MAX_LOG_ATTR_CHARS
	MaxChunkRanges     int // MAX_CHUNK_RANGES
	MaxCurrentOpLimit  int // MAX_CURRENT_OP_LIMIT
	MaxRawExplainBytes int // MAX_RAW_EXPLAIN_BYTES
	MaxPipelineStages  int // MAX_PIPELINE_STAGES
	MaxPipelineBytes   int // MAX_PIPELINE_BYTES
	ExplainMaxTimeMS   int // EXPLAIN_MAX_TIME_MS
	ExplainProdMaxTime int // EXPLAIN_PROD_MAX_TIME_MS

	// Concurrency guardrails.
	MaxInflightGlobal int // MAX_INFLIGHT_GLOBAL
	MaxInflightPerDep int // MAX_INFLIGHT_PER_DEPLOYMENT

	// Audit delivery.
	AuditQueueSize int           // AUDIT_QUEUE_SIZE
	AuditTimeout   time.Duration // AUDIT_TIMEOUT_MS
}

// Load reads the configuration from getenv (os.Getenv in production) and
// validates it. Every problem is reported, not only the first one, so an
// operator can fix a misconfigured deployment in one pass. AUDIT_RETENTION_DAYS
// is deliberately not read: purging old audit rows is a DBA-owned job.
func Load(getenv func(string) string) (*Config, error) {
	l := &loader{getenv: getenv}
	authMech := l.string(EnvMongoAuthMechanism, "")
	defaultAuthSource := "admin"
	if authMech == AuthMechanismX509 {
		defaultAuthSource = "$external"
	}
	cfg := &Config{
		ListenAddr:      l.string(EnvListenAddr, "127.0.0.1:8080"),
		Transport:       l.string(EnvTransport, TransportHTTP),
		JSONResponse:    l.boolean(EnvJSONResponse, true),
		MaxRequestBytes: l.int64(EnvMaxRequestBytes, 65536),
		SessionTimeout:  l.duration(EnvSessionTimeout, 15*time.Minute),
		TrustProxy:      l.boolean(EnvTrustProxy, false),
		AllowedHosts:    l.hostList(EnvAllowedHosts),
		CallerHeader:    l.headerName(EnvCallerHeader, DefaultCallerHeader),

		CMDBDSN:         l.string(EnvCMDBDSN, ""),
		CMDBCacheTTL:    time.Duration(l.positive(EnvCMDBCacheTTLSeconds, 300)) * time.Second,
		CMDBTLSCAFile:   l.string(EnvCMDBTLSCAFile, ""),
		CMDBTLSCertFile: l.string(EnvCMDBTLSCertFile, ""),
		CMDBTLSKeyFile:  l.string(EnvCMDBTLSKeyFile, ""),
		ClientPoolMax:   l.positive(EnvClientPoolMax, 50),

		MongoUsername:       l.string(EnvMongoUsername, ""),
		MongoPassword:       getenv(EnvMongoPassword),
		MongoPassFile:       l.string(EnvMongoPasswordFile, ""),
		TierPasswords:       tierPasswords(getenv),
		MongoAuthSource:     l.string(EnvMongoAuthSource, defaultAuthSource),
		MongoAuthMechanism:  authMech,
		MongoTLSCAFile:      l.string(EnvMongoTLSCAFile, ""),
		MongoTLSCertKeyFile: l.string(EnvMongoTLSCertKeyFile, ""),

		MaxTimeMSCeiling: l.positive(EnvMaxTimeMSCeiling, 10000),
		OpOverheadMS:     l.nonNegative(EnvOpOverheadMS, 2000),
		MaxPayloadBytes:  l.positive(EnvMaxPayloadBytes, 32768),

		MaxLogTailLines:    l.positive(EnvMaxLogTailLines, 200),
		MaxLogAttrChars:    l.positive(EnvMaxLogAttrChars, 300),
		MaxChunkRanges:     l.positive(EnvMaxChunkRanges, 200),
		MaxCurrentOpLimit:  l.positive(EnvMaxCurrentOpLimit, 100),
		MaxRawExplainBytes: l.positive(EnvMaxRawExplainBytes, 8192),
		MaxPipelineStages:  l.positive(EnvMaxPipelineStages, 50),
		MaxPipelineBytes:   l.positive(EnvMaxPipelineBytes, 16384),
		ExplainMaxTimeMS:   l.positive(EnvExplainMaxTimeMS, 5000),
		ExplainProdMaxTime: l.positive(EnvExplainProdMaxTime, 2000),

		MaxInflightGlobal: l.positive(EnvMaxInflightGlobal, 8),
		MaxInflightPerDep: l.positive(EnvMaxInflightPerDep, 2),

		AuditQueueSize: l.positive(EnvAuditQueueSize, 1024),
		AuditTimeout:   time.Duration(l.positive(EnvAuditTimeoutMS, 2000)) * time.Millisecond,
	}

	l.validate(cfg)
	if len(l.errs) > 0 {
		return nil, errors.Join(l.errs...)
	}
	return cfg, nil
}

// loader parses variables and collects every problem it meets.
type loader struct {
	getenv func(string) string
	errs   []error
}

func (l *loader) fail(key, format string, args ...any) {
	l.errs = append(l.errs, fmt.Errorf("%s: %s", key, fmt.Sprintf(format, args...)))
}

func (l *loader) string(key, def string) string {
	if v := strings.TrimSpace(l.getenv(key)); v != "" {
		return v
	}
	return def
}

func (l *loader) positive(key string, def int) int {
	v := strings.TrimSpace(l.getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		l.fail(key, "%q is not a positive integer", v)
		return def
	}
	return n
}

func (l *loader) nonNegative(key string, def int) int {
	v := strings.TrimSpace(l.getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		l.fail(key, "%q is not a non-negative integer", v)
		return def
	}
	return n
}

func (l *loader) int64(key string, def int64) int64 {
	v := strings.TrimSpace(l.getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n <= 0 {
		l.fail(key, "%q is not a positive integer", v)
		return def
	}
	return n
}

func (l *loader) boolean(key string, def bool) bool {
	v := strings.TrimSpace(l.getenv(key))
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		l.fail(key, "%q is not a boolean", v)
		return def
	}
	return b
}

func (l *loader) duration(key string, def time.Duration) time.Duration {
	v := strings.TrimSpace(l.getenv(key))
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		l.fail(key, "%q is not a positive duration such as 15m or 30s", v)
		return def
	}
	return d
}

func (l *loader) hostList(key string) []string {
	raw := strings.TrimSpace(l.getenv(key))
	if raw == "" {
		return nil
	}
	var hosts []string
	bad := false
	for h := range strings.SplitSeq(raw, ",") {
		h = strings.ToLower(strings.TrimSpace(h))
		if h == "" {
			continue
		}
		if host, port, err := net.SplitHostPort(h); err == nil {
			if host == "" {
				l.fail(key, "%q names no host", h)
				bad = true
				continue
			}
			if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
				l.fail(key, "%q has an invalid port", h)
				bad = true
				continue
			}
		} else if strings.Trim(h, "[]") == "" {
			l.fail(key, "%q names no host", h)
			bad = true
			continue
		}
		if !slices.Contains(hosts, h) {
			hosts = append(hosts, h)
		}
	}
	if len(hosts) == 0 && !bad {
		l.fail(key, "%q names no host", raw)
	}
	return hosts
}

func (l *loader) headerName(key, def string) string {
	name := l.string(key, def)
	for _, c := range name {
		if !isTokenChar(c) {
			l.fail(key, "%q is not a valid HTTP header name", name)
			return def
		}
	}
	return name
}

func tierPasswords(getenv func(string) string) map[string]string {
	var out map[string]string
	for _, tier := range []string{"prod", "staging", "dev"} {
		if v := getenv(EnvMongoTierPassword(tier)); v != "" {
			if out == nil {
				out = map[string]string{}
			}
			out[tier] = v
		}
	}
	return out
}

// validate checks the settings that depend on each other.
func (l *loader) validate(cfg *Config) {
	if cfg.Transport != TransportHTTP && cfg.Transport != TransportStdio {
		l.fail(EnvTransport, "%q is not one of %q, %q", cfg.Transport, TransportHTTP, TransportStdio)
	}
	if cfg.Transport == TransportHTTP {
		if _, _, err := net.SplitHostPort(cfg.ListenAddr); err != nil {
			l.fail(EnvListenAddr, "%q is not a host:port address", cfg.ListenAddr)
		}
	}
	if cfg.CMDBDSN == "" {
		l.fail(EnvCMDBDSN, "is required")
	}
	switch cfg.MongoAuthMechanism {
	case "", AuthMechanismX509:
	default:
		l.fail(EnvMongoAuthMechanism, "must be %q or unset, got %q", AuthMechanismX509, cfg.MongoAuthMechanism)
	}
	if cfg.MongoAuthMechanism == AuthMechanismX509 {
		if cfg.MongoTLSCertKeyFile == "" {
			l.fail(EnvMongoTLSCertKeyFile, "is required when %s is %s", EnvMongoAuthMechanism, AuthMechanismX509)
		}
		if cfg.MongoAuthSource != "$external" {
			l.fail(EnvMongoAuthSource, "must be \"$external\" when %s is %s", EnvMongoAuthMechanism, AuthMechanismX509)
		}
		if cfg.MongoPassword != "" {
			l.fail(EnvMongoPassword, "cannot be set when %s is %s", EnvMongoAuthMechanism, AuthMechanismX509)
		}
		if cfg.MongoPassFile != "" {
			l.fail(EnvMongoPasswordFile, "cannot be set when %s is %s", EnvMongoAuthMechanism, AuthMechanismX509)
		}
		for tier := range cfg.TierPasswords {
			l.fail(EnvMongoTierPassword(tier), "cannot be set when %s is %s", EnvMongoAuthMechanism, AuthMechanismX509)
		}
	} else {
		if cfg.MongoUsername == "" {
			l.fail(EnvMongoUsername, "is required")
		}
		switch {
		case cfg.MongoPassword != "" && cfg.MongoPassFile != "":
			// Two sources would make it ambiguous which password is in force.
			l.fail(EnvMongoPasswordFile, "cannot be combined with %s", EnvMongoPassword)
		case cfg.MongoPassword == "" && cfg.MongoPassFile == "":
			l.fail(EnvMongoPassword, "is required unless %s is set", EnvMongoPasswordFile)
		}
	}
	if cfg.CMDBTLSCAFile != "" {
		cfg.CMDBTLSCA = l.caFile(EnvCMDBTLSCAFile, cfg.CMDBTLSCAFile)
	}
	switch {
	case cfg.CMDBTLSCertFile != "" && cfg.CMDBTLSKeyFile == "":
		l.fail(EnvCMDBTLSKeyFile, "is required when %s is set", EnvCMDBTLSCertFile)
	case cfg.CMDBTLSKeyFile != "" && cfg.CMDBTLSCertFile == "":
		l.fail(EnvCMDBTLSCertFile, "is required when %s is set", EnvCMDBTLSKeyFile)
	case cfg.CMDBTLSCertFile != "" && cfg.CMDBTLSKeyFile != "":
		cfg.CMDBTLSCert = l.certKeyPair(EnvCMDBTLSCertFile, cfg.CMDBTLSCertFile, EnvCMDBTLSKeyFile, cfg.CMDBTLSKeyFile)
	}
	if cfg.MongoTLSCAFile != "" {
		cfg.MongoTLSCA = l.caFile(EnvMongoTLSCAFile, cfg.MongoTLSCAFile)
	}
	if cfg.MongoTLSCertKeyFile != "" {
		cfg.MongoTLSCert = l.certKeyPair(EnvMongoTLSCertKeyFile, cfg.MongoTLSCertKeyFile, EnvMongoTLSCertKeyFile, cfg.MongoTLSCertKeyFile)
	}
	if cfg.ExplainProdMaxTime > cfg.ExplainMaxTimeMS {
		l.fail(EnvExplainProdMaxTime, "%d is above %s (%d)", cfg.ExplainProdMaxTime, EnvExplainMaxTimeMS, cfg.ExplainMaxTimeMS)
	}
	if cfg.ExplainMaxTimeMS > cfg.MaxTimeMSCeiling {
		l.fail(EnvExplainMaxTimeMS, "%d is above %s (%d)", cfg.ExplainMaxTimeMS, EnvMaxTimeMSCeiling, cfg.MaxTimeMSCeiling)
	}
}

// caFile reads the CA file into a pool. A file that cannot be read or holds
// no certificate is reported under key, and nothing is kept.
func (l *loader) caFile(key, path string) *x509.CertPool {
	pem, err := os.ReadFile(path)
	if err != nil {
		l.fail(key, "cannot read %s", path)
		return nil
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		l.fail(key, "%s holds no PEM certificate", path)
		return nil
	}
	return pool
}

// certKeyPair reads the client certificate and key into a TLS certificate.
// certPath and keyPath may point to the same combined PEM file. A problem
// with the certificate is reported under certKey and one with the key under
// keyKey; nothing is kept of a pair that does not parse.
func (l *loader) certKeyPair(certKey, certPath, keyKey, keyPath string) *tls.Certificate {
	certPEM, err := os.ReadFile(certPath)
	if err != nil {
		l.fail(certKey, "cannot read %s", certPath)
		return nil
	}
	keyPEM := certPEM
	if keyPath != certPath {
		keyPEM, err = os.ReadFile(keyPath)
		if err != nil {
			l.fail(keyKey, "cannot read %s", keyPath)
			return nil
		}
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		if certPath == keyPath {
			l.fail(certKey, "%s is not a valid PEM certificate and key pair: %v", certPath, err)
			return nil
		}
		l.fail(certKey, "%s and %s are not a valid PEM certificate and key pair: %v", certPath, keyPath, err)
		return nil
	}
	return &cert
}

func isTokenChar(c rune) bool {
	return c > 32 && c < 127 && !strings.ContainsRune("()<>@,;:\\\"/[]?={}", c)
}
