package cmdb

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"errors"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// queryTimeout bounds every CMDB statement. MariaDB is a dependency of every
// tool call, so a slow one must not hold a diagnostic open.
const queryTimeout = 3 * time.Second

// LookupQuery is the resolution query of SPEC.md §2.2, with one correction.
// As the specification has it, the query filters on r.is_active = TRUE after
// a LEFT JOIN, which drops every server that belongs to no replica set: for
// a mongos or a standalone r.is_active is NULL, and NULL = TRUE is not true,
// so those servers could never resolve. COALESCE keeps the rule for a
// replica set that exists and is inactive, and lets a server without one
// through.
//
// Both placeholders are bound to the same normalized host; the two OR
// branches are served by uk_host_port and the primary key.
const LookupQuery = `SELECT
    s.name AS server_name, s.fqdn, s.port, s.node_type, s.direct_uri,
    r.name AS rs_name, r.role AS rs_role, r.uri AS rs_uri,
    d.name AS deployment_name, d.env_tier, d.mode AS deployment_mode, d.mongos_uri
FROM mongodb_servers s
JOIN mongodb_deployments d ON s.deployment_name = d.name
LEFT JOIN mongodb_replica_sets r ON s.deployment_name = r.deployment_name AND s.rs_name = r.name
WHERE (s.name = ? OR s.fqdn = ?)
  AND s.port = ?
  AND s.is_active = TRUE
  AND d.is_active = TRUE
  AND COALESCE(r.is_active, TRUE) = TRUE
LIMIT 1`

// configServerQuery answers whether a sharded deployment has an active
// config_server replica set (§2.2 step 3).
const configServerQuery = `SELECT 1
FROM mongodb_replica_sets
WHERE deployment_name = ? AND role = 'config_server' AND is_active = TRUE
LIMIT 1`

// TLSConfig holds optional TLS material applied to MariaDB CMDB connections.
type TLSConfig struct {
	RootCAs    *x509.CertPool
	ClientCert *tls.Certificate
}

// Enabled reports whether any custom TLS material is configured.
func (t TLSConfig) Enabled() bool {
	return t.RootCAs != nil || t.ClientCert != nil
}

// Store reads the three CMDB tables. The account behind it holds SELECT on
// exactly those tables, nothing else.
type Store struct {
	db         *sql.DB
	authSource string
}

// Open validates the DSN and opens the pool. authSource is the configured
// MONGO_AUTH_SOURCE, which every stored URI must agree with. No connection
// is made until a statement runs, so an unreachable MariaDB is not a startup
// error: /readyz reports it, and a cached record keeps diagnostics working
// meanwhile.
func Open(dsn, authSource string, tlsCfg TLSConfig) (*Store, error) {
	// The DSN holds a password, so its text is never echoed.
	mysqlCfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, errors.New("CMDB_DSN is not a valid MariaDB DSN")
	}
	if tlsCfg.Enabled() {
		if mysqlCfg.TLSConfig == "false" {
			return nil, errors.New("CMDB_DSN disables TLS (tls=false) while CMDB TLS files are configured")
		}
		if mysqlCfg.TLS == nil {
			mysqlCfg.TLS = &tls.Config{}
		}
		if tlsCfg.RootCAs != nil {
			mysqlCfg.TLS.RootCAs = tlsCfg.RootCAs
		}
		if tlsCfg.ClientCert != nil {
			mysqlCfg.TLS.Certificates = []tls.Certificate{*tlsCfg.ClientCert}
		}
	}
	if mysqlCfg.TLS != nil && mysqlCfg.TLS.MinVersion < tls.VersionTLS12 {
		mysqlCfg.TLS.MinVersion = tls.VersionTLS12
	}
	connector, err := mysql.NewConnector(mysqlCfg)
	if err != nil {
		return nil, errors.New("CMDB_DSN cannot be opened")
	}
	db := sql.OpenDB(connector)
	// A handful of connections is plenty: one lookup per cache miss and
	// one audit writer. A short lifetime lets a MariaDB restart or a
	// password rotation through without a server restart.
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(5 * time.Minute)
	db.SetConnMaxIdleTime(2 * time.Minute)
	return &Store{db: db, authSource: authSource}, nil
}

// DB returns the connection pool, for the audit writer.
func (s *Store) DB() *sql.DB { return s.db }

// Close releases the connections.
func (s *Store) Close() error { return s.db.Close() }

// Ping reports whether MariaDB answers.
func (s *Store) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	return s.db.PingContext(ctx)
}

// Lookup resolves one normalized host and port. A nil record with a nil
// error means no active row matches.
func (s *Store) Lookup(ctx context.Context, host string, port int) (*Record, error) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()

	row := s.db.QueryRowContext(ctx, LookupQuery, host, host, port)
	rec := &Record{}
	var rsName, rsRole, rsURI, mongosURI sql.NullString
	err := row.Scan(
		&rec.ServerName, &rec.FQDN, &rec.Port, &rec.NodeType, &rec.DirectURI,
		&rsName, &rsRole, &rsURI,
		&rec.DeploymentName, &rec.EnvTier, &rec.DeploymentMode, &mongosURI,
	)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		// Missing, wrong port, or an inactive server, replica set or
		// deployment: all look the same to the caller.
		return nil, nil
	case err != nil:
		return nil, s.unavailable(err)
	}
	rec.RSName, rec.RSRole, rec.RSURI, rec.MongosURI = rsName.String, rsRole.String, rsURI.String, mongosURI.String

	if rec.DeploymentMode == ModeSharded {
		var one int
		err := s.db.QueryRowContext(ctx, configServerQuery, rec.DeploymentName).Scan(&one)
		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return nil, s.unavailable(err)
		default:
			rec.HasConfigServer = true
		}
	}
	return rec, nil
}

// Validate runs the consistency checks of §2.2 step 3 on a record, with
// the configured auth source.
func (s *Store) Validate(rec *Record) error {
	return rec.Validate(s.authSource)
}

func (s *Store) unavailable(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return envelope.Err(envelope.CmdbUnavailable,
			"MariaDB did not answer within %s", queryTimeout)
	}
	return envelope.Wrap(err, envelope.CmdbUnavailable, "MariaDB CMDB cannot be read")
}
