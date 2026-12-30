// Package mongox builds MongoDB clients from the URIs stored in the CMDB,
// pools them, runs every command under its own deadline, and maps driver
// errors onto the standard codes of SPEC.md §6.2.
package mongox

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/url"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// Client limits from SPEC.md §3. They are set in code for every client and
// may never come from a stored URI.
const (
	MaxPoolSize            = 2
	MinPoolSize            = 0
	MaxIdleTime            = 60 * time.Second
	ConnectTimeout         = 3 * time.Second
	ServerSelectionTimeout = 3 * time.Second
	// AppName tags the server's connections in logs and currentOp output.
	AppName = "mongodb-ops-mcp"
)

// URIShape says which of the three stored URI contracts of §2.3 a URI must
// satisfy.
type URIShape int

const (
	// ShapeDirect is a direct_uri: one node and directConnection=true.
	ShapeDirect URIShape = iota + 1
	// ShapeReplicaSet is a replica-set uri: member list and replicaSet=<name>.
	ShapeReplicaSet
	// ShapeMongos is a mongos_uri: the mongos list.
	ShapeMongos
)

func (s URIShape) String() string {
	switch s {
	case ShapeDirect:
		return "direct_uri"
	case ShapeReplicaSet:
		return "replica-set uri"
	case ShapeMongos:
		return "mongos_uri"
	default:
		return fmt.Sprintf("URIShape(%d)", int(s))
	}
}

// uriOptions lists the only query options each contract allows. Anything
// else in the URI, including a misspelled one, is a data error: the driver
// silently ignores unknown options, so a typo such as directConnecton=true
// would otherwise go unnoticed.
var uriOptions = map[URIShape][]string{
	ShapeDirect:     {"directConnection", "authSource"},
	ShapeReplicaSet: {"replicaSet", "authSource"},
	ShapeMongos:     {"authSource"},
}

// Credential is the shared service account, passed in code and never stored.
type Credential struct {
	AuthMechanism string
	Username      string
	Password      string
	AuthSource    string
}

// TLSConfig holds shared TLS material applied in code to every MongoDB client.
type TLSConfig struct {
	RootCAs    *x509.CertPool
	ClientCert *tls.Certificate
}

// Enabled reports whether any TLS material is configured.
func (t TLSConfig) Enabled() bool {
	return t.RootCAs != nil || t.ClientCert != nil
}

// ValidateURI checks a stored URI against its §2.3 contract without building
// anything and returns its parsed hosts. Every failure is a CMDB_DATA_ERROR,
// because the URI comes from the CMDB.
func ValidateURI(uri string, shape URIShape, rsName, authSource string) ([]string, error) {
	opts, err := checkURI(uri, shape, rsName, authSource)
	if err != nil {
		return nil, err
	}
	return opts.Hosts, nil
}

// BuildOptions validates a stored URI against its §2.3 contract and returns
// client options with the server's limits and the credential applied in code.
func BuildOptions(uri string, shape URIShape, rsName string, cred Credential, tlsCfg TLSConfig) (*options.ClientOptions, error) {
	opts, err := checkURI(uri, shape, rsName, cred.AuthSource)
	if err != nil {
		return nil, err
	}
	opts.
		SetMaxPoolSize(MaxPoolSize).
		SetMinPoolSize(MinPoolSize).
		SetMaxConnIdleTime(MaxIdleTime).
		SetConnectTimeout(ConnectTimeout).
		SetServerSelectionTimeout(ServerSelectionTimeout).
		SetAppName(AppName).
		// One attempt per command: a transparent retry would run an
		// executing explain a second time while the first may still be
		// running on the server.
		SetRetryReads(false).
		SetRetryWrites(false).
		SetAuth(options.Credential{
			AuthMechanism: cred.AuthMechanism,
			Username:      cred.Username,
			Password:      cred.Password,
			AuthSource:    cred.AuthSource,
		})
	if tlsCfg.Enabled() {
		// TLS settings are shared by all deployments and applied in code.
		cfg := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: tlsCfg.RootCAs}
		if tlsCfg.ClientCert != nil {
			cfg.Certificates = []tls.Certificate{*tlsCfg.ClientCert}
		}
		opts.SetTLSConfig(cfg)
	}
	if err := opts.Validate(); err != nil {
		return nil, envelope.Err(envelope.CmdbDataError, "stored URI cannot be used: %v", err)
	}
	return opts, nil
}

// checkURI validates the URI and returns the parsed driver options, before
// any limit or credential is applied.
func checkURI(uri string, shape URIShape, rsName, authSource string) (*options.ClientOptions, error) {
	bad := func(format string, args ...any) (*options.ClientOptions, error) {
		return nil, envelope.Err(envelope.CmdbDataError, format, args...)
	}

	u, err := url.Parse(uri)
	if err != nil {
		return bad("stored URI cannot be parsed")
	}
	if u.Scheme != "mongodb" {
		return bad("stored URI scheme is %q, want mongodb://", u.Scheme)
	}
	// Credentials never belong in a URI.
	if u.User != nil {
		return bad("stored URI holds credentials; they belong in the environment")
	}
	if u.Host == "" {
		return bad("stored URI names no host")
	}
	if (u.Path != "" && u.Path != "/") || u.Fragment != "" {
		return bad("stored URI must not name a database or a fragment")
	}

	values, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return bad("stored URI query cannot be parsed")
	}
	for key := range values {
		if !slices.Contains(uriOptions[shape], key) {
			return bad("stored URI option %q is not part of the %s contract", key, shape)
		}
	}
	if source := values.Get("authSource"); source != "" && source != authSource {
		return bad("stored URI authSource %q differs from the configured %q", source, authSource)
	}
	switch shape {
	case ShapeDirect:
		if values.Get("directConnection") != "true" {
			return bad("direct_uri must carry directConnection=true")
		}
	case ShapeReplicaSet:
		if values.Get("replicaSet") != rsName {
			return bad("replica-set URI names %q, want the replica set %q", values.Get("replicaSet"), rsName)
		}
	}

	// ApplyURI defers parse errors to Validate, and never rejects an unknown
	// option, which is why the option list was checked above.
	opts := options.Client().ApplyURI(uri)
	if err := opts.Validate(); err != nil {
		return bad("stored URI is malformed: %v", err)
	}
	if opts.Auth != nil && opts.Auth.Username != "" {
		return bad("stored URI holds credentials; they belong in the environment")
	}
	direct := opts.Direct != nil && *opts.Direct
	switch shape {
	case ShapeDirect:
		// The assertion is deliberate: the driver ignores a misspelled
		// directConnection, and without it a single host still discovers
		// the whole replica set and may answer from a different member.
		if !direct || len(opts.Hosts) != 1 {
			return bad("direct_uri must target exactly one node with directConnection=true")
		}
	case ShapeReplicaSet:
		// The driver does not reject directConnection combined with replicaSet.
		if direct || opts.ReplicaSet == nil || *opts.ReplicaSet != rsName {
			return bad("replica-set URI must carry replicaSet=%s and no directConnection", rsName)
		}
	case ShapeMongos:
		if direct || opts.ReplicaSet != nil {
			return bad("mongos URI must list mongos hosts only: no replicaSet, no directConnection")
		}
	}
	return opts, nil
}
