package mongox

import (
	"crypto/tls"
	"crypto/x509"
	"strings"
	"testing"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

func TestBuildOptionsAcceptsTheThreeContracts(t *testing.T) {
	cred := Credential{Username: "svc_ai_ops_ro", Password: "secret", AuthSource: "admin"}
	tests := []struct {
		name  string
		uri   string
		shape URIShape
		rs    string
	}{
		{"direct", "mongodb://node1.corp.local:27018/?directConnection=true&authSource=admin", ShapeDirect, ""},
		{"direct without authSource", "mongodb://node1.corp.local:27018/?directConnection=true", ShapeDirect, ""},
		{"replica set", "mongodb://a.corp.local:27017,b.corp.local:27017/?replicaSet=rs0&authSource=admin", ShapeReplicaSet, "rs0"},
		{"mongos", "mongodb://m1.corp.local:27017,m2.corp.local:27017/?authSource=admin", ShapeMongos, ""},
		{"ipv6 host", "mongodb://[::1]:27018/?directConnection=true&authSource=admin", ShapeDirect, ""},
	}
	for _, tc := range tests {
		opts, err := BuildOptions(tc.uri, tc.shape, tc.rs, cred, TLSConfig{})
		if err != nil {
			t.Errorf("%s: BuildOptions: %v", tc.name, err)
			continue
		}
		if err := opts.Validate(); err != nil {
			t.Errorf("%s: Validate: %v", tc.name, err)
		}
		// Limits come from code, never from the URI.
		if opts.MaxPoolSize == nil || *opts.MaxPoolSize != MaxPoolSize {
			t.Errorf("%s: MaxPoolSize = %v, want %d", tc.name, opts.MaxPoolSize, MaxPoolSize)
		}
		if opts.MinPoolSize == nil || *opts.MinPoolSize != MinPoolSize {
			t.Errorf("%s: MinPoolSize = %v, want %d", tc.name, opts.MinPoolSize, MinPoolSize)
		}
		if opts.MaxConnIdleTime == nil || *opts.MaxConnIdleTime != MaxIdleTime {
			t.Errorf("%s: MaxConnIdleTime = %v, want %s", tc.name, opts.MaxConnIdleTime, MaxIdleTime)
		}
		if opts.ConnectTimeout == nil || *opts.ConnectTimeout != ConnectTimeout {
			t.Errorf("%s: ConnectTimeout = %v, want %s", tc.name, opts.ConnectTimeout, ConnectTimeout)
		}
		if opts.ServerSelectionTimeout == nil || *opts.ServerSelectionTimeout != ServerSelectionTimeout {
			t.Errorf("%s: ServerSelectionTimeout = %v, want %s", tc.name, opts.ServerSelectionTimeout, ServerSelectionTimeout)
		}
		if opts.RetryReads == nil || *opts.RetryReads {
			t.Errorf("%s: RetryReads = %v, want false: a retry would run an executing explain twice", tc.name, opts.RetryReads)
		}
		if opts.AppName == nil || *opts.AppName != AppName {
			t.Errorf("%s: AppName = %v, want %q", tc.name, opts.AppName, AppName)
		}
		auth := opts.Auth
		if auth == nil || auth.Username != cred.Username || auth.Password != cred.Password || auth.AuthSource != cred.AuthSource {
			t.Errorf("%s: Auth = %+v, want the credential from the environment", tc.name, auth)
		}
		if opts.TLSConfig != nil {
			t.Errorf("%s: TLSConfig set without MONGO_TLS_CA_FILE", tc.name)
		}
		// Read preference is applied per operation and never lives on the client.
		if opts.ReadPreference != nil {
			t.Errorf("%s: ReadPreference must not be set on the client", tc.name)
		}
		if opts.Timeout != nil {
			t.Errorf("%s: Timeout must not be set on the client", tc.name)
		}
	}
}

func TestBuildOptionsAssertsTheParsedShape(t *testing.T) {
	cred := Credential{Username: "u", Password: "p", AuthSource: "admin"}
	direct, err := BuildOptions("mongodb://node1.corp.local:27018/?directConnection=true", ShapeDirect, "", cred, TLSConfig{})
	if err != nil {
		t.Fatalf("direct: %v", err)
	}
	// The driver silently ignores a misspelled option; the parsed value is
	// what proves the URI really is direct.
	if direct.Direct == nil || !*direct.Direct || len(direct.Hosts) != 1 {
		t.Errorf("Direct = %v, Hosts = %v, want a single-host direct connection", direct.Direct, direct.Hosts)
	}
	rs, err := BuildOptions("mongodb://a:27017,b:27017/?replicaSet=rs0", ShapeReplicaSet, "rs0", cred, TLSConfig{})
	if err != nil {
		t.Fatalf("replica set: %v", err)
	}
	if rs.ReplicaSet == nil || *rs.ReplicaSet != "rs0" || (rs.Direct != nil && *rs.Direct) {
		t.Errorf("ReplicaSet = %v, Direct = %v", rs.ReplicaSet, rs.Direct)
	}
	mongos, err := BuildOptions("mongodb://m1:27017,m2:27017/", ShapeMongos, "", cred, TLSConfig{})
	if err != nil {
		t.Fatalf("mongos: %v", err)
	}
	if mongos.ReplicaSet != nil || (mongos.Direct != nil && *mongos.Direct) || len(mongos.Hosts) != 2 {
		t.Errorf("mongos: ReplicaSet = %v, Direct = %v, Hosts = %v", mongos.ReplicaSet, mongos.Direct, mongos.Hosts)
	}
}

func TestBuildOptionsRejectsURIsOutsideTheContract(t *testing.T) {
	cred := Credential{Username: "svc_ai_ops_ro", Password: "secret", AuthSource: "admin"}
	tests := []struct {
		name   string
		uri    string
		shape  URIShape
		rs     string
		wantIn string
	}{
		{"credentials in a direct_uri", "mongodb://svc:pw@node1:27018/?directConnection=true", ShapeDirect, "", "credentials"},
		{"credentials in a replica-set uri", "mongodb://svc:pw@a:27017,b:27017/?replicaSet=rs0", ShapeReplicaSet, "rs0", "credentials"},
		{"misspelled directConnection", "mongodb://node1:27018/?directConnecton=true", ShapeDirect, "", `not part of the direct_uri contract`},
		{"direct_uri without directConnection", "mongodb://node1:27018/?authSource=admin", ShapeDirect, "", "directConnection=true"},
		{"direct_uri with two hosts", "mongodb://a:27017,b:27017/?directConnection=true", ShapeDirect, "", "malformed"},
		{"direct_uri combined with replicaSet", "mongodb://a:27017/?directConnection=true&replicaSet=rs0", ShapeDirect, "", `not part of the direct_uri contract`},
		{"replica-set uri with the wrong set", "mongodb://a:27017/?replicaSet=other", ShapeReplicaSet, "rs0", `names "other"`},
		{"replica-set uri without replicaSet", "mongodb://a:27017/?authSource=admin", ShapeReplicaSet, "rs0", `names ""`},
		{"replica-set uri with directConnection", "mongodb://a:27017/?replicaSet=rs0&directConnection=true", ShapeReplicaSet, "rs0", `not part of the replica-set uri contract`},
		{"mongos_uri with replicaSet", "mongodb://m1:27017/?replicaSet=cfg", ShapeMongos, "", `not part of the mongos_uri contract`},
		{"readPreference stored in the URI", "mongodb://a:27017/?replicaSet=rs0&readPreference=secondaryPreferred", ShapeReplicaSet, "rs0", `"readPreference"`},
		{"maxTimeMS stored in the URI", "mongodb://node1:27018/?directConnection=true&maxTimeMS=1000", ShapeDirect, "", `"maxTimeMS"`},
		{"timeoutMS stored in the URI", "mongodb://node1:27018/?directConnection=true&timeoutMS=5000", ShapeDirect, "", `"timeoutMS"`},
		{"pool limit stored in the URI", "mongodb://node1:27018/?directConnection=true&maxPoolSize=50", ShapeDirect, "", `"maxPoolSize"`},
		{"connect timeout stored in the URI", "mongodb://node1:27018/?directConnection=true&connectTimeoutMS=30000", ShapeDirect, "", `"connectTimeoutMS"`},
		{"TLS option stored in the URI", "mongodb://node1:27018/?directConnection=true&tls=true", ShapeDirect, "", `"tls"`},
		{"srv scheme", "mongodb+srv://cluster.corp.local/?authSource=admin", ShapeMongos, "", `scheme is "mongodb+srv"`},
		{"http scheme", "http://node1:27018/", ShapeDirect, "", `scheme is "http"`},
		{"authSource differs from the configured one", "mongodb://node1:27018/?directConnection=true&authSource=other", ShapeDirect, "", `authSource "other"`},
		{"database in the path", "mongodb://node1:27018/admin?directConnection=true", ShapeDirect, "", "must not name a database"},
		{"non-numeric port", "mongodb://node1:abc/?directConnection=true", ShapeDirect, "", "cannot be parsed"},
		{"empty host", "mongodb:///?directConnection=true", ShapeDirect, "", "names no host"},
	}
	for _, tc := range tests {
		opts, err := BuildOptions(tc.uri, tc.shape, tc.rs, cred, TLSConfig{})
		if err == nil {
			t.Errorf("%s: accepted %q", tc.name, tc.uri)
			continue
		}
		if opts != nil {
			t.Errorf("%s: options returned alongside an error", tc.name)
		}
		if !envelope.IsCode(err, envelope.CmdbDataError) {
			t.Errorf("%s: code = %v, want CMDB_DATA_ERROR", tc.name, err)
		}
		if !strings.Contains(err.Error(), tc.wantIn) {
			t.Errorf("%s: error %q does not explain the problem (%q)", tc.name, err, tc.wantIn)
		}
		if strings.Contains(err.Error(), "secret") {
			t.Errorf("%s: error leaks the password", tc.name)
		}
	}
}

func TestBuildOptionsEnablesTLSFromTheCAFile(t *testing.T) {
	cred := Credential{Username: "u", Password: "p", AuthSource: "admin"}
	ca := x509.NewCertPool()
	opts, err := BuildOptions("mongodb://node1:27018/?directConnection=true", ShapeDirect, "", cred, TLSConfig{RootCAs: ca})
	if err != nil {
		t.Fatalf("BuildOptions: %v", err)
	}
	if opts.TLSConfig == nil {
		t.Fatal("TLSConfig = nil, want TLS enabled by MONGO_TLS_CA_FILE")
	}
	if opts.TLSConfig.RootCAs != ca {
		t.Error("TLSConfig.RootCAs is not the configured CA")
	}
	if opts.TLSConfig.MinVersion < tls.VersionTLS12 {
		t.Errorf("MinVersion = %#x, want at least TLS 1.2", opts.TLSConfig.MinVersion)
	}
}

func TestBuildOptionsEnablesMTLSAndX509(t *testing.T) {
	ca := x509.NewCertPool()
	cert := &tls.Certificate{Certificate: [][]byte{[]byte("leaf")}}

	// mTLS with both CA and client certificate.
	cred := Credential{AuthMechanism: "MONGODB-X509", AuthSource: "$external"}
	opts, err := BuildOptions("mongodb://node1:27018/?directConnection=true", ShapeDirect, "", cred, TLSConfig{
		RootCAs:    ca,
		ClientCert: cert,
	})
	if err != nil {
		t.Fatalf("BuildOptions mTLS+X509: %v", err)
	}
	if opts.TLSConfig == nil || len(opts.TLSConfig.Certificates) != 1 {
		t.Fatalf("TLSConfig.Certificates = %v, want 1 client cert", opts.TLSConfig)
	}
	if opts.TLSConfig.RootCAs != ca {
		t.Error("TLSConfig.RootCAs is not the configured CA")
	}
	if opts.Auth == nil || opts.Auth.AuthMechanism != "MONGODB-X509" || opts.Auth.AuthSource != "$external" {
		t.Errorf("Auth = %+v, want MONGODB-X509 with $external", opts.Auth)
	}

	// Client certificate alone (system RootCAs) still enables TLS.
	opts, err = BuildOptions("mongodb://node1:27018/?directConnection=true", ShapeDirect, "", cred, TLSConfig{
		ClientCert: cert,
	})
	if err != nil {
		t.Fatalf("BuildOptions clientCert-only: %v", err)
	}
	if opts.TLSConfig == nil || len(opts.TLSConfig.Certificates) != 1 || opts.TLSConfig.RootCAs != nil {
		t.Errorf("TLSConfig = %+v, want 1 cert with nil RootCAs (system CAs)", opts.TLSConfig)
	}
}

func TestShapeNamesMatchTheSpec(t *testing.T) {
	tests := map[URIShape]string{
		ShapeDirect:     "direct_uri",
		ShapeReplicaSet: "replica-set uri",
		ShapeMongos:     "mongos_uri",
		URIShape(9):     "URIShape(9)",
	}
	for shape, want := range tests {
		if got := shape.String(); got != want {
			t.Errorf("URIShape(%d).String() = %q, want %q", shape, got, want)
		}
	}
}
