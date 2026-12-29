package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"maps"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// base returns an environment that satisfies every requirement, so a test can
// change one variable at a time.
func base() map[string]string {
	return map[string]string{
		EnvCMDBDSN:       "mcp_ops:secret@(10.20.0.5:3306)/agent_cmdb",
		EnvMongoUsername: "svc_ai_ops_ro",
		EnvMongoPassword: "from-secret-store",
	}
}

func load(t *testing.T, env map[string]string) (*Config, error) {
	t.Helper()
	return Load(func(key string) string { return env[key] })
}

func TestDefaults(t *testing.T) {
	cfg, err := load(t, base())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := &Config{
		ListenAddr:      "127.0.0.1:8080",
		Transport:       "http",
		JSONResponse:    true,
		MaxRequestBytes: 65536,
		SessionTimeout:  15 * time.Minute,
		TrustProxy:      false,
		AllowedHosts:    nil,
		CallerHeader:    "X-Forwarded-User",

		CMDBDSN:       "mcp_ops:secret@(10.20.0.5:3306)/agent_cmdb",
		CMDBCacheTTL:  5 * time.Minute,
		ClientPoolMax: 50,

		MongoUsername:   "svc_ai_ops_ro",
		MongoPassword:   "from-secret-store",
		TierPasswords:   nil,
		MongoAuthSource: "admin",

		MaxTimeMSCeiling: 10000,
		OpOverheadMS:     2000,
		MaxPayloadBytes:  32768,

		MaxLogTailLines:    200,
		MaxLogAttrChars:    300,
		MaxChunkRanges:     200,
		MaxCurrentOpLimit:  100,
		MaxRawExplainBytes: 8192,
		MaxPipelineStages:  50,
		MaxPipelineBytes:   16384,
		ExplainMaxTimeMS:   5000,
		ExplainProdMaxTime: 2000,

		MaxInflightGlobal: 8,
		MaxInflightPerDep: 2,

		AuditQueueSize: 1024,
		AuditTimeout:   2 * time.Second,
	}
	if !reflect.DeepEqual(cfg, want) {
		t.Errorf("defaults differ:\n got %+v\nwant %+v", *cfg, *want)
	}
}

func TestEveryVariableCanBeOverridden(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM := selfSignedPair(t)
	caPath := filepath.Join(dir, "cmdb-ca.pem")
	certPath := filepath.Join(dir, "cmdb-cert.pem")
	keyPath := filepath.Join(dir, "cmdb-key.pem")
	for p, b := range map[string][]byte{caPath: certPEM, certPath: certPEM, keyPath: keyPEM} {
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	env := map[string]string{
		EnvListenAddr:                "0.0.0.0:9090",
		EnvTransport:                 "stdio",
		EnvJSONResponse:              "false",
		EnvMaxRequestBytes:           "4096",
		EnvSessionTimeout:            "30s",
		EnvTrustProxy:                "true",
		EnvAllowedHosts:              "MCP.Corp.Local, mcp2.corp.local ,mcp.corp.local",
		EnvCallerHeader:              "X-Authenticated-User",
		EnvCMDBCacheTTLSeconds:       "60",
		EnvCMDBTLSCAFile:             caPath,
		EnvCMDBTLSCertFile:           certPath,
		EnvCMDBTLSKeyFile:            keyPath,
		EnvClientPoolMax:             "7",
		EnvMongoAuthSource:           "other",
		EnvMaxTimeMSCeiling:          "20000",
		EnvOpOverheadMS:              "0",
		EnvMaxPayloadBytes:           "1024",
		EnvMaxLogTailLines:           "10",
		EnvMaxLogAttrChars:           "20",
		EnvMaxChunkRanges:            "30",
		EnvMaxCurrentOpLimit:         "40",
		EnvMaxRawExplainBytes:        "50",
		EnvMaxPipelineStages:         "60",
		EnvMaxPipelineBytes:          "70",
		EnvExplainMaxTimeMS:          "15000",
		EnvExplainProdMaxTime:        "3000",
		EnvMaxInflightGlobal:         "16",
		EnvMaxInflightPerDep:         "4",
		EnvAuditQueueSize:            "32",
		EnvAuditTimeoutMS:            "500",
		EnvMongoTierPassword("prod"): "prod-only",
		EnvMongoTierPassword("dev"):  "dev-only",
	}
	maps.Copy(env, base())

	cfg, err := load(t, env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	checks := []struct {
		name string
		got  any
		want any
	}{
		{"ListenAddr", cfg.ListenAddr, "0.0.0.0:9090"},
		{"Transport", cfg.Transport, "stdio"},
		{"JSONResponse", cfg.JSONResponse, false},
		{"MaxRequestBytes", cfg.MaxRequestBytes, int64(4096)},
		{"SessionTimeout", cfg.SessionTimeout, 30 * time.Second},
		{"TrustProxy", cfg.TrustProxy, true},
		{"AllowedHosts", strings.Join(cfg.AllowedHosts, "|"), "mcp.corp.local|mcp2.corp.local"},
		{"CallerHeader", cfg.CallerHeader, "X-Authenticated-User"},
		{"CMDBCacheTTL", cfg.CMDBCacheTTL, time.Minute},
		{"CMDBTLSCAFile", cfg.CMDBTLSCAFile, caPath},
		{"CMDBTLSCertFile", cfg.CMDBTLSCertFile, certPath},
		{"CMDBTLSKeyFile", cfg.CMDBTLSKeyFile, keyPath},
		{"ClientPoolMax", cfg.ClientPoolMax, 7},
		{"MongoAuthSource", cfg.MongoAuthSource, "other"},
		{"MaxTimeMSCeiling", cfg.MaxTimeMSCeiling, 20000},
		{"OpOverheadMS", cfg.OpOverheadMS, 0},
		{"MaxPayloadBytes", cfg.MaxPayloadBytes, 1024},
		{"MaxLogTailLines", cfg.MaxLogTailLines, 10},
		{"MaxLogAttrChars", cfg.MaxLogAttrChars, 20},
		{"MaxChunkRanges", cfg.MaxChunkRanges, 30},
		{"MaxCurrentOpLimit", cfg.MaxCurrentOpLimit, 40},
		{"MaxRawExplainBytes", cfg.MaxRawExplainBytes, 50},
		{"MaxPipelineStages", cfg.MaxPipelineStages, 60},
		{"MaxPipelineBytes", cfg.MaxPipelineBytes, 70},
		{"ExplainMaxTimeMS", cfg.ExplainMaxTimeMS, 15000},
		{"ExplainProdMaxTime", cfg.ExplainProdMaxTime, 3000},
		{"MaxInflightGlobal", cfg.MaxInflightGlobal, 16},
		{"MaxInflightPerDep", cfg.MaxInflightPerDep, 4},
		{"AuditQueueSize", cfg.AuditQueueSize, 32},
		{"AuditTimeout", cfg.AuditTimeout, 500 * time.Millisecond},
		{"prod password", cfg.TierPasswords["prod"], "prod-only"},
		{"dev password", cfg.TierPasswords["dev"], "dev-only"},
		{"staging password", cfg.TierPasswords["staging"], ""},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
	if cfg.CMDBTLSCA == nil || cfg.CMDBTLSCert == nil {
		t.Error("the CMDB TLS files were not parsed")
	}
}

func TestPasswordMayComeFromAFile(t *testing.T) {
	env := base()
	delete(env, EnvMongoPassword)
	env[EnvMongoPasswordFile] = "/run/secrets/mongo_password"

	cfg, err := load(t, env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.MongoPassFile != "/run/secrets/mongo_password" || cfg.MongoPassword != "" {
		t.Errorf("MongoPassFile = %q, MongoPassword = %q", cfg.MongoPassFile, cfg.MongoPassword)
	}
}

func TestPasswordIsNotTrimmed(t *testing.T) {
	env := base()
	env[EnvMongoPassword] = " padded "
	cfg, err := load(t, env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.MongoPassword != " padded " {
		t.Errorf("MongoPassword = %q, want the exact value: spaces can be part of a password", cfg.MongoPassword)
	}
}

func TestProblemsAreReportedTogether(t *testing.T) {
	env := map[string]string{
		EnvTransport:       "grpc",
		EnvListenAddr:      "8080",
		EnvJSONResponse:    "maybe",
		EnvSessionTimeout:  "soon",
		EnvMaxPayloadBytes: "0",
		EnvClientPoolMax:   "many",
		EnvMaxRequestBytes: "-1",
		EnvOpOverheadMS:    "-5",
		EnvAllowedHosts:    " , ",
		EnvCallerHeader:    "X Forwarded User",
	}

	_, err := load(t, env)
	if err == nil {
		t.Fatal("Load succeeded with a broken environment")
	}
	msg := err.Error()
	for _, key := range []string{
		EnvTransport, EnvJSONResponse, EnvSessionTimeout, EnvMaxPayloadBytes,
		EnvClientPoolMax, EnvMaxRequestBytes, EnvOpOverheadMS, EnvAllowedHosts, EnvCallerHeader,
		EnvCMDBDSN, EnvMongoUsername, EnvMongoPassword,
	} {
		if !strings.Contains(msg, key+":") {
			t.Errorf("error does not name %s:\n%s", key, msg)
		}
	}
	// The value of a setting must be quoted back so the operator sees what
	// was actually read.
	if !strings.Contains(msg, `"many"`) || !strings.Contains(msg, `"soon"`) {
		t.Errorf("error does not echo the offending values:\n%s", msg)
	}
}

func TestPasswordSourcesAreMutuallyExclusive(t *testing.T) {
	env := base()
	env[EnvMongoPasswordFile] = "/run/secrets/mongo_password"
	_, err := load(t, env)
	if err == nil || !strings.Contains(err.Error(), EnvMongoPasswordFile) {
		t.Errorf("both password sources: err = %v, want one naming %s", err, EnvMongoPasswordFile)
	}

	env = base()
	delete(env, EnvMongoPassword)
	_, err = load(t, env)
	if err == nil || !strings.Contains(err.Error(), EnvMongoPassword+":") {
		t.Errorf("no password: err = %v, want one naming %s", err, EnvMongoPassword)
	}
}

func TestListenAddrIsCheckedOnlyForHTTP(t *testing.T) {
	env := base()
	env[EnvListenAddr] = "not an address"
	if _, err := load(t, env); err == nil || !strings.Contains(err.Error(), EnvListenAddr+":") {
		t.Errorf("http: err = %v, want one naming %s", err, EnvListenAddr)
	}

	env[EnvTransport] = "stdio"
	if _, err := load(t, env); err != nil {
		t.Errorf("stdio ignores LISTEN_ADDR, got %v", err)
	}
}

func TestExplainCeilingsMustBeOrdered(t *testing.T) {
	tests := []struct {
		name      string
		prod, max string
		ceiling   string
		wantKey   string
	}{
		{"prod above general", "3000", "2000", "", EnvExplainProdMaxTime},
		{"general above ceiling", "1000", "9000", "8000", EnvExplainMaxTimeMS},
		{"equal is allowed", "5000", "5000", "5000", ""},
	}
	for _, tc := range tests {
		env := base()
		env[EnvExplainProdMaxTime] = tc.prod
		env[EnvExplainMaxTimeMS] = tc.max
		if tc.ceiling != "" {
			env[EnvMaxTimeMSCeiling] = tc.ceiling
		}
		_, err := load(t, env)
		if tc.wantKey == "" {
			if err != nil {
				t.Errorf("%s: unexpected error %v", tc.name, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), tc.wantKey+":") {
			t.Errorf("%s: err = %v, want one naming %s", tc.name, err, tc.wantKey)
		}
	}
}

func TestTLSCAFile(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "ca.pem")
	cert := selfSigned(t)
	if err := os.WriteFile(good, cert, 0o600); err != nil {
		t.Fatal(err)
	}
	empty := filepath.Join(dir, "empty.pem")
	if err := os.WriteFile(empty, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}

	env := base()
	env[EnvMongoTLSCAFile] = good
	cfg, err := load(t, env)
	if err != nil {
		t.Fatalf("valid CA file: %v", err)
	}
	if cfg.MongoTLSCAFile != good {
		t.Errorf("MongoTLSCAFile = %q, want %q", cfg.MongoTLSCAFile, good)
	}
	if cfg.MongoTLSCA == nil {
		t.Error("MongoTLSCA = nil, want the parsed CA")
	}

	env[EnvMongoTLSCAFile] = empty
	if _, err = load(t, env); err == nil || !strings.Contains(err.Error(), "holds no PEM certificate") {
		t.Errorf("garbage CA file: err = %v, want the PEM complaint", err)
	}

	env[EnvMongoTLSCAFile] = filepath.Join(dir, "missing.pem")
	if _, err = load(t, env); err == nil || !strings.Contains(err.Error(), "cannot read") {
		t.Errorf("missing CA file: err = %v, want the unreadable complaint", err)
	}
}

func selfSigned(t *testing.T) []byte {
	certPEM, _ := selfSignedPair(t)
	return certPEM
}

func selfSignedPair(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "lab-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func TestTLSCertKeyFileAndX509(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM := selfSignedPair(t)
	combined := filepath.Join(dir, "client.pem")
	if err := os.WriteFile(combined, append(certPEM, keyPEM...), 0o600); err != nil {
		t.Fatal(err)
	}
	certOnly := filepath.Join(dir, "cert-only.pem")
	if err := os.WriteFile(certOnly, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	// Transport-only mTLS with SCRAM.
	env := base()
	env[EnvMongoTLSCertKeyFile] = combined
	cfg, err := load(t, env)
	if err != nil {
		t.Fatalf("SCRAM + mTLS: %v", err)
	}
	if cfg.MongoTLSCertKeyFile != combined {
		t.Errorf("MongoTLSCertKeyFile = %q, want %q", cfg.MongoTLSCertKeyFile, combined)
	}
	if cfg.MongoTLSCert == nil {
		t.Error("MongoTLSCert = nil, want the parsed certificate and key")
	}

	// Invalid combined PEM and missing file.
	env[EnvMongoTLSCertKeyFile] = certOnly
	if _, err = load(t, env); err == nil || !strings.Contains(err.Error(), EnvMongoTLSCertKeyFile) {
		t.Errorf("cert-only PEM: err = %v, want %s error", err, EnvMongoTLSCertKeyFile)
	}
	env[EnvMongoTLSCertKeyFile] = filepath.Join(dir, "missing.pem")
	if _, err = load(t, env); err == nil || !strings.Contains(err.Error(), "cannot read") {
		t.Errorf("missing cert-key file: err = %v, want unreadable error", err)
	}

	// MONGODB-X509 without username or password defaults authSource to $external.
	x509Env := map[string]string{
		EnvCMDBDSN:             "mcp_ops:secret@(10.20.0.5:3306)/agent_cmdb",
		EnvMongoAuthMechanism:  AuthMechanismX509,
		EnvMongoTLSCertKeyFile: combined,
	}
	cfg, err = load(t, x509Env)
	if err != nil {
		t.Fatalf("MONGODB-X509: %v", err)
	}
	if cfg.MongoAuthSource != "$external" {
		t.Errorf("MongoAuthSource = %q, want $external", cfg.MongoAuthSource)
	}
	if cfg.MongoAuthMechanism != AuthMechanismX509 {
		t.Errorf("MongoAuthMechanism = %q, want %s", cfg.MongoAuthMechanism, AuthMechanismX509)
	}

	// MONGODB-X509 rejections.
	badCases := []struct {
		name    string
		mutate  func(map[string]string)
		wantKey string
	}{
		{"invalid mechanism", func(m map[string]string) { m[EnvMongoAuthMechanism] = "PLAIN" }, EnvMongoAuthMechanism},
		{"x509 without certKeyFile", func(m map[string]string) { delete(m, EnvMongoTLSCertKeyFile) }, EnvMongoTLSCertKeyFile},
		{"x509 with password", func(m map[string]string) { m[EnvMongoPassword] = "secret" }, EnvMongoPassword},
		{"x509 with password file", func(m map[string]string) { m[EnvMongoPasswordFile] = "/tmp/pw" }, EnvMongoPasswordFile},
		{"x509 with tier password", func(m map[string]string) { m["MONGO_PASSWORD_PROD"] = "secret" }, "MONGO_PASSWORD_PROD"},
		{"x509 with non-external authSource", func(m map[string]string) { m[EnvMongoAuthSource] = "admin" }, EnvMongoAuthSource},
	}
	for _, tc := range badCases {
		m := maps.Clone(x509Env)
		tc.mutate(m)
		if _, err := load(t, m); err == nil || !strings.Contains(err.Error(), tc.wantKey+":") {
			t.Errorf("%s: err = %v, want error naming %s", tc.name, err, tc.wantKey)
		}
	}
}

func TestCMDBTLSFiles(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM := selfSignedPair(t)
	_, otherKeyPEM := selfSignedPair(t)

	caPath := filepath.Join(dir, "ca.pem")
	certPath := filepath.Join(dir, "client-cert.pem")
	keyPath := filepath.Join(dir, "client-key.pem")
	otherKeyPath := filepath.Join(dir, "other-key.pem")
	badPEM := filepath.Join(dir, "bad.pem")

	for p, b := range map[string][]byte{
		caPath:       certPEM,
		certPath:     certPEM,
		keyPath:      keyPEM,
		otherKeyPath: otherKeyPEM,
		badPEM:       []byte("not pem"),
	} {
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	// CA only.
	env := base()
	env[EnvCMDBTLSCAFile] = caPath
	cfg, err := load(t, env)
	if err != nil {
		t.Fatalf("CMDB CA only: %v", err)
	}
	if cfg.CMDBTLSCAFile != caPath {
		t.Errorf("CMDBTLSCAFile = %q, want %q", cfg.CMDBTLSCAFile, caPath)
	}

	// Client cert + key without CA (uses system CAs) and with CA.
	env = base()
	env[EnvCMDBTLSCertFile] = certPath
	env[EnvCMDBTLSKeyFile] = keyPath
	if cfg, err = load(t, env); err != nil {
		t.Fatalf("CMDB client cert+key: %v", err)
	} else if cfg.CMDBTLSCertFile != certPath || cfg.CMDBTLSKeyFile != keyPath {
		t.Errorf("cert=%q key=%q", cfg.CMDBTLSCertFile, cfg.CMDBTLSKeyFile)
	}
	env[EnvCMDBTLSCAFile] = caPath
	if _, err = load(t, env); err != nil {
		t.Fatalf("CMDB CA + client cert+key: %v", err)
	}

	badCases := []struct {
		name    string
		mutate  func(map[string]string)
		wantKey string
	}{
		{"invalid CA PEM", func(m map[string]string) { m[EnvCMDBTLSCAFile] = badPEM }, EnvCMDBTLSCAFile},
		{"missing CA file", func(m map[string]string) { m[EnvCMDBTLSCAFile] = filepath.Join(dir, "missing.pem") }, EnvCMDBTLSCAFile},
		{"cert without key", func(m map[string]string) { m[EnvCMDBTLSCertFile] = certPath }, EnvCMDBTLSKeyFile},
		{"key without cert", func(m map[string]string) { m[EnvCMDBTLSKeyFile] = keyPath }, EnvCMDBTLSCertFile},
		{"missing cert file", func(m map[string]string) {
			m[EnvCMDBTLSCertFile] = filepath.Join(dir, "missing.pem")
			m[EnvCMDBTLSKeyFile] = keyPath
		}, EnvCMDBTLSCertFile},
		{"missing key file", func(m map[string]string) {
			m[EnvCMDBTLSCertFile] = certPath
			m[EnvCMDBTLSKeyFile] = filepath.Join(dir, "missing.pem")
		}, EnvCMDBTLSKeyFile},
		{"mismatched cert and key", func(m map[string]string) { m[EnvCMDBTLSCertFile] = certPath; m[EnvCMDBTLSKeyFile] = otherKeyPath }, EnvCMDBTLSCertFile},
	}
	for _, tc := range badCases {
		m := base()
		tc.mutate(m)
		if _, err := load(t, m); err == nil || !strings.Contains(err.Error(), tc.wantKey+":") {
			t.Errorf("%s: err = %v, want error naming %s", tc.name, err, tc.wantKey)
		}
	}
}

func TestAllowedHostsValidation(t *testing.T) {
	for _, valid := range []string{"mcp.corp.example:8443", "[fd00::1]:8443", "[fd00::1]", "fd00::1", "mcp.corp.example"} {
		m := base()
		m[EnvAllowedHosts] = valid
		if _, err := load(t, m); err != nil {
			t.Errorf("MCP_ALLOWED_HOSTS=%q: unexpected error: %v", valid, err)
		}
	}
	for _, bad := range []string{":8443", "mcp.corp.example:", "mcp.corp.example:abc", "mcp.corp.example:0", "mcp.corp.example:70000", "[]"} {
		m := base()
		m[EnvAllowedHosts] = bad
		if _, err := load(t, m); err == nil || !strings.Contains(err.Error(), EnvAllowedHosts+":") {
			t.Errorf("MCP_ALLOWED_HOSTS=%q: err = %v, want error naming %s", bad, err, EnvAllowedHosts)
		}
	}
}
