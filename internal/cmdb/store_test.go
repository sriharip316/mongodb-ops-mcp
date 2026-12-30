package cmdb

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"io"
	"math/big"
	"net"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/spectest"
)

var lookupArgs = []driver.Value{"mongo-a", "mongo-a", 27018}

var lookupColumns = []string{
	"server_name", "fqdn", "port", "node_type", "direct_uri",
	"rs_name", "rs_role", "rs_uri",
	"deployment_name", "env_tier", "deployment_mode", "mongos_uri",
}

// memberRow is the row the §2.2 query returns for a replica-set member.
func memberRow() *sqlmock.Rows {
	return sqlmock.NewRows(lookupColumns).AddRow(
		"mongo-a", "mongo-a.corp.local", 27018, NodeMongod, directA,
		"rs0", RoleDataRS, rsURI,
		"prod-orders", "prod", ModeReplicaSet, nil,
	)
}

func expectLookup(mock sqlmock.Sqlmock) *sqlmock.ExpectedQuery {
	return mock.ExpectQuery(regexp.QuoteMeta(LookupQuery)).WithArgs(lookupArgs...)
}

func newStore(t *testing.T) (*Store, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return &Store{db: db, authSource: "admin"}, mock
}

// TestLookupQueryFollowsTheSpecQuery: the query is the one of SPEC.md §2.2
// with the one-line correction LookupQuery documents. The specification is
// read as it stands and corrected here, so that the two cannot drift apart
// unnoticed: once SPEC.md carries the correction itself, this test still
// holds, and any other difference fails.
func TestLookupQueryFollowsTheSpecQuery(t *testing.T) {
	blocks := spectest.SQLBlocks(t)
	// Document order: §2.1 schema, §2.2 query, §4.1 account, §6.3 audit.
	if len(blocks) < 2 {
		t.Fatalf("SPEC.md has %d sql blocks, want at least 2", len(blocks))
	}
	const asWritten, corrected = "AND r.is_active = TRUE", "AND COALESCE(r.is_active, TRUE) = TRUE"
	want := spectest.Normalize(blocks[1])
	if !strings.Contains(want, corrected) {
		want = strings.Replace(want, asWritten, corrected, 1)
	}
	if got := spectest.Normalize(LookupQuery); got != want {
		t.Errorf("LookupQuery differs from the §2.2 query:\n got %s\nwant %s", got, want)
	}
}

// TestStoreLookupTakesServersWithoutAReplicaSet: a mongos and a standalone
// have no replica-set row, so the query returns NULL for the three joined
// columns. They must resolve like any other server.
func TestStoreLookupTakesServersWithoutAReplicaSet(t *testing.T) {
	tests := []struct {
		nodeType, mode string
	}{
		{NodeMongos, ModeSharded},
		{NodeMongod, ModeStandalone},
	}
	for _, tt := range tests {
		store, mock := newStore(t)
		mock.ExpectQuery(regexp.QuoteMeta(LookupQuery)).WithArgs(lookupArgs...).
			WillReturnRows(sqlmock.NewRows(lookupColumns).AddRow(
				"mongo-a", "mongo-a.corp.local", 27018, tt.nodeType, directA,
				nil, nil, nil, // no replica set
				"dep", "prod", tt.mode, nil,
			))
		if tt.mode == ModeSharded {
			mock.ExpectQuery(regexp.QuoteMeta(configServerQuery)).WithArgs("dep").WillReturnRows(sqlmock.NewRows([]string{"one"}))
		}
		rec, err := store.Lookup(t.Context(), "mongo-a", 27018)
		if err != nil {
			t.Fatalf("%s: Lookup: %v", tt.nodeType, err)
		}
		if rec == nil || rec.RSName != "" || rec.RSRole != "" || rec.RSURI != "" || rec.MongosURI != "" {
			t.Errorf("%s: record = %+v, want one without a replica set", tt.nodeType, rec)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
	}
}

func TestStoreLookupResolvesARecord(t *testing.T) {
	store, mock := newStore(t)
	expectLookup(mock).WillReturnRows(memberRow())

	rec, err := store.Lookup(t.Context(), "mongo-a", 27018)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	want := rsMember()
	want.Port = 27018
	if *rec != *want {
		t.Errorf("record = %+v\n        want %+v", *rec, *want)
	}
	if err := store.Validate(rec); err != nil {
		t.Errorf("a well-formed record does not validate: %v", err)
	}
}

func TestStoreLookupBindsTheHostToBothPlaceholders(t *testing.T) {
	// An FQDN lookup must bind the same normalized host to the name and the
	// fqdn placeholder, so either column can match.
	store, mock := newStore(t)
	mock.ExpectQuery(regexp.QuoteMeta(LookupQuery)).
		WithArgs("mongo-a.corp.local", "mongo-a.corp.local", 27018).
		WillReturnRows(sqlmock.NewRows(lookupColumns).AddRow(
			"mongo-a", "mongo-a.corp.local", 27018, NodeMongod, directA,
			"rs0", RoleDataRS, rsURI,
			"prod-orders", "prod", ModeReplicaSet, nil,
		))

	rec, err := store.Lookup(t.Context(), "mongo-a.corp.local", 27018)
	if err != nil || rec == nil || rec.ServerName != "mongo-a" {
		t.Fatalf("Lookup = %+v, %v; want the row", rec, err)
	}
}

func TestStoreLookupReportsNoRowAsNotFound(t *testing.T) {
	store, mock := newStore(t)
	expectLookup(mock).WillReturnRows(sqlmock.NewRows(lookupColumns))

	rec, err := store.Lookup(t.Context(), "mongo-a", 27018)
	if rec != nil || err != nil {
		t.Errorf("Lookup = %+v, %v; want nil, nil when no active row matches", rec, err)
	}
}

func TestStoreLookupMapsFailuresToUnavailable(t *testing.T) {
	for _, cause := range []error{errors.New("dial tcp 10.20.0.5:3306: connect: connection refused"), context.DeadlineExceeded} {
		store, mock := newStore(t)
		expectLookup(mock).WillReturnError(cause)

		_, err := store.Lookup(t.Context(), "mongo-a", 27018)
		if !isCode(err, envelope.CmdbUnavailable) {
			t.Errorf("%v: code = %v, want CMDB_UNAVAILABLE", cause, err)
		}
		var typed *envelope.Error
		if !errors.As(err, &typed) || !strings.Contains(typed.Message, "did not answer") && !strings.Contains(typed.Detail, cause.Error()) {
			t.Errorf("%v: error %v does not carry the cause", cause, err)
		}
	}
}

func TestStoreLookupChecksForAConfigServerInShardedDeployments(t *testing.T) {
	shardRow := func() *sqlmock.Rows {
		return sqlmock.NewRows(lookupColumns).AddRow(
			"sh1-a", "sh1-a.corp.local", 27017, NodeMongod, directSh1A,
			"sh1", RoleShard, shardURI,
			"prod-sharded", "prod", ModeSharded, mongosURI,
		)
	}
	configQuery := regexp.QuoteMeta(configServerQuery)

	tests := []struct {
		name string
		run  func(sqlmock.Sqlmock)
		want bool
	}{
		{"present", func(m sqlmock.Sqlmock) {
			m.ExpectQuery(configQuery).WithArgs("prod-sharded").WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
		}, true},
		{"absent", func(m sqlmock.Sqlmock) {
			m.ExpectQuery(configQuery).WithArgs("prod-sharded").WillReturnRows(sqlmock.NewRows([]string{"1"}))
		}, false},
	}
	for _, tc := range tests {
		store, mock := newStore(t)
		expectLookup(mock).WillReturnRows(shardRow())
		tc.run(mock)

		rec, err := store.Lookup(t.Context(), "mongo-a", 27018)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if rec.HasConfigServer != tc.want {
			t.Errorf("%s: HasConfigServer = %v, want %v", tc.name, rec.HasConfigServer, tc.want)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Errorf("%s: %v", tc.name, err)
		}
	}

	// Without one the record is inconsistent and must not be served.
	store, mock := newStore(t)
	expectLookup(mock).WillReturnRows(shardRow())
	mock.ExpectQuery(configQuery).WithArgs("prod-sharded").WillReturnRows(sqlmock.NewRows([]string{"1"}))
	rec, _ := store.Lookup(t.Context(), "mongo-a", 27018)
	if err := store.Validate(rec); !isCode(err, envelope.CmdbDataError) {
		t.Errorf("Validate = %v, want CMDB_DATA_ERROR for a sharded deployment without a config server", err)
	}

	// Only sharded deployments cost the second query.
	store, mock = newStore(t)
	expectLookup(mock).WillReturnRows(memberRow())
	if rec, _ := store.Lookup(t.Context(), "mongo-a", 27018); rec == nil {
		t.Fatal("member row not returned")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unexpected query: %v", err)
	}
}

func TestStoreLookupFailsWhenTheConfigServerCheckCannotRun(t *testing.T) {
	store, mock := newStore(t)
	expectLookup(mock).WillReturnRows(sqlmock.NewRows(lookupColumns).AddRow(
		"sh1-a", "sh1-a.corp.local", 27017, NodeMongod, directA,
		"sh1", RoleShard, shardURI,
		"prod-sharded", "prod", ModeSharded, mongosURI,
	))
	mock.ExpectQuery(regexp.QuoteMeta(configServerQuery)).WithArgs("prod-sharded").WillReturnError(errors.New("gone"))

	if _, err := store.Lookup(t.Context(), "mongo-a", 27018); !isCode(err, envelope.CmdbUnavailable) {
		t.Errorf("Lookup = %v, want CMDB_UNAVAILABLE", err)
	}
}

func TestStorePingReportsReachability(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store := &Store{db: db, authSource: "admin"}

	mock.ExpectPing()
	if err := store.Ping(t.Context()); err != nil {
		t.Errorf("Ping: %v", err)
	}
	mock.ExpectPing().WillReturnError(errors.New("connection refused"))
	if err := store.Ping(t.Context()); err == nil {
		t.Error("Ping succeeded although MariaDB is unreachable")
	}
}

func TestOpenRejectsBadDSNWithoutEchoingIt(t *testing.T) {
	store, err := Open("mcp_ops:hunter2@tcp(10.20.0.5:3306)/agent_cmdb", "admin", TLSConfig{})
	if err != nil {
		t.Fatalf("a valid DSN was rejected: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}

	for _, dsn := range []string{
		"not a dsn hunter2",
		"mcp_ops:hunter2@tcp(10.20.0.5:3306)",
		"mcp_ops:hunter2@tcp(10.20.0.5:3306)/agent_cmdb?tls=unknown-name",
	} {
		store, err := Open(dsn, "admin", TLSConfig{})
		if err == nil {
			_ = store.Close()
			t.Errorf("Open accepted %q", dsn)
			continue
		}
		if strings.Contains(err.Error(), "hunter2") {
			t.Errorf("error %q leaks the DSN password", err)
		}
	}
}

func TestOpenRejectsTLSFalseConflict(t *testing.T) {
	caCert, _, _ := testCertChain(t)
	pool := x509.NewCertPool()
	pool.AddCert(caCert)

	store, err := Open("mcp_ops:hunter2@tcp(10.20.0.5:3306)/agent_cmdb?tls=false", "admin", TLSConfig{RootCAs: pool})
	if err == nil {
		_ = store.Close()
		t.Fatal("Open accepted tls=false alongside RootCAs")
	}
	if strings.Contains(err.Error(), "hunter2") {
		t.Errorf("error %q leaks the DSN password", err)
	}
}

func TestOpenTLSAndMTLSHandshake(t *testing.T) {
	caCert, caKey, caPool := testCertChain(t)
	otherCA, _, otherPool := testCertChain(t)
	_ = otherCA

	serverCert := signTestCert(t, caCert, caKey, "mariadb-server", []net.IP{net.ParseIP("127.0.0.1")}, nil, x509.ExtKeyUsageServerAuth)
	clientCert := signTestCert(t, caCert, caKey, "mcp_ops", nil, nil, x509.ExtKeyUsageClientAuth)
	wrongHostCert := signTestCert(t, caCert, caKey, "wrong-host", []net.IP{net.ParseIP("10.0.0.99")}, nil, x509.ExtKeyUsageServerAuth)

	t.Run("verified TLS via RootCAs without ?tls in DSN", func(t *testing.T) {
		addr := startFakeMariaDB(t, &tls.Config{Certificates: []tls.Certificate{serverCert}})
		store, err := Open("mcp_ops:pw@tcp("+addr+")/agent_cmdb?maxAllowedPacket=4194304", "admin", TLSConfig{RootCAs: caPool})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer store.Close()
		if err := store.Ping(t.Context()); err != nil {
			t.Fatalf("Ping over TLS: %v", err)
		}
	})

	t.Run("untrusted CA fails while ?tls=skip-verify succeeds", func(t *testing.T) {
		addr := startFakeMariaDB(t, &tls.Config{Certificates: []tls.Certificate{wrongHostCert}})
		store, err := Open("mcp_ops:pw@tcp("+addr+")/agent_cmdb?maxAllowedPacket=4194304", "admin", TLSConfig{RootCAs: otherPool})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer store.Close()
		if err := store.Ping(t.Context()); err == nil {
			t.Fatal("Ping succeeded against untrusted CA and wrong SAN")
		}

		skipStore, err := Open("mcp_ops:pw@tcp("+addr+")/agent_cmdb?tls=skip-verify&maxAllowedPacket=4194304", "admin", TLSConfig{RootCAs: otherPool})
		if err != nil {
			t.Fatalf("Open skip-verify: %v", err)
		}
		defer skipStore.Close()
		if err := skipStore.Ping(t.Context()); err != nil {
			t.Fatalf("Ping with tls=skip-verify: %v", err)
		}
	})

	t.Run("mTLS presents client certificate", func(t *testing.T) {
		addr := startFakeMariaDB(t, &tls.Config{
			Certificates: []tls.Certificate{serverCert},
			ClientCAs:    caPool,
			ClientAuth:   tls.RequireAndVerifyClientCert,
		})
		noCertStore, err := Open("mcp_ops:pw@tcp("+addr+")/agent_cmdb?maxAllowedPacket=4194304", "admin", TLSConfig{RootCAs: caPool})
		if err != nil {
			t.Fatalf("Open without client cert: %v", err)
		}
		defer noCertStore.Close()
		if err := noCertStore.Ping(t.Context()); err == nil {
			t.Fatal("Ping succeeded without required client certificate")
		}

		mtlsStore, err := Open("mcp_ops:pw@tcp("+addr+")/agent_cmdb?maxAllowedPacket=4194304", "admin", TLSConfig{
			RootCAs:    caPool,
			ClientCert: &clientCert,
		})
		if err != nil {
			t.Fatalf("Open mTLS: %v", err)
		}
		defer mtlsStore.Close()
		if err := mtlsStore.Ping(t.Context()); err != nil {
			t.Fatalf("Ping over mTLS: %v", err)
		}
	})

	t.Run("plaintext server refused unless ?tls=preferred", func(t *testing.T) {
		addr := startFakeMariaDB(t, nil)
		strictStore, err := Open("mcp_ops:pw@tcp("+addr+")/agent_cmdb?maxAllowedPacket=4194304", "admin", TLSConfig{RootCAs: caPool})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer strictStore.Close()
		if err := strictStore.Ping(t.Context()); err == nil {
			t.Fatal("Ping succeeded against plaintext server when RootCAs was configured")
		}

		prefStore, err := Open("mcp_ops:pw@tcp("+addr+")/agent_cmdb?tls=preferred&maxAllowedPacket=4194304", "admin", TLSConfig{RootCAs: caPool})
		if err != nil {
			t.Fatalf("Open preferred: %v", err)
		}
		defer prefStore.Close()
		if err := prefStore.Ping(t.Context()); err != nil {
			t.Fatalf("Ping with tls=preferred: %v", err)
		}
	})
}

func testCertChain(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-cmdb-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return cert, key, pool
}

func signTestCert(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, cn string, ips []net.IP, dns []string, usage x509.ExtKeyUsage) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
		IPAddresses:  ips,
		DNSNames:     dns,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

// startFakeMariaDB accepts TCP connections, speaks the minimal MySQL/MariaDB
// v10 handshake (with CLIENT_SSL when serverTLS is non-nil), upgrades to TLS
// on SSLRequest, and answers auth and COM_PING with OK packets.
func startFakeMariaDB(t *testing.T, serverTLS *tls.Config) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveFakeMariaDBConn(conn, serverTLS)
		}
	}()
	return ln.Addr().String()
}

func serveFakeMariaDBConn(raw net.Conn, serverTLS *tls.Config) {
	defer raw.Close()
	_ = raw.SetDeadline(time.Now().Add(5 * time.Second))

	const (
		capLongFlag   uint32 = 0x00000004
		capProto41    uint32 = 0x00000200
		capSSL        uint32 = 0x00000800
		capSecureConn uint32 = 0x00008000
		capPluginAuth uint32 = 0x00080000
	)
	caps := capLongFlag | capProto41 | capSecureConn | capPluginAuth
	if serverTLS != nil {
		caps |= capSSL
	}

	var hs []byte
	hs = append(hs, 0x0a)
	hs = append(hs, "10.11.0-MariaDB\x00"...)
	hs = binary.LittleEndian.AppendUint32(hs, 1) // connection id
	hs = append(hs, "12345678"...)
	hs = append(hs, 0x00)
	hs = binary.LittleEndian.AppendUint16(hs, uint16(caps))
	hs = append(hs, 0x21) // utf8
	hs = binary.LittleEndian.AppendUint16(hs, 0x0002)
	hs = binary.LittleEndian.AppendUint16(hs, uint16(caps>>16))
	hs = append(hs, 21) // auth-plugin-data-len
	hs = append(hs, make([]byte, 10)...)
	hs = append(hs, "123456789012\x00"...)
	hs = append(hs, "mysql_native_password\x00"...)

	if err := writeMySQLPacket(raw, 0, hs); err != nil {
		return
	}

	conn := raw
	seq, payload, err := readMySQLPacket(conn)
	if err != nil {
		return
	}
	if serverTLS != nil && len(payload) >= 4 && binary.LittleEndian.Uint32(payload[:4])&capSSL != 0 {
		tlsConn := tls.Server(raw, serverTLS)
		if err := tlsConn.Handshake(); err != nil {
			return
		}
		conn = tlsConn
		seq, _, err = readMySQLPacket(conn)
		if err != nil {
			return
		}
	}

	okPkt := []byte{0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00}
	if err := writeMySQLPacket(conn, seq+1, okPkt); err != nil {
		return
	}
	for {
		_, cmd, err := readMySQLPacket(conn)
		if err != nil || len(cmd) == 0 {
			return
		}
		if cmd[0] == 0x01 { // COM_QUIT
			return
		}
		if err := writeMySQLPacket(conn, 1, okPkt); err != nil {
			return
		}
	}
}

func readMySQLPacket(r io.Reader) (byte, []byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return 0, nil, err
	}
	return hdr[3], buf, nil
}

func writeMySQLPacket(w io.Writer, seq byte, payload []byte) error {
	n := len(payload)
	pkt := make([]byte, 4+n)
	pkt[0] = byte(n)
	pkt[1] = byte(n >> 8)
	pkt[2] = byte(n >> 16)
	pkt[3] = seq
	copy(pkt[4:], payload)
	_, err := w.Write(pkt)
	return err
}
