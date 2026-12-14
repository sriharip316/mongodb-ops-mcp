package cmdb

import (
	"strings"
	"testing"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

func TestNormalizeServerName(t *testing.T) {
	tests := []struct {
		name     string
		in       string
		wantHost string
		wantPort int
	}{
		{"fqdn", "mongo-prod-shard02-a.corp.local", "mongo-prod-shard02-a.corp.local", DefaultPort},
		{"short name with port", "mongo-prod-shard02-a:27018", "mongo-prod-shard02-a", 27018},
		{"upper case and spaces", "  Mongo-Prod-Shard02-A ", "mongo-prod-shard02-a", DefaultPort},
		{"trailing dot", "mongo-a.corp.local.", "mongo-a.corp.local", DefaultPort},
		{"trailing dot before the port", "mongo-a.corp.local.:27018", "mongo-a.corp.local", 27018},
		{"underscores and hyphens", "mongo_rs-01_a", "mongo_rs-01_a", DefaultPort},
		{"port 1", "a:1", "a", 1},
		{"port 65535", "a:65535", "a", 65535},
		{"253 characters", strings.Repeat("a", 253), strings.Repeat("a", 253), DefaultPort},
	}
	for _, tc := range tests {
		host, port, err := NormalizeServerName(tc.in)
		if err != nil {
			t.Errorf("%s: unexpected error %v", tc.name, err)
			continue
		}
		if host != tc.wantHost || port != tc.wantPort {
			t.Errorf("%s: got %q:%d, want %q:%d", tc.name, host, port, tc.wantHost, tc.wantPort)
		}
	}
}

func TestNormalizeServerNameRejectsBadInput(t *testing.T) {
	tests := []struct {
		name, in, wantIn string
	}{
		{"empty", "", "required"},
		{"whitespace only", "   ", "required"},
		{"only a dot", ".", "required"},
		{"empty port", "mongo-a:", "outside 1-65535"},
		{"port zero", "mongo-a:0", "outside 1-65535"},
		{"port above the range", "mongo-a:65536", "outside 1-65535"},
		{"non-numeric port", "mongo-a:abc", "outside 1-65535"},
		{"negative port", "mongo-a:-1", "outside 1-65535"},
		{"two colons", "a:27017:x", "neither a host nor a host:port"},
		{"IPv6 literal", "[::1]:27017", "not a valid host"},
		{"IPv6 literal without brackets", "::1", "neither a host nor a host:port"},
		{"slash", "mongo/a", "not a valid host"},
		{"at sign", "user@mongo-a", "not a valid host"},
		{"non-ASCII", "münchen", "not a valid host"},
		{"too long", strings.Repeat("a", 254), "not a valid host"},
	}
	for _, tc := range tests {
		host, port, err := NormalizeServerName(tc.in)
		if err == nil {
			t.Errorf("%s: accepted %q as %q:%d", tc.name, tc.in, host, port)
			continue
		}
		if !isCode(err, envelope.InvalidArgument) {
			t.Errorf("%s: code = %v, want INVALID_ARGUMENT", tc.name, err)
		}
		if !strings.Contains(err.Error(), tc.wantIn) {
			t.Errorf("%s: error %q does not say %q", tc.name, err, tc.wantIn)
		}
	}
}
