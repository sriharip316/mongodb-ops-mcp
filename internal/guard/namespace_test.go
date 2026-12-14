package guard

import (
	"strings"
	"testing"
	"time"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

var testStart = time.Unix(1_700_000_000, 0)

func TestValidateDBName(t *testing.T) {
	for _, ok := range []string{"orders", "my-db_v2", "A1", strings.Repeat("a", 63)} {
		if err := ValidateDBName(ok); err != nil {
			t.Errorf("%q: unexpected error %v", ok, err)
		}
	}
	for _, bad := range []string{"", "my.db", "my db", "db/name", "a$b", strings.Repeat("a", 64), "dät", "x\n"} {
		if err := ValidateDBName(bad); !envelope.IsCode(err, envelope.InvalidArgument) {
			t.Errorf("%q: err = %v, want INVALID_ARGUMENT", bad, err)
		}
	}
}

func TestValidateCollectionName(t *testing.T) {
	// Collection names are case-sensitive: System.users is a user collection.
	for _, ok := range []string{"orders", "a.b", "events.2026.q1", "_id", "COLL-1", "a:b", "tab", "System.users", "system"} {
		if err := ValidateCollectionName(ok); err != nil {
			t.Errorf("%q: unexpected error %v", ok, err)
		}
	}
	for _, bad := range []string{"", "my coll", "a$b", "a\x00b", "system.profile", "system.js", "system.users"} {
		if err := ValidateCollectionName(bad); !envelope.IsCode(err, envelope.InvalidArgument) {
			t.Errorf("%q: err = %v, want INVALID_ARGUMENT", bad, err)
		}
	}
}

func TestIsSystemCollection(t *testing.T) {
	for _, system := range []string{"system.profile", "system.js", "system.views", "system.buckets.events"} {
		if !IsSystemCollection(system) {
			t.Errorf("%q is a system collection", system)
		}
	}
	// Only the lowercase prefix is internal, and only at the start.
	for _, user := range []string{"", "system", "System.users", "systemx", "events.system"} {
		if IsSystemCollection(user) {
			t.Errorf("%q is not a system collection", user)
		}
	}
}

func TestSplitNamespaceSplitsAtTheFirstDot(t *testing.T) {
	// A collection name may contain dots, so only the first one separates.
	tests := []struct {
		ns        string
		wantDB    string
		wantColl  string
		wantError bool
	}{
		{"orders.items", "orders", "items", false},
		{"orders.items.2026", "orders", "items.2026", false},
		{"orders.system.views", "orders", "system.views", true},
		{"orders..", "orders", ".", false},
		{"orders", "", "", true},
		{".items", "", "", true},
		{"orders.", "", "", true},
		{"my.db.coll", "my", "db.coll", false},
	}
	for _, tc := range tests {
		db, coll, err := SplitNamespace(tc.ns)
		if tc.wantError {
			if !envelope.IsCode(err, envelope.InvalidArgument) {
				t.Errorf("%q: err = %v, want INVALID_ARGUMENT", tc.ns, err)
			}
			continue
		}
		if err != nil || db != tc.wantDB || coll != tc.wantColl {
			t.Errorf("%q: got %q, %q, %v; want %q, %q", tc.ns, db, coll, err, tc.wantDB, tc.wantColl)
		}
	}
}
