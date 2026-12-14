package mongox

import (
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

func TestHelloRole(t *testing.T) {
	tests := []struct {
		name  string
		hello Hello
		want  string
	}{
		{"mongos outranks the rest", Hello{Msg: "isdbgrid", IsWritablePrimary: true}, RoleMongos},
		{"arbiter outranks primary", Hello{ArbiterOnly: true, IsWritablePrimary: true, SetName: "rs0"}, RoleArbiter},
		{"primary", Hello{IsWritablePrimary: true, SetName: "rs0"}, RolePrimary},
		{"secondary", Hello{Secondary: true, SetName: "rs0"}, RoleSecondary},
		// A standalone answers isWritablePrimary: true but has no setName.
		{"standalone", Hello{IsWritablePrimary: true}, RoleStandalone},
		{"uninitiated replica-set member", Hello{}, RoleStandalone},
		{"member without a state", Hello{SetName: "rs0"}, RoleOther},
	}
	for _, tc := range tests {
		if got := tc.hello.Role(); got != tc.want {
			t.Errorf("%s: Role = %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestHelloInSet(t *testing.T) {
	h := Hello{
		Primary:  "a:27017",
		Hosts:    []string{"a:27017", "b:27017"},
		Passives: []string{"c:27017"},
		Arbiters: []string{"d:27017"},
	}
	for _, want := range []string{"a:27017", "b:27017", "c:27017", "d:27017"} {
		if !h.InSet(want) {
			t.Errorf("InSet(%q) = false, want true", want)
		}
	}
	if h.InSet("e:27017") {
		t.Error("InSet matched a host that is not a member")
	}
}

func TestAggregateAndFindCommands(t *testing.T) {
	agg := AggregateCmd("1", bson.A{bson.D{{Key: "$currentOp", Value: bson.D{}}}})
	// The integer 1, which the server demands: it rejects a string "1".
	if agg[0].Key != "aggregate" || agg[0].Value != int32(1) {
		t.Errorf("aggregate command = %v, want the command name first, on the integer 1", agg)
	}
	if agg[2].Key != "cursor" {
		t.Errorf("an aggregate command must carry a cursor option: %v", agg)
	}
	for _, e := range agg {
		if e.Key == "maxTimeMS" {
			t.Fatal("maxTimeMS must never be added by hand: the driver appends it from the deadline")
		}
	}

	full := FindCmd{Coll: "chunks", Filter: bson.D{{Key: "uuid", Value: 1}}, Sort: bson.D{{Key: "min", Value: 1}},
		Projection: bson.D{{Key: "shard", Value: 1}}, Limit: 50}.Cmd()
	var keys []string
	for _, e := range full {
		keys = append(keys, e.Key)
	}
	if got, want := keys, []string{"find", "filter", "sort", "projection", "limit"}; len(got) != len(want) {
		t.Errorf("find keys = %v, want %v", got, want)
	} else {
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("find keys = %v, want %v", got, want)
				break
			}
		}
	}

	bare := FindCmd{Coll: "shards"}.Cmd()
	if len(bare) != 1 {
		t.Errorf("a bare find = %v, want only the command name", bare)
	}
}

func TestSessionRefusesUnboundedOrOversizedTimeLimits(t *testing.T) {
	s := NewSession(nil, 2*time.Second, 10*time.Second)
	if _, _, err := s.deadline(t.Context(), 0); !envelope.IsCode(err, envelope.InvalidArgument) {
		t.Errorf("maxTimeMS 0: err = %v, want INVALID_ARGUMENT: the server treats 0 as no limit", err)
	}
	if _, _, err := s.deadline(t.Context(), -5); !envelope.IsCode(err, envelope.InvalidArgument) {
		t.Errorf("negative maxTimeMS: err = %v, want INVALID_ARGUMENT", err)
	}
	if _, _, err := s.deadline(t.Context(), 10001); !envelope.IsCode(err, envelope.InvalidArgument) {
		t.Errorf("maxTimeMS above the ceiling: err = %v, want INVALID_ARGUMENT", err)
	}

	// At the ceiling the deadline is maxTimeMS + OP_OVERHEAD_MS.
	before := time.Now()
	ctx, cancel, err := s.deadline(t.Context(), 10000)
	if err != nil {
		t.Fatalf("maxTimeMS at the ceiling: %v", err)
	}
	defer cancel()
	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("the command context carries no deadline")
	}
	if got, want := deadline.Sub(before), 12*time.Second; got-want > 50*time.Millisecond || want-got > time.Second {
		t.Errorf("deadline %s after the call, want %s (10000 ms + 2000 ms overhead)", got, want)
	}
}
