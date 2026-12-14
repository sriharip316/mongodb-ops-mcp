package mongox

import (
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestFindCmdOmitsWhatWasNotAskedFor(t *testing.T) {
	tests := []struct {
		name string
		cmd  FindCmd
		want string
	}{
		{"bare", FindCmd{Coll: "events"}, `{"find":"events"}`},
		{"everything", FindCmd{
			Coll: "events", Filter: bson.D{{Key: "a", Value: 1}},
			Sort: bson.D{{Key: "b", Value: -1}}, Projection: bson.D{{Key: "c", Value: 1}}, Limit: 5,
		}, `{"find":"events","filter":{"a":1},"sort":{"b":-1},"projection":{"c":1},"limit":5}`},
		// A typed nil is not == nil, and an empty document is not a query.
		{"nil documents", FindCmd{Coll: "events", Filter: bson.D(nil), Sort: bson.M(nil)}, `{"find":"events"}`},
		{"empty documents", FindCmd{Coll: "events", Filter: bson.D{}, Sort: map[string]any{}}, `{"find":"events"}`},
		{"zero limit", FindCmd{Coll: "events", Limit: -1}, `{"find":"events"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := bson.MarshalExtJSON(tt.cmd.Cmd(), false, false)
			if err != nil {
				t.Fatal(err)
			}
			if got := compact(string(raw)); got != tt.want {
				t.Errorf("Cmd = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestAggregateCmd(t *testing.T) {
	cmd := AggregateCmd("1", bson.A{bson.D{{Key: "$currentOp", Value: bson.D{}}}})
	if cmd[0].Key != "aggregate" || cmd[1].Key != "pipeline" || cmd[2].Key != "cursor" {
		t.Errorf("command = %v; the command name comes first, or the server reads a field as the command", cmd)
	}
	if cmd[0].Value != int32(1) {
		t.Errorf("aggregate = %#v, want the integer 1 for a database-level aggregation: the server rejects a string", cmd[0].Value)
	}
	if cmd := AggregateCmd("events", nil); cmd[0].Value != "events" {
		t.Errorf("aggregate = %#v, want the collection name", cmd[0].Value)
	}
}

func compact(s string) string {
	out := make([]rune, 0, len(s))
	for _, r := range s {
		if r != ' ' {
			out = append(out, r)
		}
	}
	return string(out)
}

func TestDeadline(t *testing.T) {
	s := NewSession(nil, 2000*time.Millisecond, 10000*time.Millisecond)
	ctx, cancel, err := s.deadline(t.Context(), 3000)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	deadline, _ := ctx.Deadline()
	if left := time.Until(deadline); left <= 4800*time.Millisecond || left > 5000*time.Millisecond {
		t.Errorf("the deadline is maxTimeMS plus the overhead, got %v", left)
	}

	for _, ms := range []int{0, -1, 10001} {
		if _, _, err := s.deadline(t.Context(), ms); err == nil {
			t.Errorf("maxTimeMS %d must be refused: 0 means no limit to the server, and the ceiling is a limit", ms)
		}
	}
}
