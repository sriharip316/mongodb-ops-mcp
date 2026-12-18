package tools

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// databaseReply is a listDatabases reply with sizes and a total.
func databaseReply(entries ...any) reply {
	return reply{name: "listDatabases", db: "admin", doc: bson.D{
		{Key: "databases", Value: entries},
		{Key: "totalSize", Value: int64(1304576)},
	}}
}

func database(name string, size int64, empty bool, extra ...bson.E) bson.D {
	doc := bson.D{{Key: "name", Value: name}, {Key: "sizeOnDisk", Value: size}, {Key: "empty", Value: empty}}
	return append(doc, extra...)
}

// collectionReply is a listCollections reply that also checks what the tool
// asked for: names and types only, and no more than the account may see.
func collectionReply(docs ...any) reply {
	return reply{name: "listCollections", db: "orders", docs: docs, check: func(cmd bson.D) error {
		for _, flag := range []string{"nameOnly", "authorizedCollections"} {
			if on, _ := value(cmd, flag).(bool); !on {
				return errors.New(flag + " is not set")
			}
		}
		return nil
	}}
}

func collection(name, kind string) bson.D {
	return bson.D{{Key: "name", Value: name}, {Key: "type", Value: kind}}
}

// namesOf lists the names of a data array, in order.
func namesOf(h *harness, env envelope.Envelope, field string) []string {
	h.t.Helper()
	var out []string
	for _, item := range h.arrayOf(env, field) {
		out = append(out, item.(map[string]any)["name"].(string))
	}
	return out
}

func TestShapeDatabases(t *testing.T) {
	// The server lists in no particular order.
	doc := decode(databaseReply(
		database("orders", 45056, false),
		database("admin", 32768, false, bson.E{Key: "shards", Value: bson.D{{Key: "sh1", Value: int64(32768)}}}),
		database("labdb", 0, true),
	).doc)

	t.Run("sorted by name, with the size fields", func(t *testing.T) {
		data := shapeDatabases(doc, nil)
		want := map[string]any{
			"databases": []any{
				map[string]any{"name": "admin", "sizeOnDisk": int64(32768), "empty": false, "shards": map[string]any{"sh1": int64(32768)}},
				map[string]any{"name": "labdb", "sizeOnDisk": int64(0), "empty": true},
				map[string]any{"name": "orders", "sizeOnDisk": int64(45056), "empty": false},
			},
			"totalSize": int64(1304576),
		}
		if !equal(data, want) {
			t.Errorf("data = %s\n    want %s", show(data), show(want))
		}
	})

	t.Run("a pattern keeps the matching names, and the total with them", func(t *testing.T) {
		data := shapeDatabases(doc, regexp.MustCompile("^o"))
		if got := fieldsOf(data); !equal(got, []string{"databases"}) {
			t.Errorf("fields = %v: totalSize sums every database, not only the ones kept", got)
		}
		kept, _ := data["databases"].([]any)
		if len(kept) != 1 || !equal(kept[0].(map[string]any)["name"], "orders") {
			t.Errorf("databases = %s", show(kept))
		}
	})

	t.Run("no database at all", func(t *testing.T) {
		if data := shapeDatabases(map[string]any{}, nil); !equal(data, map[string]any{"databases": []any{}}) {
			t.Errorf("data = %s", show(data))
		}
	})
}

func TestShapeCollections(t *testing.T) {
	docs := []map[string]any{
		decode(bson.D{{Key: "name", Value: "system.buckets.events"}, {Key: "type", Value: "collection"}}),
		// The options stay behind: a validator alone can outgrow the cap.
		decode(bson.D{{Key: "name", Value: "events"}, {Key: "type", Value: "timeseries"},
			{Key: "options", Value: bson.D{{Key: "timeseries", Value: bson.D{{Key: "granularity", Value: "hours"}}}}}}),
		decode(bson.D{{Key: "name", Value: "Active_sessions"}, {Key: "type", Value: "view"},
			{Key: "options", Value: bson.D{{Key: "viewOn", Value: "events"}}}}),
	}
	view := map[string]any{"name": "Active_sessions", "type": "view"}
	series := map[string]any{"name": "events", "type": "timeseries"}
	system := map[string]any{"name": "system.buckets.events", "type": "collection"}

	t.Run("system collections are counted but not listed", func(t *testing.T) {
		data := shapeCollections(docs, nil, false)
		if want := map[string]any{"collections": []any{view, series}, "system_collections": 1}; !equal(data, want) {
			t.Errorf("data = %s\n    want %s", show(data), show(want))
		}
	})

	t.Run("include_system lists them too", func(t *testing.T) {
		data := shapeCollections(docs, nil, true)
		if want := map[string]any{"collections": []any{view, series, system}, "system_collections": 1}; !equal(data, want) {
			t.Errorf("data = %s\n    want %s", show(data), show(want))
		}
	})

	t.Run("a pattern keeps the matching names and the count of the hidden", func(t *testing.T) {
		data := shapeCollections(docs, regexp.MustCompile(`^(Active|system)`), false)
		if want := map[string]any{"collections": []any{view}, "system_collections": 1}; !equal(data, want) {
			t.Errorf("data = %s\n    want %s", show(data), show(want))
		}
	})
}

func TestListDatabasesTool(t *testing.T) {
	t.Run("every database, sorted", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{databaseReply(database("orders", 45056, false), database("admin", 32768, false))}
		env := h.expectOK(ToolListDatabases, args(nil))
		if got := namesOf(h, env, "databases"); !equal(got, []string{"admin", "orders"}) {
			t.Errorf("databases = %v", got)
		}
		h.wantField(env, "totalSize", 1304576)
	})

	t.Run("a pattern keeps the matching names, case-sensitively", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{databaseReply(
			database("orders", 1, false), database("Orders_archive", 1, false), database("labdb", 1, false),
		)}
		env := h.expectOK(ToolListDatabases, args(map[string]any{"name_pattern": "^o"}))
		if got := namesOf(h, env, "databases"); !equal(got, []string{"orders"}) {
			t.Errorf("databases = %v", got)
		}
	})

	t.Run("no database at all", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{databaseReply()}
		env := h.expectOK(ToolListDatabases, args(nil))
		h.wantField(env, "databases", []any{})
	})

	t.Run("a long listing is cut from the end, in name order", func(t *testing.T) {
		d := specDeps()
		d.MaxPayloadBytes = 1500
		withDeps(t, d)
		h := newHarness(t)
		entries := make([]any, 60)
		for i := range entries {
			entries[i] = database(fmt.Sprintf("db%02d", i), 1, false)
		}
		h.runner.script = []reply{databaseReply(entries...)}
		env := h.expectOK(ToolListDatabases, args(nil))

		if !env.Meta.Truncated || !strings.Contains(strings.Join(env.Meta.Omitted, " "), "databases: kept") {
			t.Errorf("meta = %+v", env.Meta)
		}
		got := namesOf(h, env, "databases")
		if len(got) == 0 || len(got) == len(entries) {
			t.Fatalf("%d of %d databases kept", len(got), len(entries))
		}
		for i, name := range got {
			if want := fmt.Sprintf("db%02d", i); name != want {
				t.Fatalf("databases[%d] = %q, want %q: the first names in order", i, name, want)
			}
		}
	})
}

func TestListCollectionsTool(t *testing.T) {
	t.Run("names and types, sorted", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{listing("orders"), collectionReply(collection("events", "collection"), collection("Active", "view"))}
		env := h.expectOK(ToolListCollections, args(map[string]any{"db_name": "orders"}))
		h.wantField(env, "db", "orders")
		h.wantField(env, "exists", true)
		h.wantField(env, "collections", []any{
			map[string]any{"name": "Active", "type": "view"},
			map[string]any{"name": "events", "type": "collection"},
		})
		h.wantField(env, "system_collections", 0)
	})

	t.Run("an empty database", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{listing("orders"), collectionReply()}
		env := h.expectOK(ToolListCollections, args(map[string]any{"db_name": "orders"}))
		h.wantField(env, "exists", true)
		h.wantField(env, "collections", []any{})
	})

	t.Run("a database that does not exist", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{listing("")}
		env := h.expectOK(ToolListCollections, args(map[string]any{"db_name": "nope"}))
		h.wantField(env, "db", "nope")
		h.wantField(env, "exists", false)
		if len(env.Warnings) != 1 || !strings.Contains(env.Warnings[0], "nope") {
			t.Errorf("warnings = %v", env.Warnings)
		}
		if h.runner.sent != 1 {
			t.Errorf("commands sent = %d, want just the existence check", h.runner.sent)
		}
	})

	t.Run("system collections stay out unless asked for", func(t *testing.T) {
		docs := []any{collection("system.buckets.events", "collection"), collection("orders", "collection")}
		h := newHarness(t)
		h.runner.script = []reply{listing("orders"), collectionReply(docs...)}
		env := h.expectOK(ToolListCollections, args(map[string]any{"db_name": "orders"}))
		if got := namesOf(h, env, "collections"); !equal(got, []string{"orders"}) {
			t.Errorf("collections = %v", got)
		}
		h.wantField(env, "system_collections", 1)

		h.runner.script = []reply{listing("orders"), collectionReply(docs...)}
		env = h.expectOK(ToolListCollections, args(map[string]any{"db_name": "orders", "include_system": true}))
		if got := namesOf(h, env, "collections"); !equal(got, []string{"orders", "system.buckets.events"}) {
			t.Errorf("with include_system: collections = %v", got)
		}
	})

	t.Run("a pattern keeps the matching names", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{listing("orders"), collectionReply(collection("events", "collection"), collection("orders", "collection"))}
		env := h.expectOK(ToolListCollections, args(map[string]any{"db_name": "orders", "name_pattern": "^even"}))
		if got := namesOf(h, env, "collections"); !equal(got, []string{"events"}) {
			t.Errorf("collections = %v", got)
		}
	})

	t.Run("the account holds no privilege on the database", func(t *testing.T) {
		h := newHarness(t)
		h.runner.script = []reply{listing("orders"), {name: "listCollections", db: "orders", err: mongo.CommandError{
			Code: 13, Name: "Unauthorized", Message: "not authorized on orders to execute command { listCollections: 1 }",
		}}}
		env := h.expectCode(ToolListCollections, args(map[string]any{"db_name": "orders"}), envelope.AuthForbidden)
		if env.Meta.ResolvedRole != nil {
			t.Errorf("resolved_role = %v, want none for a replica-set route", *env.Meta.ResolvedRole)
		}
	})
}

// TestNamePatternBound: a pattern longer than the cap costs neither listing
// a MongoDB call. The schema advertises the cap, so the SDK refuses it
// before the handler runs; compilePattern refuses it too, for a pattern that
// reaches a tool another way.
func TestNamePatternBound(t *testing.T) {
	long := strings.Repeat("a", maxPatternLen+1)
	for _, tool := range []string{ToolListDatabases, ToolListCollections} {
		t.Run(tool, func(t *testing.T) {
			h := newHarness(t)
			in := args(map[string]any{"name_pattern": long})
			if tool == ToolListCollections {
				in["db_name"] = "orders"
			}
			h.expectCode(tool, in, envelope.InvalidArgument)
			if h.runner.sent != 0 {
				t.Errorf("commands sent = %d, want none", h.runner.sent)
			}

			var f listingFilters
			f.NamePattern = long
			if err := f.compilePattern(); !envelope.IsCode(err, envelope.InvalidArgument) {
				t.Errorf("compilePattern = %v, want INVALID_ARGUMENT", err)
			}
			if f.pattern != nil {
				t.Error("a refused pattern must not be compiled")
			}
		})
	}
}
