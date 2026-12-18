package tools

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// logLine writes one line of a getLog reply the way mongod does: JSON text
// with the timestamp in a $date object.
func logLine(id int, severity, component, msg string, attr bson.D) string {
	doc := bson.D{
		{Key: "t", Value: bson.D{{Key: "$date", Value: "2026-12-13T10:30:00.123+00:00"}}},
		{Key: "s", Value: severity},
		{Key: "c", Value: component},
		{Key: "id", Value: int32(id)},
		{Key: "ctx", Value: "conn12"},
		{Key: "msg", Value: msg},
	}
	if attr != nil {
		doc = append(doc, bson.E{Key: "attr", Value: attr})
	}
	b, err := json.Marshal(doc)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func logStrings(lines ...string) []any {
	out := make([]any, len(lines))
	for i, l := range lines {
		out[i] = l
	}
	return out
}

// nth returns the i-th shaped line, from a list of lines or from a data
// block that holds them under "lines".
func nth(lines any, i int) map[string]any {
	var arr []any
	switch v := lines.(type) {
	case []any:
		arr = v
	case map[string]any:
		arr, _ = v["lines"].([]any)
	}
	m, _ := arr[i].(map[string]any)
	return m
}

func TestShapeLogs(t *testing.T) {
	buffer := logStrings(
		logLine(1, "I", "NETWORK", "connection accepted", bson.D{{Key: "remote", Value: "10.0.0.1:51000"}}),
		logLine(2, "W", "STORAGE", "Slow query", nil),
		logLine(3, "E", "WRITE", "writer worker failed", nil),
		logLine(4, "F", "ASSERTION", "fatal assertion", nil),
		logLine(5, "I", "NETWORK", "Connection ended", nil),
		logLine(6, "W", "NETWORK", "Connection refused", nil),
	)

	t.Run("severity", func(t *testing.T) {
		out, matched, _ := shapeLogs(buffer, logOptions{minSeverity: severityRank["W"], tail: 50})
		if matched != 4 || len(out) != 4 {
			t.Fatalf("matched %d, returned %d; want the F, E, W and W lines", matched, len(out))
		}
		// Newest first: the last W line of the buffer, then F, E, and the
		// oldest W last.
		var msgs []string
		for i := range out {
			msgs = append(msgs, nth(out, i)["msg"].(string))
		}
		if want := []string{"Connection refused", "fatal assertion", "writer worker failed", "Slow query"}; !equal(msgs, want) {
			t.Errorf("order = %v, want %v", msgs, want)
		}
	})

	t.Run("pattern on msg and component", func(t *testing.T) {
		out, matched, _ := shapeLogs(buffer, logOptions{
			minSeverity: severityRank["I"], tail: 50, pattern: regexp.MustCompile(`(?i)^connection (accepted|ended)$`),
		})
		if matched != 2 || len(out) != 2 {
			t.Fatalf("matched %d, returned %d, want the two NETWORK lines by message", matched, len(out))
		}
		if _, matched, _ = shapeLogs(buffer, logOptions{
			minSeverity: severityRank["I"], tail: 50, pattern: regexp.MustCompile(`(?i)storage`),
		}); matched != 1 {
			t.Errorf("the component is matched too: %d", matched)
		}
	})

	t.Run("the tail is the newest of what passed", func(t *testing.T) {
		out, matched, _ := shapeLogs(buffer, logOptions{minSeverity: severityRank["W"], tail: 2})
		if matched != 4 || len(out) != 2 {
			t.Fatalf("matched %d, returned %d", matched, len(out))
		}
		if nth(out, 0)["msg"] != "Connection refused" || nth(out, 1)["msg"] != "fatal assertion" {
			t.Errorf("tail = %s", show(out))
		}
	})

	t.Run("nothing matches", func(t *testing.T) {
		out, matched, _ := shapeLogs(buffer, logOptions{minSeverity: severityRank["E"], tail: 50})
		if matched != 2 || len(out) != 2 {
			t.Fatalf("matched %d, returned %d", matched, len(out))
		}
	})

	t.Run("line shape", func(t *testing.T) {
		out, _, _ := shapeLogs(logStrings(buffer[0].(string)), logOptions{minSeverity: severityRank["I"], tail: 50, maxAttr: 300})
		want := map[string]any{
			"t": "2026-12-13T10:30:00.123+00:00", "s": "I", "c": "NETWORK", "id": 1, "ctx": "conn12",
			"msg": "connection accepted", "attr": `{"remote":"10.0.0.1:51000"}`,
		}
		if !equal(nth(out, 0), want) {
			t.Errorf("line = %s, want %s", show(nth(out, 0)), show(want))
		}
	})

	t.Run("attr is cut", func(t *testing.T) {
		long := bson.D{{Key: "a", Value: strings.Repeat("x", 400)}, {Key: "b", Value: int32(1)}}
		out, _, _ := shapeLogs(logStrings(logLine(1, "I", "X", "m", long)), logOptions{minSeverity: 3, tail: 50, maxAttr: 50})
		attr, _ := nth(out, 0)["attr"].(string)
		if len([]rune(attr)) != 50 {
			t.Errorf("attr = %q, want 50 characters", attr)
		}
	})

	t.Run("attr is cut on a character boundary", func(t *testing.T) {
		attr := bson.D{{Key: "k", Value: strings.Repeat("é", 60)}}
		out, _, _ := shapeLogs(logStrings(logLine(1, "I", "X", "m", attr)), logOptions{minSeverity: 3, tail: 50, maxAttr: 11})
		got, _ := nth(out, 0)["attr"].(string)
		// Eleven characters: the six of the JSON prefix and five accents,
		// which is eleven bytes short of what a byte count would keep.
		if want := `{"k":"ééééé`; got != want {
			t.Errorf("attr = %q, want %q", got, want)
		}
	})

	t.Run("a slow query omits its statement", func(t *testing.T) {
		attr := bson.D{
			{Key: "type", Value: "command"},
			{Key: "ns", Value: "orders.events"},
			{Key: "command", Value: bson.D{{Key: "find", Value: "events"}, {Key: "filter", Value: bson.D{{Key: "email", Value: "a@b.c"}}}}},
			{Key: "originatingCommand", Value: bson.D{{Key: "find", Value: "events"}}},
			{Key: "planSummary", Value: "IXSCAN {a: 1}"},
			{Key: "durationMillis", Value: int32(2400)},
			{Key: "reslen", Value: int32(110)},
			{Key: "numYields", Value: int32(5)},
			{Key: "keysExamined", Value: int32(12)},
		}
		out, _, _ := shapeLogs(logStrings(logLine(slowQueryLogID, "W", "WRITE", "Slow query", attr)), logOptions{minSeverity: 2, tail: 50, maxAttr: 300})
		got, _ := nth(out, 0)["attr"].(string)
		want := `{"type":"command","ns":"orders.events","planSummary":"IXSCAN {a: 1}","durationMillis":2400,"reslen":110,"numYields":5,"keysExamined":12}`
		if got != want {
			t.Errorf("attr = %s\n      want %s", got, want)
		}
		if strings.Contains(got, "a@b.c") || strings.Contains(got, "filter") {
			t.Errorf("the query text with its literal values leaked: %s", got)
		}
	})

	t.Run("another entry keeps its attributes whole", func(t *testing.T) {
		attr := bson.D{{Key: "command", Value: "shutdown"}}
		out, _, _ := shapeLogs(logStrings(logLine(22943, "I", "NETWORK", "connection accepted", attr)), logOptions{minSeverity: 3, tail: 50, maxAttr: 300})
		if got, _ := nth(out, 0)["attr"].(string); got != `{"command":"shutdown"}` {
			t.Errorf("attr = %s", got)
		}
	})

	t.Run("a line that is not JSON", func(t *testing.T) {
		out, matched, unparsable := shapeLogs(logStrings("{not json", buffer[1].(string)), logOptions{minSeverity: 3, tail: 50})
		if matched != 1 || unparsable != 1 || len(out) != 1 {
			t.Errorf("matched %d, unparsable %d, returned %d", matched, unparsable, len(out))
		}
	})

	t.Run("an empty buffer", func(t *testing.T) {
		out, matched, _ := shapeLogs(nil, logOptions{minSeverity: 3, tail: 50})
		if matched != 0 || out == nil || len(out) != 0 {
			t.Errorf("out = %v, want an empty array, not null", out)
		}
	})
}

func TestServerLogsTool(t *testing.T) {
	h := newHarness(t)
	buffer := logStrings(
		logLine(1, "I", "NETWORK", "connection accepted", nil),
		logLine(2, "W", "STORAGE", "Slow query", nil),
		logLine(3, "I", "NETWORK", "Connection ended", nil),
	)
	h.runner.script = []reply{{name: "getLog", db: "admin", doc: bson.D{
		{Key: "totalLinesWritten", Value: int32(4096)},
		{Key: "log", Value: bson.A{buffer[0], buffer[1], buffer[2]}},
	}}}
	env := h.expectOK(ToolGetServerLogs, args(map[string]any{
		"tail_lines": 1, "alert_id": "A-1", "filter_pattern": "conn", "min_severity": "I",
	}))

	h.wantField(env, "log_name", "global")
	h.wantField(env, "total_lines_written", 4096)
	h.wantField(env, "lines_in_buffer", 3)
	h.wantField(env, "matched_lines", 2)
	h.wantField(env, "returned_lines", 1)
	if msg := nth(env.Data, 0)["msg"]; msg != "Connection ended" {
		t.Errorf("lines = %s", show(env.Data["lines"]))
	}
	if len(env.Warnings) != 1 || !strings.Contains(env.Warnings[0], "newest 1 of 2") {
		t.Errorf("warnings = %v", env.Warnings)
	}
	if h.audit.records[0].AlertID != "A-1" {
		t.Errorf("alert_id reaches the audit row: %+v", h.audit.records[0])
	}
}

// TestServerLogsDefaults: what the tool asks for when the caller says
// nothing: the global log, the newest 50 lines of severity W and up, and no
// pattern.
func TestServerLogsDefaults(t *testing.T) {
	h := newHarness(t)
	h.runner.script = []reply{{name: "getLog", db: "admin", doc: bson.D{
		{Key: "log", Value: bson.A{logLine(1, "I", "NETWORK", "connection accepted", nil), logLine(2, "W", "X", "warned", nil)}},
	}}}
	env := h.expectOK(ToolGetServerLogs, args(nil))
	h.wantField(env, "log_name", "global")
	h.wantField(env, "matched_lines", 1)
	h.wantField(env, "returned_lines", 1)
}

// TestServerLogsWithoutStartupWarnings: a node whose startup was clean has
// no startupWarnings log. That is an empty result with a warning, not a
// failure.
func TestServerLogsWithoutStartupWarnings(t *testing.T) {
	h := newHarness(t)
	h.runner.script = []reply{{name: "getLog", db: "admin", err: mongo.CommandError{
		Code: codeOperationFailed, Name: "OperationFailed", Message: "No log named 'startupWarnings'",
	}}}

	env := h.expectOK(ToolGetServerLogs, args(map[string]any{"log_name": "startupWarnings"}))
	h.wantField(env, "log_name", "startupWarnings")
	h.wantField(env, "returned_lines", 0)
	h.wantField(env, "lines", []any{})
	if len(env.Warnings) != 1 || !strings.Contains(env.Warnings[0], "startupWarnings") {
		t.Errorf("warnings = %v", env.Warnings)
	}
}

// TestServerLogsOtherFailuresAreErrors: only the missing log is an empty
// result; anything else the server rejects stays a failure.
func TestServerLogsOtherFailuresAreErrors(t *testing.T) {
	h := newHarness(t)
	h.runner.script = []reply{{name: "getLog", db: "admin", err: mongo.CommandError{
		Code: 26, Name: "NamespaceNotFound", Message: "something else",
	}}}
	h.expectCode(ToolGetServerLogs, args(nil), envelope.MongodbError)
}

// TestServerLogsCeiling: the tail cannot be asked above the ceiling, which
// is the one set when the tools were registered.
func TestServerLogsCeiling(t *testing.T) {
	d := specDeps()
	d.MaxLogTailLines = 20
	withDeps(t, d)
	h := newHarness(t)
	h.runner.script = []reply{
		{name: "getLog", db: "admin", doc: bson.D{{Key: "log", Value: bson.A{logLine(1, "W", "X", "warned", nil)}}}},
		{name: "getLog", db: "admin", doc: bson.D{{Key: "log", Value: bson.A{logLine(1, "W", "X", "warned", nil)}}}},
	}
	h.expectCode(ToolGetServerLogs, args(map[string]any{"tail_lines": 500}), envelope.InvalidArgument)
	env := h.expectOK(ToolGetServerLogs, args(map[string]any{"tail_lines": 20}))
	h.wantField(env, "returned_lines", 1)
}

// TestServerLogsPatternBound: a pattern longer than the cap costs nothing.
// The schema advertises the cap, so the SDK refuses it before the handler
// runs; the check refuses it too, for a pattern that reaches the tool
// another way. One of exactly the cap still compiles.
func TestServerLogsPatternBound(t *testing.T) {
	h := newHarness(t)
	long := strings.Repeat("a", maxPatternLen+1)
	h.expectCode(ToolGetServerLogs, args(map[string]any{"filter_pattern": long}), envelope.InvalidArgument)
	if h.runner.sent != 0 {
		t.Errorf("commands sent = %d, want none", h.runner.sent)
	}

	in := &logsInput{FilterPattern: long}
	if err := logChecks(in, nil).check(); !envelope.IsCode(err, envelope.InvalidArgument) {
		t.Errorf("logChecks = %v, want INVALID_ARGUMENT", err)
	}
	if in.pattern != nil {
		t.Error("a refused pattern must not be compiled")
	}

	h.runner.script = []reply{{name: "getLog", db: "admin", doc: bson.D{
		{Key: "log", Value: bson.A{logLine(1, "W", "X", "warned", nil)}},
	}}}
	env := h.expectOK(ToolGetServerLogs, args(map[string]any{"filter_pattern": strings.Repeat("a", maxPatternLen)}))
	h.wantField(env, "matched_lines", 0)
}

// TestServerLogsPatternIsCaseInsensitiveThroughout: the (?i) prefix covers
// the whole pattern, alternatives included, so no alternative is left
// case-sensitive.
func TestServerLogsPatternIsCaseInsensitiveThroughout(t *testing.T) {
	h := newHarness(t)
	h.runner.script = []reply{{name: "getLog", db: "admin", doc: bson.D{{Key: "log", Value: bson.A{
		logLine(1, "W", "NETWORK", "Connection refused", nil),
		logLine(2, "W", "STORAGE", "slow QUERY", nil),
		logLine(3, "W", "NETWORK", "nothing to see", nil),
	}}}}}
	env := h.expectOK(ToolGetServerLogs, args(map[string]any{"filter_pattern": "connection|slow query"}))
	h.wantField(env, "matched_lines", 2)
}
