package envelope

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

var testTime = time.Date(2026, 12, 12, 10, 30, 0, 0, time.UTC)

func envWith(data map[string]any) *Envelope {
	env := New("0192a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b", "get_server_status", "mongo-a", testTime)
	env.OK(data, nil)
	return env
}

func size(t *testing.T, env *Envelope) int {
	t.Helper()
	b, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return len(b)
}

// items returns n array elements of a realistic size. The truncation
// bookkeeping (meta.omitted and the warning) costs about 120 bytes, so tests
// that exercise halving need payloads that outweigh it.
func items(n int) []any {
	out := make([]any, n)
	for i := range out {
		out[i] = fmt.Sprintf("op-%06d", i)
	}
	return out
}

// truncated returns env marked as truncated by a Fit call with the given
// limit: meta and the warning carry exactly what Fit would write. The
// truncation bookkeeping is part of the capped size, so a test limit has to
// account for it.
func truncated(env *Envelope, limit int, omitted ...string) *Envelope {
	env.Meta.Truncated = true
	env.Meta.Omitted = omitted
	env.Warnings = append(env.Warnings, truncationWarning(limit, omitted))
	return env
}

// limitFor returns a limit that exactly fits the envelope build returns. The
// warning text embeds the limit itself, so the size is recomputed until it is
// stable.
func limitFor(t *testing.T, build func(limit int) *Envelope) int {
	t.Helper()
	limit := 1000
	for range 5 {
		next := size(t, build(limit))
		if next == limit {
			return limit
		}
		limit = next
	}
	t.Fatal("limit did not converge")
	return 0
}

func TestFitUnderLimitLeavesEnvelopeUntouched(t *testing.T) {
	env := envWith(map[string]any{"uptime": 42})
	before := size(t, env)

	Fit(env, before, "raw_explain")

	if env.Meta.Truncated {
		t.Error("Truncated = true, want false")
	}
	if env.Meta.Omitted != nil {
		t.Errorf("Omitted = %v, want nil", env.Meta.Omitted)
	}
	if len(env.Warnings) != 0 {
		t.Errorf("Warnings = %v, want none", env.Warnings)
	}
	if got := env.Data["uptime"]; got != 42 {
		t.Errorf("Data changed: %v", env.Data)
	}
}

func TestFitDropsOptionalBlocksInOrder(t *testing.T) {
	limit := limitFor(t, func(limit int) *Envelope {
		return truncated(envWith(map[string]any{
			"winning_plan": "IXSCAN",
			"chunk_ranges": strings.Repeat("y", 200),
		}), limit, "raw_explain")
	})

	env := envWith(map[string]any{
		"winning_plan": "IXSCAN",
		"raw_explain":  strings.Repeat("x", 400),
		"chunk_ranges": strings.Repeat("y", 200),
	})
	Fit(env, limit, "raw_explain", "chunk_ranges")

	if _, ok := env.Data["raw_explain"]; ok {
		t.Error("raw_explain kept, want dropped first")
	}
	if _, ok := env.Data["chunk_ranges"]; !ok {
		t.Error("chunk_ranges dropped, want kept once the envelope fits")
	}
	if want := []string{"raw_explain"}; strings.Join(env.Meta.Omitted, ",") != strings.Join(want, ",") {
		t.Errorf("Omitted = %v, want %v", env.Meta.Omitted, want)
	}
	if !env.Meta.Truncated {
		t.Error("Truncated = false, want true")
	}
	if n := len(env.Warnings); n != 1 || !strings.Contains(env.Warnings[0], "omitted: raw_explain") {
		t.Errorf("Warnings = %q, want one naming the dropped block", env.Warnings)
	}
	if got := size(t, env); got > limit {
		t.Errorf("size after fit = %d, want <= %d", got, limit)
	}
}

func TestFitDropsEveryOptionalBlockBeforeHalving(t *testing.T) {
	// Both optional blocks have to go before Fit touches an array.
	limit := limitFor(t, func(limit int) *Envelope {
		return truncated(envWith(map[string]any{"items": items(8)}), limit, "raw_explain", "chunk_ranges")
	})

	env := envWith(map[string]any{
		"raw_explain":  strings.Repeat("x", 400),
		"chunk_ranges": strings.Repeat("y", 200),
		"items":        items(8),
	})
	Fit(env, limit, "raw_explain", "chunk_ranges")

	if len(env.Data) != 1 {
		t.Errorf("Data keys left = %d, want only items", len(env.Data))
	}
	if got := env.Data["items"].([]any); len(got) != 8 {
		t.Errorf("len(items) = %d, want 8: arrays are halved only after the optional blocks are gone", len(got))
	}
}

func TestFitHalvesArraysFromTheEnd(t *testing.T) {
	const original, kept = 32, 4
	limit := limitFor(t, func(limit int) *Envelope {
		return truncated(envWith(map[string]any{"ops": items(kept), "fixed": "v"}), limit, "ops: kept 4 of 32 entries")
	})

	env := envWith(map[string]any{"ops": items(original), "fixed": "v"})
	Fit(env, limit)

	ops, ok := env.Data["ops"].([]any)
	if !ok {
		t.Fatalf("ops = %T, want []any", env.Data["ops"])
	}
	if len(ops) != kept {
		t.Fatalf("len(ops) = %d, want %d (32 halved twice)", len(ops), kept)
	}
	for i, v := range ops {
		if v != fmt.Sprintf("op-%06d", i) {
			t.Fatalf("ops[%d] = %v, want op-%06d: the head of the array must survive", i, v, i)
		}
	}
	want := "ops: kept 4 of 32 entries"
	if len(env.Meta.Omitted) != 1 || env.Meta.Omitted[0] != want {
		t.Errorf("Omitted = %v, want [%q]", env.Meta.Omitted, want)
	}
	if env.Data["fixed"] != "v" {
		t.Error("non-array data was modified")
	}
	if got := size(t, env); got > limit {
		t.Errorf("size after fit = %d, want <= %d", got, limit)
	}
}

func TestFitHalvesNestedArrays(t *testing.T) {
	const original, kept = 16, 2
	notes := []string{"shards[0].stages: kept 2 of 16 entries", "shards[1].stages: kept 2 of 16 entries"}
	limit := limitFor(t, func(limit int) *Envelope {
		return truncated(envWith(map[string]any{
			"shards": []any{
				map[string]any{"shard": "sh1", "stages": items(kept)},
				map[string]any{"shard": "sh2", "stages": items(kept)},
			},
		}), limit, notes...)
	})

	env := envWith(map[string]any{
		"shards": []any{
			map[string]any{"shard": "sh1", "stages": items(original)},
			map[string]any{"shard": "sh2", "stages": items(original)},
		},
	})
	Fit(env, limit)

	shards := env.Data["shards"].([]any)
	if len(shards) != 2 {
		t.Fatalf("len(shards) = %d, want 2", len(shards))
	}
	for _, s := range shards {
		if n := len(s.(map[string]any)["stages"].([]any)); n != kept {
			t.Errorf("stages kept = %d, want %d", n, kept)
		}
	}
	if strings.Join(env.Meta.Omitted, "|") != strings.Join(notes, "|") {
		t.Errorf("Omitted = %v, want %v", env.Meta.Omitted, notes)
	}
	if got := size(t, env); got > limit {
		t.Errorf("size after fit = %d, want <= %d", got, limit)
	}
}

func TestFitCutsAStructuralArrayOnlyOnceNestedOnesAreExhausted(t *testing.T) {
	// A limit that fits only one shard with one stage each.
	notes := []string{"shards: kept 1 of 2 entries", "shards[0].stages: kept 1 of 16 entries"}
	limit := limitFor(t, func(limit int) *Envelope {
		return truncated(envWith(map[string]any{
			"shards": []any{
				map[string]any{"shard": "sh1", "stages": items(1)},
			},
		}), limit, notes...)
	})

	env := envWith(map[string]any{
		"shards": []any{
			map[string]any{"shard": "sh1", "stages": items(16)},
			map[string]any{"shard": "sh2", "stages": items(16)},
		},
	})
	Fit(env, limit)

	if got := len(env.Data["shards"].([]any)); got != 1 {
		t.Fatalf("len(shards) = %d, want 1", got)
	}
	if got := env.Data["shards"].([]any)[0].(map[string]any)["shard"]; got != "sh1" {
		t.Errorf("surviving shard = %q, want the first one", got)
	}
	// The second shard's stages no longer exist, so it gets no note.
	if strings.Join(env.Meta.Omitted, "|") != strings.Join(notes, "|") {
		t.Errorf("Omitted = %v, want %v", env.Meta.Omitted, notes)
	}
	if got := size(t, env); got > limit {
		t.Errorf("size after fit = %d, want <= %d", got, limit)
	}
}

func TestFitLastResortElidesData(t *testing.T) {
	dropped := []string{"data"}
	limit := limitFor(t, func(limit int) *Envelope {
		env := envWith(nil)
		env.Data = map[string]any{"elided": true}
		return truncated(env, limit, dropped...)
	})

	// A large string is neither an optional block nor an array, so nothing
	// but the last resort can make it fit.
	env := envWith(map[string]any{"blob": strings.Repeat("x", 2000)})
	Fit(env, limit)

	if len(env.Data) != 1 || env.Data["elided"] != true {
		t.Errorf("Data = %v, want {elided: true}", env.Data)
	}
	if strings.Join(env.Meta.Omitted, ",") != strings.Join(dropped, ",") {
		t.Errorf("Omitted = %v, want %v", env.Meta.Omitted, dropped)
	}
	if !env.Meta.Truncated {
		t.Error("Truncated = false, want true")
	}
	if got := size(t, env); got > limit {
		t.Errorf("size after fit = %d, want <= %d", got, limit)
	}
}

func TestFitElidesOnlyAfterEveryOtherStep(t *testing.T) {
	// The same limit as above must first drop the optional block and halve
	// the array, and reach the last resort only because of the blob.
	dropped := []string{"members", "data"}
	limit := limitFor(t, func(limit int) *Envelope {
		env := envWith(nil)
		env.Data = map[string]any{"elided": true}
		return truncated(env, limit, dropped...)
	})

	env := envWith(map[string]any{
		"members": items(64),
		"blob":    strings.Repeat("x", 2000),
	})
	Fit(env, limit, "members")

	if strings.Join(env.Meta.Omitted, ",") != strings.Join(dropped, ",") {
		t.Errorf("Omitted = %v, want %v in that order", env.Meta.Omitted, dropped)
	}
	if len(env.Data) != 1 || env.Data["elided"] != true {
		t.Errorf("Data = %v, want {elided: true}", env.Data)
	}
}

func TestFitStopsAtSingleElementArrays(t *testing.T) {
	limit := limitFor(t, func(limit int) *Envelope {
		return truncated(envWith(map[string]any{"one": []any{"only"}, "many": items(1)}), limit, "many: kept 1 of 64 entries")
	})

	env := envWith(map[string]any{"one": []any{"only"}, "many": items(64)})
	Fit(env, limit)

	if got := env.Data["one"].([]any); len(got) != 1 {
		t.Errorf("len(one) = %d, want 1: a one-element array cannot be halved", len(got))
	}
	if got := env.Data["many"].([]any); len(got) != 1 {
		t.Errorf("len(many) = %d, want 1", len(got))
	}
	if got := size(t, env); got > limit {
		t.Errorf("size after fit = %d, want <= %d", got, limit)
	}
}

func TestFitNeverTruncatesMetaErrorOrWarnings(t *testing.T) {
	long := strings.Repeat("w", 2000)
	env := envWith(map[string]any{"items": items(8)})
	env.Warnings = []string{long}
	env.Meta.ServerName = strings.Repeat("s", 300)
	env.Error = &ErrorBody{Code: MongodbError, Message: strings.Repeat("e", 300)}

	Fit(env, 600)

	if len(env.Warnings) != 2 || env.Warnings[0] != long {
		t.Error("caller warnings were modified")
	}
	if len(env.Meta.ServerName) != 300 {
		t.Error("meta was modified")
	}
	if len(env.Error.Message) != 300 {
		t.Error("error was modified")
	}
	if len(env.Data) != 1 || env.Data["elided"] != true {
		t.Errorf("Data = %v, want {elided: true}", env.Data)
	}
}

func TestFitResultNeverExceedsLimitUnlessFixedPartsDo(t *testing.T) {
	full := size(t, envWith(map[string]any{
		"logs":   items(24),
		"detail": strings.Repeat("d", 150),
	}))
	// logs (24 x 12 bytes) can shrink to one entry, about 276 bytes; below
	// that only the fixed parts remain and data has to be elided.
	const survivesFrom, elidesThrough = 640, 500
	if full <= survivesFrom {
		t.Fatalf("test setup: full size %d leaves no room to truncate", full)
	}
	for _, limit := range []int{1, 50, 200, 300, elidesThrough, survivesFrom, 680, full - 1} {
		env := envWith(map[string]any{
			"logs":   items(24),
			"detail": strings.Repeat("d", 150),
		})
		Fit(env, limit)

		got := size(t, env)
		_, elided := env.Data["elided"]
		// When the fixed parts alone exceed the limit, data is elided and
		// the envelope is still returned, slightly over.
		if got > limit && !elided {
			t.Errorf("limit %d: size = %d with data not elided; Omitted = %v, Warnings = %q",
				limit, got, env.Meta.Omitted, env.Warnings)
		}
		if !env.Meta.Truncated || len(env.Meta.Omitted) == 0 {
			t.Errorf("limit %d: Truncated = %v, Omitted = %v, want the truncation recorded",
				limit, env.Meta.Truncated, env.Meta.Omitted)
		}
		if limit <= elidesThrough && !elided {
			t.Errorf("limit %d: data survived (size %d), want it elided", limit, got)
		}
		if limit >= survivesFrom && elided {
			t.Errorf("limit %d: data elided, want an array reduced to fit", limit)
		}
	}
}

func TestFailSetsStatusAndOmitsData(t *testing.T) {
	tests := []struct {
		code       Code
		wantStatus Status
		retryable  bool
	}{
		{GuardrailBlocked, StatusBlocked, false},
		{ServerBusy, StatusError, true},
		{CmdbUnavailable, StatusError, true},
		{ConnectionTimeout, StatusError, true},
		{CommandTimeout, StatusError, false},
		{AuthFailed, StatusError, false},
		{InvalidArgument, StatusError, false},
		{MongodbError, StatusError, false},
		{InternalError, StatusError, false},
	}
	for _, tc := range tests {
		env := envWith(map[string]any{"x": 1})
		env.Fail(Err(tc.code, "something happened"))

		if env.Status != tc.wantStatus {
			t.Errorf("%s: Status = %q, want %q", tc.code, env.Status, tc.wantStatus)
		}
		if env.Data != nil {
			t.Errorf("%s: Data = %v, want omitted on failure", tc.code, env.Data)
		}
		if env.Error == nil || env.Error.Code != tc.code || env.Error.Message != "something happened" {
			t.Errorf("%s: Error = %+v, want the code and message", tc.code, env.Error)
		}
		if env.Error.Retryable != tc.retryable {
			t.Errorf("%s: Retryable = %v, want %v", tc.code, env.Error.Retryable, tc.retryable)
		}
	}
}

func TestFailThenOKClearsError(t *testing.T) {
	env := envWith(nil)
	env.Fail(Err(ServerNotFound, "missing"))
	env.OK(map[string]any{"a": 1}, []string{"note"})

	if env.Status != StatusOK || env.Error != nil {
		t.Errorf("Status = %q, Error = %v, want a clean success", env.Status, env.Error)
	}
	if len(env.Warnings) != 1 {
		t.Errorf("Warnings = %v, want the one added by OK", env.Warnings)
	}
}

func TestFailIgnoresNilError(t *testing.T) {
	env := envWith(map[string]any{"a": 1})
	env.Fail(nil)
	if env.Status != StatusOK || env.Data == nil {
		t.Errorf("Status = %q, Data = %v, want an untouched success", env.Status, env.Data)
	}
}

func TestFailKeepsCallerWarnings(t *testing.T) {
	env := envWith(nil)
	env.Warnings = []string{"note"}
	env.Fail(Err(ServerBusy, "busy"))
	if len(env.Warnings) != 1 || env.Warnings[0] != "note" {
		t.Errorf("Warnings = %q, want the caller's note kept", env.Warnings)
	}
}

func TestAsKeepsTypedAndWrapsUnknownErrors(t *testing.T) {
	typed := Err(ServerNotFound, "missing")
	nested := errors.Join(errors.New("outer"), typed)
	if got := As(nested); got != typed {
		t.Errorf("As(typed) = %p, want the original %p", got, typed)
	}
	if !IsCode(nested, ServerNotFound) || IsCode(nested, ServerBusy) {
		t.Error("IsCode must match the code of the typed error in the chain")
	}

	plain := errors.New("boom")
	got := As(plain)
	if got.Code != InternalError {
		t.Errorf("Code = %s, want %s", got.Code, InternalError)
	}
	if !errors.Is(got, plain) {
		t.Error("the cause must stay reachable through errors.Is")
	}
	if !strings.Contains(got.Detail, "boom") {
		t.Errorf("Detail = %q, want the cause text", got.Detail)
	}
	if As(nil) != nil {
		t.Error("As(nil) = non-nil, want nil")
	}
}

func TestBoundCutsOnRuneBoundary(t *testing.T) {
	s := strings.Repeat("é", 100) // 200 bytes
	got := bound(s, 60)
	if len(got) > 60 {
		t.Errorf("len = %d, want <= 60", len(got))
	}
	if !strings.HasSuffix(got, "...") || !utf8.ValidString(got) {
		t.Errorf("got %q, want a valid UTF-8 string ending in ...", got)
	}
	if bound("short", 60) != "short" {
		t.Error("a string within the bound must be returned unchanged")
	}
}

func TestErrorStringAndUnwrap(t *testing.T) {
	cause := errors.New("dial tcp: connection refused")
	e := Wrap(cause, ConnectionTimeout, "target unreachable within 3000 ms")
	if got, want := e.Error(), "CONNECTION_TIMEOUT: target unreachable within 3000 ms"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if !errors.Is(e, cause) {
		t.Error("errors.Is must reach the cause")
	}
	if e.Detail != cause.Error() {
		t.Errorf("Detail = %q, want the cause text", e.Detail)
	}
	if got := e.WithDetail("selected after %d ms", 3000); got.Detail != "selected after 3000 ms" || e.Detail == got.Detail {
		t.Errorf("WithDetail must return a copy: got %q, original %q", got.Detail, e.Detail)
	}
	if got := fmt.Sprint(Err(InvalidArgument, "bad %s: %d", "limit", 5)); got != "INVALID_ARGUMENT: bad limit: 5" {
		t.Errorf("Sprint(Err(...)) = %q, want the formatted message", got)
	}
	if got := bound(strings.Repeat("a", 600), maxDetail); len(got) != maxDetail {
		t.Errorf("len(bound) = %d, want exactly %d", len(got), maxDetail)
	}
}

// TestTypedNilErrorIsAFaultNotASuccess: a nil *Error handed over as an error
// is not nil to the caller that compares against nil. That is what a
// `return MapError(nil)` produces, and it once emptied every cursor-based
// reply and crashed the process on the next errors.As. It must not crash,
// and it must not read as an empty success: it is a fault in the server.
func TestTypedNilErrorIsAFaultNotASuccess(t *testing.T) {
	// Through a function, so that the comparison is not folded away.
	err := typedNil()
	if err == nil {
		t.Fatal("the premise of this test: a typed nil is not a nil interface")
	}

	// Reading it must not panic, whatever the caller reaches for.
	var target *Error
	if !errors.As(err, &target) || target != nil {
		t.Errorf("errors.As found %v, want the nil pointer itself", target)
	}
	if got := err.Error(); got != "<nil error>" {
		t.Errorf("Error() = %q, want the text of a nil error", got)
	}
	if cause := err.(*Error).Unwrap(); cause != nil {
		t.Errorf("a nil error unwraps to nil, got %v", cause)
	}

	// And what the envelope makes of it is an INTERNAL_ERROR, never a
	// success without data.
	if got := As(err); got == nil || got.Code != InternalError {
		t.Errorf("As = %v, want an INTERNAL_ERROR", got)
	}
	// IsCode names no code for it, as for no error at all.
	if IsCode(err, InternalError) || IsCode(err, MongodbError) {
		t.Error("IsCode: a nil error carries no code")
	}
	env := New("0192a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b", "get_coll_stats", "mongo-a", testTime)
	env.OK(map[string]any{"half": "written"}, nil)
	env.Fail(As(err))
	if env.Status != StatusError || env.Error == nil || env.Error.Code != InternalError || env.Data != nil {
		t.Errorf("envelope = %+v", *env)
	}
}

// typedNil is what a `return MapError(nil)` hands a caller that compares
// against nil: an error interface that holds a nil *Error.
func typedNil() error {
	var typed *Error
	return typed
}
