package bsonjson

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// doc marshals a BSON document and converts it back, as a tool does with a
// server reply.
func doc(t *testing.T, in bson.D) map[string]any {
	t.Helper()
	raw, err := bson.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	m, err := Doc(raw)
	if err != nil {
		t.Fatalf("Doc: %v", err)
	}
	return m
}

func jsonOf(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("the converted value is not valid JSON: %v", err)
	}
	return string(b)
}

func decimal(t *testing.T, s string) bson.Decimal128 {
	t.Helper()
	d, err := bson.ParseDecimal128(s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestEveryBSONTypeBecomesJSON(t *testing.T) {
	when := time.Date(2026, 12, 12, 10, 30, 0, 123e6, time.UTC)
	id := bson.ObjectID{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67}
	uuid := bson.Binary{Subtype: 4, Data: []byte{0x0f, 0x1e, 0x2d, 0x3c, 0x4b, 0x5a, 0x69, 0x78, 0x87, 0x96, 0xa5, 0xb4, 0xc3, 0xd2, 0xe1, 0xf0}}
	m := doc(t, bson.D{
		{Key: "int32", Value: int32(7)},
		{Key: "int64", Value: int64(9007199254740993)},
		{Key: "double", Value: 2.5},
		{Key: "wholeDouble", Value: float64(3)},
		{Key: "nan", Value: math.NaN()},
		{Key: "inf", Value: math.Inf(-1)},
		{Key: "string", Value: "s"},
		{Key: "bool", Value: true},
		{Key: "date", Value: when},
		{Key: "timestamp", Value: bson.Timestamp{T: 1797100000, I: 12}},
		{Key: "objectId", Value: id},
		{Key: "uuid", Value: uuid},
		{Key: "binary", Value: bson.Binary{Subtype: 0, Data: []byte{1, 2}}},
		{Key: "regex", Value: bson.Regex{Pattern: "^a", Options: "i"}},
		{Key: "decimal", Value: decimal(t, "1.25")},
		{Key: "minKey", Value: bson.MinKey{}},
		{Key: "maxKey", Value: bson.MaxKey{}},
		{Key: "undefined", Value: bson.Undefined{}},
		{Key: "null", Value: nil},
		{Key: "nested", Value: bson.D{{Key: "a", Value: int32(1)}, {Key: "b", Value: bson.A{int32(1), "x", bson.D{{Key: "c", Value: true}}}}}},
		{Key: "emptyArray", Value: bson.A{}},
	})

	// Compare as decoded JSON: object key order is not part of the contract.
	wantJSON := `{
		"binary": {"$binary": {"base64": "AQI=", "subType": "00"}},
		"bool": true, "date": "2026-12-12T10:30:00.123Z", "decimal": "1.25",
		"double": 2.5, "emptyArray": [], "inf": null, "int32": 7,
		"int64": 9007199254740993, "minKey": "MinKey", "maxKey": "MaxKey",
		"nan": null, "nested": {"a": 1, "b": [1, "x", {"c": true}]},
		"null": null, "objectId": "0123456789abcdef01234567",
		"regex": {"$options": "i", "$regex": "^a"}, "string": "s",
		"timestamp": {"i": 12, "t": 1797100000}, "undefined": null,
		"uuid": "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0", "wholeDouble": 3
	}`
	var want, got any
	if err := json.Unmarshal([]byte(wantJSON), &want); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(jsonOf(t, m)), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("converted document differs:\n got %s\nwant %s", jsonOf(t, got), jsonOf(t, want))
	}
	// A whole double keeps its JSON number form.
	if raw := jsonOf(t, m["wholeDouble"]); raw != "3" {
		t.Errorf("wholeDouble = %s, want 3", raw)
	}
}

func TestDatesAreReportedInUTC(t *testing.T) {
	// A DateTime decoded from BSON is already UTC; a time in another zone
	// handed to Value must be converted.
	ist, err := time.LoadLocation("Asia/Kolkata")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	local := time.Date(2026, 12, 12, 16, 0, 0, 0, ist)
	if got := Value(local); got != "2026-12-12T10:30:00.000Z" {
		t.Errorf("Value(local time) = %v, want the UTC instant", got)
	}
	var nilTime *time.Time
	if got := Value(nilTime); got != nil {
		t.Errorf("Value(nil *time.Time) = %v, want null", got)
	}
}

func TestValueHandlesGoSlicesAndMaps(t *testing.T) {
	v := Value(map[string]any{"list": []string{"a", "b"}, "ptr": &[]int{1}, "typed": []int32{1, 2}})
	want := `{"list":["a","b"],"ptr":[1],"typed":[1,2]}`
	if got := jsonOf(t, v); got != want {
		t.Errorf("got %s, want %s", got, want)
	}
	var nilSlice []int
	if got := Value(nilSlice); len(got.([]any)) != 0 {
		t.Errorf("a nil slice = %v, want an empty array", got)
	}
	if got := Value(uint64(math.MaxUint64)); got != uint64(math.MaxUint64) {
		t.Errorf("a uint64 above the int64 range = %v (%T), want it kept exact", got, got)
	}
	if got := Value(struct{ A int }{A: 1}); got != "{1}" {
		t.Errorf("an unknown type = %v, want it rendered as text", got)
	}
}

func TestValueAcceptsOrderedDocuments(t *testing.T) {
	v := Value(bson.D{{Key: "z", Value: int32(1)}, {Key: "a", Value: bson.M{"b": int64(2)}}})
	if got, want := jsonOf(t, v), `{"a":{"b":2},"z":1}`; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

func TestDocRejectsNonDocuments(t *testing.T) {
	if m, err := Doc(nil); m != nil || err != nil {
		t.Errorf("Doc(empty) = %v, %v, want nil, nil", m, err)
	}
	// The BSON length prefix is validated: truncated input is an error.
	raw, _ := bson.Marshal(bson.D{{Key: "a", Value: 1}})
	if _, err := Doc(raw[:len(raw)-3]); err == nil {
		t.Error("Doc accepted a truncated document")
	}
}

func TestLookupFollowsDottedPaths(t *testing.T) {
	m := doc(t, bson.D{
		{Key: "globalLock", Value: bson.D{{Key: "currentQueue", Value: bson.D{{Key: "total", Value: int32(3)}}}}},
		{Key: "wiredTiger", Value: bson.D{{Key: "cache", Value: "bytes currently in the cache"}}},
		{Key: "flowControl", Value: bson.D{{Key: "enabled", Value: true}}},
	})
	tests := []struct {
		path   string
		want   any
		wantOK bool
	}{
		{"globalLock.currentQueue.total", int64(3), true},
		{"flowControl.enabled", true, true},
		{"wiredTiger.cache", "bytes currently in the cache", true},
		{"globalLock.missing", nil, false},
		{"flowControl.enabled.deeper", nil, false},
		{"nosuch", nil, false},
		{"", m, true}, // the document itself
	}
	for _, tc := range tests {
		got, ok := Lookup(m, tc.path)
		if ok != tc.wantOK || (ok && !reflect.DeepEqual(got, tc.want)) {
			t.Errorf("Lookup(%q) = %v, %v; want %v, %v", tc.path, got, ok, tc.want, tc.wantOK)
		}
	}
}

func TestGettersTolerateMissingAndMistypedFields(t *testing.T) {
	m := map[string]any{
		"s": "text", "b": true, "i32": int32(4), "i64": int64(5), "f": 2.5,
		"d": map[string]any{"x": 1}, "a": []any{1}, "wrong": "no",
	}
	if Str(m, "s") != "text" || Str(m, "missing") != "" || Str(m, "b") != "" {
		t.Error("Str")
	}
	if !Bool(m, "b") || Bool(m, "missing") || Bool(m, "s") {
		t.Error("Bool")
	}
	if Int(m, "i32") != 4 || Int(m, "i64") != 5 || Int(m, "f") != 2 || Int(m, "s") != 0 {
		t.Error("Int")
	}
	if Float(m, "f") != 2.5 || Float(m, "i32") != 4 || Float(m, "i64") != 5 || Float(m, "s") != 0 {
		t.Error("Float")
	}
	if Sub(m, "d") == nil || Sub(m, "a") != nil || Sub(m, "missing") != nil {
		t.Error("Sub")
	}
	if len(Arr(m, "a")) != 1 || Arr(m, "d") != nil {
		t.Error("Arr")
	}
}

func TestCanonIsCompactJSON(t *testing.T) {
	got, err := Canon(map[string]any{"b": 1, "a": "x"})
	if err != nil || got != `{"a":"x","b":1}` {
		t.Errorf("Canon = %q, %v", got, err)
	}
	if _, err := Canon(math.Inf(1)); err == nil {
		t.Error("Canon accepted +Inf, which encoding/json rejects")
	}
}
