package bsonjson

import (
	"errors"
	"math"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestDecodeOrderedKeepsKeyOrder(t *testing.T) {
	v, err := DecodeOrdered([]byte(`{"$sort": {"b": 1, "a": -1}, "filter": {"z": 1, "y": 2, "x": 3}}`))
	if err != nil {
		t.Fatal(err)
	}
	d, ok := v.(bson.D)
	if !ok {
		t.Fatalf("decoded into %T, want bson.D", v)
	}
	if len(d) != 2 || d[0].Key != "$sort" || d[1].Key != "filter" {
		t.Fatalf("top-level keys = %v, want $sort then filter", keys(d))
	}
	// Sort keys are semantic: {b:1, a:-1} differs from {a:-1, b:1}.
	if got := keys(d[0].Value.(bson.D)); strings.Join(got, ",") != "b,a" {
		t.Errorf("sort keys = %v, want b,a in the caller's order", got)
	}
	if got := keys(d[1].Value.(bson.D)); strings.Join(got, ",") != "z,y,x" {
		t.Errorf("filter keys = %v, want z,y,x", got)
	}
}

func keys(d bson.D) []string {
	out := make([]string, len(d))
	for i, e := range d {
		out[i] = e.Key
	}
	return out
}

func TestDecodeOrderedTypesNumbers(t *testing.T) {
	v, err := DecodeOrdered([]byte(`{"a": 5, "b": -3, "c": 2147483648, "d": 2.5, "e": 1.0, "f": 9007199254740993, "g": 1e3, "h": null, "i": true, "j": "s", "k": [1, "two", {"l": 3}]}`))
	if err != nil {
		t.Fatal(err)
	}
	d := v.(bson.D)
	want := []struct {
		key  string
		want any
	}{
		{"a", int32(5)}, {"b", int32(-3)}, {"c", int64(2147483648)}, {"d", 2.5}, {"e", int32(1)},
		{"f", int64(9007199254740993)}, {"g", int32(1000)}, {"h", nil}, {"i", true}, {"j", "s"},
	}
	for _, w := range want {
		got, _ := Get(d, w.key)
		if got != w.want {
			t.Errorf("%s = %#v (%T), want %#v (%T)", w.key, got, got, w.want, w.want)
		}
	}
	arr, _ := Get(d, "k")
	items, ok := arr.(bson.A)
	if !ok || len(items) != 3 || items[0] != int32(1) || items[1] != "two" {
		t.Errorf("k = %#v, want a bson.A of three typed items", arr)
	}
	if _, ok := Get(items[2], "l"); !ok {
		t.Error("nested documents inside arrays are lost")
	}
}

func TestDecodeOrderedRejectsBadInput(t *testing.T) {
	tests := []string{"", "{", `{"a":1} trailing`, `[1,2] [3]`, `{"a": }`, `nope`, `{"a":1,`}
	for _, in := range tests {
		if _, err := DecodeOrdered([]byte(in)); err == nil {
			t.Errorf("DecodeOrdered(%q) succeeded, want an error", in)
		}
	}
	deep := strings.Repeat("[", maxDepth+2) + strings.Repeat("]", maxDepth+2)
	if _, err := DecodeOrdered([]byte(deep)); !errors.Is(err, ErrTooDeep) {
		t.Errorf("a document nested %d deep: err = %v, want ErrTooDeep", maxDepth+2, err)
	}
	exact := strings.Repeat("[", maxDepth) + "1" + strings.Repeat("]", maxDepth)
	if _, err := DecodeOrdered([]byte(exact)); err != nil {
		t.Errorf("a document nested exactly %d deep was refused: %v", maxDepth, err)
	}
}

func TestGetWorksOnBothRepresentations(t *testing.T) {
	ordered := bson.D{{Key: "a", Value: int32(1)}, {Key: "a", Value: int32(2)}}
	if got, ok := Get(ordered, "a"); !ok || got != int32(1) {
		t.Errorf("Get(bson.D) = %v, %v; want the first match", got, ok)
	}
	for _, doc := range []any{
		bson.M{"a": "m"}, map[string]any{"a": "m"},
	} {
		if _, ok := Get(doc, "a"); !ok {
			t.Errorf("Get(%T) missed the key", doc)
		}
	}
	if _, ok := Get("not a document", "a"); ok {
		t.Error("Get matched a scalar")
	}
	if _, ok := Get(map[string]any{"b": 1}, "a"); ok {
		t.Error("Get reported an absent key")
	}
}

func TestSize(t *testing.T) {
	n, err := Size(map[string]any{"a": 1})
	if err != nil || n != len(`{"a":1}`) {
		t.Errorf("Size = %d, %v", n, err)
	}
	if _, err := Size(math.Inf(1)); err == nil {
		t.Error("Size accepted +Inf")
	}
}
