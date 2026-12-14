// Package bsonjson converts BSON documents into JSON-safe Go values, so a
// server reply can go straight into a response envelope. Dates, ObjectIDs,
// timestamps and binary values become strings, and numbers that JSON cannot
// carry (NaN, infinities) become null.
package bsonjson

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// timeFormat is RFC 3339 with milliseconds, the resolution MongoDB stores.
const timeFormat = "2006-01-02T15:04:05.000Z07:00"

// BSON subtypes that hold a UUID.
const (
	subtypeUUIDOld = 0x03
	subtypeUUID    = 0x04
)

// MinKey and MaxKey are the text a BSON MinKey or MaxKey converts to. Chunk
// and zone ranges use them as open bounds.
const (
	MinKey = "MinKey"
	MaxKey = "MaxKey"
)

// FromRaw decodes a BSON document into JSON-safe values. Documents become
// map[string]any and arrays []any. The plain decoder is used on purpose: the
// v2 BSON API has no options-taking Unmarshal, and conversion below already
// covers everything the options would have changed (document shape,
// ObjectIDs, dates).
func FromRaw(raw bson.Raw) (any, error) {
	var v any
	if err := bson.Unmarshal(raw, &v); err != nil {
		return nil, fmt.Errorf("decoding BSON document: %w", err)
	}
	return Value(v), nil
}

// Doc decodes a BSON document and returns it as a map, or nil when raw is
// empty. A reply that is not an object is a decoding error.
func Doc(raw bson.Raw) (map[string]any, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	v, err := FromRaw(raw)
	if err != nil {
		return nil, err
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("decoding BSON document: got %T, want a document", v)
	}
	return m, nil
}

// Value converts a decoded BSON value into a JSON-safe one. It recurses into
// documents and arrays.
func Value(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case bson.M:
		return convertMap(x)
	case map[string]any:
		return convertMap(x)
	case bson.D:
		m := make(map[string]any, len(x))
		for _, e := range x {
			m[e.Key] = Value(e.Value)
		}
		return m
	case []any:
		return convertSlice(x)
	case string, bool:
		return x
	case int8, int16, int32, int, int64:
		return reflect.ValueOf(x).Int()
	case uint8, uint16, uint32, uint:
		return int64(reflect.ValueOf(x).Uint())
	case uint64:
		u := x
		if u <= math.MaxInt64 {
			return int64(u)
		}
		return u
	case float32:
		return finite(float64(x))
	case float64:
		return finite(x)
	case bson.DateTime:
		// Decoding into any yields bson.DateTime, not time.Time.
		return time.UnixMilli(int64(x)).UTC().Format(timeFormat)
	case time.Time:
		return x.UTC().Format(timeFormat)
	case *time.Time:
		if x == nil {
			return nil
		}
		return x.UTC().Format(timeFormat)
	case bson.Timestamp:
		return map[string]any{"t": int64(x.T), "i": int64(x.I)}
	case bson.ObjectID:
		return x.Hex()
	case bson.Binary:
		return binary(x)
	case bson.Regex:
		return map[string]any{"$regex": x.Pattern, "$options": x.Options}
	case bson.Decimal128:
		return x.String()
	case bson.JavaScript, bson.Symbol:
		return fmt.Sprint(x)
	case bson.Undefined:
		return nil
	case bson.MinKey, *bson.MinKey:
		return MinKey
	case bson.MaxKey, *bson.MaxKey:
		return MaxKey
	}

	// Pointers, typed slices and arrays, and maps with string keys.
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface:
		if rv.IsNil() {
			return nil
		}
		return Value(rv.Elem().Interface())
	case reflect.Slice, reflect.Array:
		if rv.Kind() == reflect.Slice && rv.IsNil() {
			// A missing array is reported as empty, not null.
			return []any{}
		}
		out := make([]any, rv.Len())
		for i := range out {
			out[i] = Value(rv.Index(i).Interface())
		}
		return out
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			return fmt.Sprint(v)
		}
		out := make(map[string]any, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			out[iter.Key().String()] = Value(iter.Value().Interface())
		}
		return out
	}
	// Anything else is rendered as text rather than failing the whole
	// reply: the envelope must stay valid JSON.
	return fmt.Sprint(v)
}

// ParseTime reads a timestamp that Value rendered. It reports false for
// anything else.
func ParseTime(s string) (time.Time, bool) {
	t, err := time.Parse(timeFormat, s)
	return t, err == nil
}

func convertMap(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = Value(v)
	}
	return out
}

func convertSlice(s []any) []any {
	out := make([]any, len(s))
	for i, v := range s {
		out[i] = Value(v)
	}
	return out
}

// finite maps the floats JSON cannot carry to null; server statistics
// produce them for empty averages and ratios.
func finite(f float64) any {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil
	}
	return f
}

func binary(b bson.Binary) any {
	switch b.Subtype {
	case subtypeUUID, subtypeUUIDOld:
		if len(b.Data) == 16 {
			return fmt.Sprintf("%x-%x-%x-%x-%x", b.Data[0:4], b.Data[4:6], b.Data[6:8], b.Data[8:10], b.Data[10:16])
		}
	}
	return map[string]any{
		"$binary": map[string]any{
			"base64":  base64.StdEncoding.EncodeToString(b.Data),
			"subType": fmt.Sprintf("%02x", b.Subtype),
		},
	}
}

// Lookup returns the value at a dotted path in a decoded document, such as
// "globalLock.currentQueue". It reports false when the path does not exist.
func Lookup(doc map[string]any, path string) (any, bool) {
	var cur any = doc
	for len(path) > 0 {
		key := path
		if i := strings.IndexByte(path, '.'); i >= 0 {
			key, path = path[:i], path[i+1:]
		} else {
			path = ""
		}
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		if cur, ok = m[key]; !ok {
			return nil, false
		}
	}
	return cur, true
}

// The typed getters read optional fields from a decoded document without a
// type assertion at every use. A missing or mistyped field yields the zero
// value.

// Str returns a string field.
func Str(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}

// Bool returns a boolean field.
func Bool(m map[string]any, key string) bool {
	b, _ := m[key].(bool)
	return b
}

// Int returns an integer field. A whole float is accepted too, because
// statistics such as counts can arrive as doubles.
func Int(m map[string]any, key string) int64 {
	switch n := m[key].(type) {
	case int32:
		return int64(n)
	case int64:
		return n
	case uint64:
		return int64(n)
	case float64:
		return int64(n)
	}
	return 0
}

// Float returns a floating-point field.
func Float(m map[string]any, key string) float64 {
	switch n := m[key].(type) {
	case int32:
		return float64(n)
	case int64:
		return float64(n)
	case float64:
		return n
	}
	return 0
}

// Sub returns a nested document field, or nil.
func Sub(m map[string]any, key string) map[string]any {
	d, _ := m[key].(map[string]any)
	return d
}

// Arr returns an array field, or nil.
func Arr(m map[string]any, key string) []any {
	a, _ := m[key].([]any)
	return a
}

// Canon renders a value as compact JSON text, used when a document is
// embedded in an envelope as a string.
func Canon(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("encoding %T as JSON: %w", v, err)
	}
	return string(b), nil
}
