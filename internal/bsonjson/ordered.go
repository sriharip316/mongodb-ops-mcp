package bsonjson

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// maxDepth bounds nesting, so a hostile document cannot exhaust the stack in
// the decoder or in the validators that walk the result.
const maxDepth = 100

// ErrTooDeep reports a document nested deeper than maxDepth.
var ErrTooDeep = errors.New("document is nested too deeply")

// DecodeOrdered parses JSON while keeping the order of object keys: objects
// become bson.D and arrays bson.A. Key order is semantic in a sort
// specification and in an index hint, and a plain map would lose it.
//
// Whole numbers become int32, or int64 when they do not fit, the way the
// shell sends them; everything else stays a float64.
func DecodeOrdered(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	v, err := decodeOrdered(dec, 0)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected content after the JSON value")
	}
	return v, nil
}

func decodeOrdered(dec *json.Decoder, depth int) (any, error) {
	if depth > maxDepth {
		return nil, ErrTooDeep
	}
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch t := tok.(type) {
	case json.Delim:
		switch t {
		case '{':
			d := bson.D{}
			for dec.More() {
				keyTok, err := dec.Token()
				if err != nil {
					return nil, err
				}
				val, err := decodeOrdered(dec, depth+1)
				if err != nil {
					return nil, err
				}
				d = append(d, bson.E{Key: keyTok.(string), Value: val})
			}
			_, err = dec.Token() // the closing brace
			return d, err
		case '[':
			a := bson.A{}
			for dec.More() {
				val, err := decodeOrdered(dec, depth+1)
				if err != nil {
					return nil, err
				}
				a = append(a, val)
			}
			_, err = dec.Token() // the closing bracket
			return a, err
		}
		return nil, fmt.Errorf("unexpected delimiter %v", t)
	case json.Number:
		return number(t)
	case string, bool, nil:
		return t, nil
	}
	return nil, fmt.Errorf("unexpected token %v", tok)
}

// number types a JSON number the way a JavaScript client would send it:
// every integral value becomes an int32, or an int64 when it does not fit,
// whatever its notation (5, 1e3, 2.0); only true fractions stay doubles.
func number(n json.Number) (any, error) {
	i, err := n.Int64()
	if err != nil {
		f, ferr := n.Float64()
		if ferr != nil {
			return nil, fmt.Errorf("number %s cannot be represented", n)
		}
		if f != math.Trunc(f) || math.Abs(f) >= 1<<53 {
			return f, nil
		}
		i = int64(f)
	}
	if i >= math.MinInt32 && i <= math.MaxInt32 {
		return int32(i), nil
	}
	return i, nil
}

// Get returns the value stored under key in a document of either
// representation, following the first match.
func Get(v any, key string) (any, bool) {
	switch x := v.(type) {
	case bson.D:
		for _, e := range x {
			if e.Key == key {
				return e.Value, true
			}
		}
	case bson.M:
		val, ok := x[key]
		return val, ok
	case map[string]any:
		val, ok := x[key]
		return val, ok
	}
	return nil, false
}

// Size reports the length in bytes of a value's JSON form; it is the
// measure the pipeline size limit uses.
func Size(v any) (int, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return 0, fmt.Errorf("encoding %T as JSON: %w", v, err)
	}
	return len(b), nil
}
