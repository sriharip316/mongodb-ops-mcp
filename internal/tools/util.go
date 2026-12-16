package tools

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/sriharip316/mongodb-ops-mcp/internal/bsonjson"
)

// docOf converts a BSON document into JSON-safe values.
func docOf(raw bson.Raw) (map[string]any, error) {
	return bsonjson.Doc(raw)
}

// list returns a non-nil []any, so a JSON response carries [] rather than null.
func list(items []any) []any {
	if items == nil {
		return []any{}
	}
	return items
}

// serverCode reports the MongoDB error code behind err, or 0.
func serverCode(err error) int32 {
	if ce, ok := errors.AsType[mongo.CommandError](err); ok {
		return ce.Code
	}
	return 0
}

// MongoDB error codes the tools branch on.
const (
	codeOperationFailed   = 96 // getLog: no such log
	codeNamespaceNotFound = 26 // $collStats: the namespace does not exist
)

// compactJSON renders v as compact JSON text. HTML escaping is off: log
// lines and explain replies are read as text, where \u003c is only noise.
func jsonText(v any) (string, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "", err
	}
	return strings.TrimRight(buf.String(), "\n"), nil
}

// cutBytes shortens text to at most max bytes without splitting a
// character. It returns text unchanged when it already fits.
func cutBytes(text string, max int) string {
	if len(text) <= max {
		return text
	}
	cut := max
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut]
}

// withoutKeys returns d without the named keys.
func withoutKeys(d bson.D, keys ...string) bson.D {
	out := make(bson.D, 0, len(d))
	for _, e := range d {
		if !contains(keys, e.Key) {
			out = append(out, e)
		}
	}
	return out
}

func contains(list []string, s string) bool {
	return slices.Contains(list, s)
}
