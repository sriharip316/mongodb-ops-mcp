package tools

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// listedTools returns the catalog as a client sees it, with each input
// schema decoded to plain JSON values.
func listedTools(t *testing.T) (tools []*mcp.Tool, schemas []map[string]any) {
	t.Helper()
	list, err := newHarness(t).session.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	for _, tool := range list.Tools {
		raw, err := json.Marshal(tool.InputSchema)
		if err != nil {
			t.Fatal(err)
		}
		var schema map[string]any
		if err := json.Unmarshal(raw, &schema); err != nil {
			t.Fatal(err)
		}
		tools = append(tools, tool)
		schemas = append(schemas, schema)
	}
	return tools, schemas
}

func TestRegisterListsTheCatalog(t *testing.T) {
	tools, _ := listedTools(t)
	var names []string
	for _, tool := range tools {
		names = append(names, tool.Name)
	}
	// The SDK lists tools by name.
	slices.Sort(names)
	if !slices.Equal(names, sortedCatalog) {
		t.Errorf("tools = %v, want %v", names, sortedCatalog)
	}
	for _, tool := range tools {
		if tool.Description == "" || tool.Title == "" {
			t.Errorf("%s: title and description are required, got %q / %q", tool.Name, tool.Title, tool.Description)
		}
		a := tool.Annotations
		if a == nil || !a.ReadOnlyHint || a.DestructiveHint == nil || *a.DestructiveHint || !a.IdempotentHint {
			t.Errorf("%s: annotations must mark the tool read-only and idempotent: %+v", tool.Name, a)
		}
		if tool.OutputSchema == nil {
			t.Errorf("%s: the envelope is the output schema", tool.Name)
		}
	}
}

// TestInputSchemas is the schema half of SPEC.md §5: every input is closed,
// server_name is the only field every tool demands, and no property is
// typed so loosely that the SDK would accept an absent value as null.
func TestInputSchemas(t *testing.T) {
	tools, schemas := listedTools(t)
	for i, tool := range tools {
		t.Run(tool.Name, func(t *testing.T) {
			schema := schemas[i]
			props, _ := schema["properties"].(map[string]any)
			if schema["additionalProperties"] != false {
				t.Errorf("additionalProperties = %v, want false", schema["additionalProperties"])
			}
			if got := schema["type"]; got != "object" {
				t.Errorf("type = %v, want object", got)
			}
			server := props["server_name"].(map[string]any)
			if server["type"] != "string" || server["minLength"] != 1.0 {
				t.Errorf("server_name = %v", server)
			}
			alert := props["alert_id"].(map[string]any)
			if alert["type"] != "string" || alert["maxLength"] != 128.0 {
				t.Errorf("alert_id = %v", alert)
			}
			for name, p := range props {
				m := p.(map[string]any)
				if m["description"] == nil || m["description"] == "" {
					t.Errorf("%s: every property is described for the agent", name)
				}
				var types []any
				switch v := m["type"].(type) {
				case string:
					types = []any{v}
				case []any:
					types = v
				default:
					t.Errorf("%s: property has no type: %v", name, m)
					continue
				}
				// null means "absent" to the Go decoder. Only hint, which
				// may be a name or a document, keeps a two-way type.
				if name != "hint" && (len(types) != 1 || types[0] == "null") {
					t.Errorf("%s: types = %v, want exactly one non-null type", name, types)
				}
			}
		})
	}
}

// TestRequiredFields pins which inputs each tool demands beyond the node.
func TestRequiredFields(t *testing.T) {
	tools, schemas := listedTools(t)
	want := map[string][]string{
		ToolResolveServerTopology:  {},
		ToolGetServerStatus:        {},
		ToolGetServerLogs:          {},
		ToolGetReplsetStatus:       {},
		ToolGetReplsetConfig:       {},
		ToolGetShardingOverview:    {},
		ToolGetCollectionChunkDist: {"namespace"},
		ToolListDatabases:          {},
		ToolListCollections:        {"db_name"},
		ToolGetDbStats:             {"db_name"},
		ToolGetCollStats:           {"collection_name", "db_name"},
		ToolGetIndexStats:          {"collection_name", "db_name"},
		ToolGetCurrentOp:           {},
		ToolExplainQuery:           {"collection_name", "db_name", "operation_type"},
	}
	for i, tool := range tools {
		var required []string
		for _, r := range schemas[i]["required"].([]any) {
			required = append(required, r.(string))
		}
		wantAll := append([]string{"server_name"}, want[tool.Name]...)
		slices.Sort(required)
		slices.Sort(wantAll)
		if !slices.Equal(required, wantAll) {
			t.Errorf("%s: required = %v, want %v", tool.Name, required, wantAll)
		}
	}
}

// TestLimitsFollowTheConfiguration checks that a ceiling set at startup is
// the ceiling the input schema advertises: a parameter can only move a
// limit below it.
func TestLimitsFollowTheConfiguration(t *testing.T) {
	d := specDeps()
	d.MaxLogTailLines, d.MaxCurrentOpLimit, d.MaxChunkRanges = 20, 10, 5
	d.ExplainMaxTimeMS = 900
	withDeps(t, d)

	tools, schemas := listedTools(t)
	maximum := func(tool, field string) float64 {
		t.Helper()
		for i, x := range tools {
			if x.Name == tool {
				prop := schemas[i]["properties"].(map[string]any)[field].(map[string]any)
				got, _ := prop["maximum"].(float64)
				return got
			}
		}
		t.Fatalf("%s is not registered", tool)
		return 0
	}
	for tool, field := range map[string]string{
		ToolGetServerLogs:          "tail_lines",
		ToolGetCurrentOp:           "limit",
		ToolGetCollectionChunkDist: "max_ranges",
		ToolExplainQuery:           "max_time_ms",
	} {
		want := map[string]float64{
			ToolGetServerLogs: 20, ToolGetCurrentOp: 10, ToolGetCollectionChunkDist: 5, ToolExplainQuery: 900,
		}[tool]
		if got := maximum(tool, field); got != want {
			t.Errorf("%s.%s maximum = %v, want %v", tool, field, got, want)
		}
	}
}

// TestPatternBoundsAreAdvertised: the cap on a caller-supplied regular
// expression is part of the schema an agent reads, so a too-long pattern is
// refused before a tool runs.
func TestPatternBoundsAreAdvertised(t *testing.T) {
	tools, schemas := listedTools(t)
	want := map[string]string{
		ToolGetServerLogs:   "filter_pattern",
		ToolListDatabases:   "name_pattern",
		ToolListCollections: "name_pattern",
	}
	for i, tool := range tools {
		field, ok := want[tool.Name]
		if !ok {
			continue
		}
		prop := schemas[i]["properties"].(map[string]any)[field].(map[string]any)
		if prop["maxLength"] != float64(maxPatternLen) {
			t.Errorf("%s.%s maxLength = %v, want %d", tool.Name, field, prop["maxLength"], maxPatternLen)
		}
	}
}

// TestEnvelopeIsTheOutputSchema: the SDK validates what a handler returns
// against the output schema, so it can hold nothing but the envelope.
func TestEnvelopeIsTheOutputSchema(t *testing.T) {
	tools, _ := listedTools(t)
	want := []string{"data", "error", "meta", "status", "warnings"}
	for _, tool := range tools {
		raw, err := json.Marshal(tool.OutputSchema)
		if err != nil {
			t.Fatal(err)
		}
		var schema map[string]any
		if err := json.Unmarshal(raw, &schema); err != nil {
			t.Fatal(err)
		}
		props, _ := schema["properties"].(map[string]any)
		var got []string
		for name := range props {
			got = append(got, name)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("%s: output properties = %v, want %v", tool.Name, got, want)
		}
		if schema["additionalProperties"] != false {
			t.Errorf("%s: output schema must be closed", tool.Name)
		}
	}
}

// sortedCatalog is the catalog in the order tools are listed.
var sortedCatalog = func() []string {
	s := slices.Clone(catalog)
	slices.Sort(s)
	return s
}()
