// Package cmdb_test checks that the SQL shipped under deploy/cmdb is exactly
// the SQL SPEC.md defines, in the order the spec says to apply it.
package cmdb_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/sriharip316/mongodb-ops-mcp/internal/spectest"
)

// The spec's fenced sql blocks in document order: §2.1 schema, §2.2 lookup
// query, §4.1 account and grants, §6.3 audit table.
const (
	blockSchema = iota
	blockLookup
	blockGrants
	blockAudit
)

func TestSQLFilesMatchTheSpecVerbatim(t *testing.T) {
	blocks := spectest.SQLBlocks(t)
	files := map[int]string{
		blockSchema: "01-schema.sql",
		blockAudit:  "02-audit.sql",
		blockGrants: "03-grants.sql",
	}
	for block, name := range files {
		got, err := os.ReadFile(filepath.Join("..", "..", "deploy", "cmdb", name))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if spectest.Normalize(string(got)) != spectest.Normalize(blocks[block]) {
			t.Errorf("%s differs from SPEC.md sql block %d; re-extract it rather than editing by hand",
				name, block+1)
		}
	}
}

func TestFileNameOrderIsTheApplyOrder(t *testing.T) {
	// §2.1 says: schema, then the audit table, then the account and grants.
	// The grants name the audit table, so they must come last.
	entries, err := os.ReadDir(filepath.Join("..", "..", "deploy", "cmdb"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".sql" {
			names = append(names, e.Name())
		}
	}
	want := []string{"01-schema.sql", "02-audit.sql", "03-grants.sql"}
	if len(names) != len(want) {
		t.Fatalf("deploy/cmdb holds %v, want exactly %v", names, want)
	}
	for i, name := range want {
		if names[i] != name {
			t.Errorf("deploy/cmdb[%d] = %s, want %s", i, names[i], name)
		}
	}
}
