// Package spectest gives tests access to the SQL blocks of SPEC.md, so the
// schema files under deploy/cmdb and the resolver query can be checked
// against the document they must match.
package spectest

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var fenceOpen = regexp.MustCompile("^(\\s*)```sql\\s*$")
var fenceClose = regexp.MustCompile("^\\s*```\\s*$")

// SQLBlocks returns the fenced ```sql blocks of the repository's SPEC.md in
// document order, with the list indentation removed. The test is skipped when
// the file cannot be read, for example when the tests run outside a checkout.
func SQLBlocks(t testing.TB) []string {
	t.Helper()
	spec, err := os.ReadFile(filepath.Join(repoRoot(t), "SPEC.md"))
	if err != nil {
		t.Skipf("SPEC.md is not available: %v", err)
	}

	var blocks []string
	var cur []string // lines of the block being collected; nil when outside one
	indent := 0
	for line := range strings.SplitSeq(string(spec), "\n") {
		if m := fenceOpen.FindStringSubmatch(line); m != nil && cur == nil {
			cur, indent = []string{}, len(m[1])
			continue
		}
		if cur != nil && fenceClose.MatchString(line) {
			blocks = append(blocks, strings.Join(cur, "\n")+"\n")
			cur = nil
			continue
		}
		if cur != nil {
			cur = append(cur, dedent(line, indent))
		}
	}
	if len(blocks) == 0 {
		t.Fatal("SPEC.md holds no ```sql blocks")
	}
	return blocks
}

// Normalize collapses whitespace and drops a trailing statement terminator,
// so a block compares equal to the spec text after either side has been
// re-wrapped or re-indented.
func Normalize(s string) string {
	return strings.TrimSuffix(strings.Join(strings.Fields(s), " "), ";")
}

func dedent(line string, n int) string {
	if len(line) >= n && strings.TrimSpace(line[:n]) == "" {
		return line[n:]
	}
	return line
}

// repoRoot walks up from the working directory to the module root.
func repoRoot(t testing.TB) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found above the working directory")
		}
		dir = parent
	}
}
