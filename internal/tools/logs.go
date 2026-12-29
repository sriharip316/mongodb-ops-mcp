package tools

import (
	"encoding/json"
	"regexp"
	"slices"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sriharip316/mongodb-ops-mcp/internal/audit"
	"github.com/sriharip316/mongodb-ops-mcp/internal/bsonjson"
	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// The in-memory logs get_server_logs can read.
const (
	logGlobal          = "global"
	logStartupWarnings = "startupWarnings"
)

// slowQueryLogID is the id of a slow-query entry. Its attr carries the
// statement that ran, literal values included.
const slowQueryLogID = 51803

// Default input values of get_server_logs (SPEC.md §5.1).
const (
	defaultLogTail  = 50
	defaultSeverity = "W"
)

type logsInput struct {
	base
	LogName       string `json:"log_name,omitempty" jsonschema:"In-memory log to read: global, or startupWarnings (which exists only when startup produced warnings). Default: global."`
	TailLines     int    `json:"tail_lines,omitempty" jsonschema:"How many of the newest matching lines to return. Default: 50."`
	MinSeverity   string `json:"min_severity,omitempty" jsonschema:"Lowest severity to return: F, E, W or I. 90-98% of the buffer is severity I. Default: W."`
	FilterPattern string `json:"filter_pattern,omitempty" jsonschema:"Optional Go regular expression (RE2), matched case-insensitively against msg and c, such as \"connection accepted\". Applied before the tail is taken."`

	// pattern is FilterPattern compiled by logChecks.
	pattern *regexp.Regexp
}

func addGetServerLogs(s *mcp.Server, d *Deps) error {
	return add(s, d, toolSpec{
		name:        ToolGetServerLogs,
		title:       "Get server logs",
		description: "Reads recent lines of the in-memory log of the exact node named by server_name (getLog): newest first, filtered by severity and an optional regular expression. Slow-query entries omit the statement text. Read-only. Not served by arbiters.",
		nodeScoped:  true,
		constrain: func(s *jsonschema.Schema) {
			setEnum(s, "log_name", logGlobal, logStartupWarnings)
			setInt(s, "tail_lines", 1, int64(d.MaxLogTailLines))
			setEnum(s, "min_severity", "F", "E", "W", "I")
			setMaxLen(s, "filter_pattern", maxPatternLen)
		},
	}, logChecks, serverLogs)
}

// logChecks compiles the filter before anything is resolved: a pattern RE2
// rejects, or one longer than the cap, must not cost a MongoDB call.
func logChecks(in *logsInput, _ json.RawMessage) callSpec {
	return callSpec{check: func() error {
		if in.FilterPattern == "" {
			return nil
		}
		if err := boundPattern("filter_pattern", in.FilterPattern); err != nil {
			return err
		}
		re, err := regexp.Compile(`(?i)` + in.FilterPattern)
		if err != nil {
			return envelope.Err(envelope.InvalidArgument,
				"filter_pattern is not a valid regular expression: %v", err)
		}
		in.pattern = re
		return nil
	}}
}

// serverLogs runs getLog and filters the reply. The buffer holds up to 1024
// lines, so the node is asked once and everything else happens here.
func serverLogs(c *call, in *logsInput) error {
	logName := in.LogName
	if logName == "" {
		logName = logGlobal
	}
	doc, err := c.runDoc("admin", bson.D{{Key: "getLog", Value: logName}})
	if err != nil {
		if serverCode(err) != codeOperationFailed {
			return err
		}
		// The one log that can be absent: startupWarnings exists only when
		// startup produced warnings. An empty result, not a failure.
		c.warn("the node reports no log named %q: startupWarnings exists only when startup produced warnings", logName)
		c.data = map[string]any{"log_name": logName, "returned_lines": 0, "lines": []any{}}
		return nil
	}

	tail := in.TailLines
	if tail == 0 {
		tail = defaultLogTail
	}
	minSeverity, known := severityRank[in.MinSeverity]
	if !known {
		minSeverity = severityRank[defaultSeverity]
	}
	raw, _ := doc["log"].([]any)
	lines, matched, unparsable := shapeLogs(raw, logOptions{
		minSeverity: minSeverity,
		pattern:     in.pattern,
		tail:        min(tail, c.d.MaxLogTailLines),
		maxAttr:     c.d.MaxLogAttrChars,
	})
	c.data = map[string]any{
		"log_name":            logName,
		"total_lines_written": bsonjson.Int(doc, "totalLinesWritten"),
		"lines_in_buffer":     len(raw),
		"matched_lines":       matched,
		"returned_lines":      len(lines),
		"lines":               lines,
	}
	if matched > len(lines) {
		c.warn("showing the newest %d of %d matching lines", len(lines), matched)
	}
	if unparsable > 0 {
		c.warn("%d log lines could not be parsed and were skipped", unparsable)
	}
	return nil
}

// severityRank orders the severities a log line can carry, most severe
// first.
var severityRank = map[string]int{"F": 0, "E": 1, "W": 2, "I": 3, "D": 4}

// logOptions are the filters of one get_server_logs call.
type logOptions struct {
	minSeverity int
	pattern     *regexp.Regexp
	tail        int
	maxAttr     int
}

// shapeLogs filters the lines of a getLog reply, oldest first as the server
// sends them, and returns the newest tail of what passed, newest first.
//
// The filters run over the whole buffer before the tail is taken, so the
// tail is the newest matching lines rather than the tail of the buffer.
// Lines come back newest first so that a truncation of the response drops
// the oldest.
func shapeLogs(raw []any, o logOptions) (out []any, matched int, unparsable int) {
	var kept []any
	for _, item := range raw {
		text, _ := item.(string)
		decoded, err := bsonjson.DecodeOrdered([]byte(text))
		if err != nil {
			unparsable++
			continue
		}
		line, _ := decoded.(bson.D)
		if !logKeeps(line, o) {
			continue
		}
		matched++
		kept = append(kept, shapeLogLine(line, o.maxAttr))
	}
	if len(kept) > o.tail {
		kept = kept[len(kept)-o.tail:]
	}
	slices.Reverse(kept)
	return list(kept), matched, unparsable
}

// logKeeps reports whether a line passes the severity and pattern filters.
// The pattern is matched against msg and c.
func logKeeps(line bson.D, o logOptions) bool {
	rank, known := severityRank[lineText(line, "s")]
	if !known {
		// A severity this server does not know ranks with I.
		rank = severityRank["I"]
	}
	if rank > o.minSeverity {
		return false
	}
	if o.pattern == nil {
		return true
	}
	return o.pattern.MatchString(lineText(line, "msg")) || o.pattern.MatchString(lineText(line, "c"))
}

// shapeLogLine reduces one line to the fields the tool returns. attr is
// embedded as compact JSON text, cut to maxAttr characters: the attributes
// vary by message and many are too large to return whole.
func shapeLogLine(line bson.D, maxAttr int) map[string]any {
	out := map[string]any{}
	for _, key := range []string{"s", "c", "id", "ctx", "msg"} {
		if v, ok := bsonjson.Get(line, key); ok {
			out[key] = v
		}
	}
	if v, ok := bsonjson.Get(line, "t"); ok {
		out["t"] = logTime(v)
	}
	if v, ok := bsonjson.Get(line, "attr"); ok {
		attr, isDoc := v.(bson.D)
		if !isDoc {
			out["attr"] = v
			return out
		}
		if lineID(line) == slowQueryLogID {
			// The statement text carries the query's literal values.
			attr = withoutKeys(attr, "command", "originatingCommand")
		}
		if text, err := jsonText(attr); err == nil {
			out["attr"] = audit.Cut(text, maxAttr)
		}
	}
	return out
}

// logTime flattens the {"$date": "..."} object a log line carries its
// timestamp in.
func logTime(v any) any {
	if d, ok := v.(bson.D); ok {
		if date, ok := bsonjson.Get(d, "$date"); ok {
			return date
		}
	}
	return v
}

// lineText returns a string field of a line, or "".
func lineText(line bson.D, key string) string {
	v, _ := bsonjson.Get(line, key)
	s, _ := v.(string)
	return s
}

// lineID returns the numeric id of a line, or 0. The id is a number on 7.0
// and later; the string form is accepted for older lines in a buffer.
func lineID(line bson.D) int64 {
	v, _ := bsonjson.Get(line, "id")
	switch n := v.(type) {
	case int32:
		return int64(n)
	case int64:
		return n
	case string:
		var id int64
		for _, r := range n {
			if r < '0' || r > '9' {
				return 0
			}
			id = id*10 + int64(r-'0')
		}
		return id
	}
	return 0
}
