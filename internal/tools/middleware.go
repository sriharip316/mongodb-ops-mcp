package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/sriharip316/mongodb-ops-mcp/internal/audit"
	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// methodCallTool is the JSON-RPC method every tool call arrives on.
const methodCallTool = "tools/call"

// maxCallerLen bounds the logged caller identity.
const maxCallerLen = 128

type invocationKey struct{}

// InvocationID returns the id the middleware gave this call, or a fresh one
// when the pipeline runs outside a tool call.
func InvocationID(ctx context.Context) string {
	if id, ok := ctx.Value(invocationKey{}).(string); ok && id != "" {
		return id
	}
	return newID()
}

// newID returns a UUIDv7: time-ordered, so audit rows sort by invocation.
func newID() string {
	id, err := uuid.NewV7()
	if err != nil {
		// Without a usable clock reading fall back to a random id:
		// uniqueness is what the audit trail needs.
		return uuid.NewString()
	}
	return id.String()
}

// Middleware wraps every tools/call. It owns the invocation id, turns an
// SDK rejection into a standard INVALID_ARGUMENT envelope, sets IsError from
// the envelope status, and records metrics, the log line and the audit row.
//
// Handlers never touch audit or metrics themselves, so a call the SDK
// rejects before any handler runs is still audited (SPEC.md §6.3).
func (d *Deps) Middleware() mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method != methodCallTool {
				return next(ctx, method, req)
			}
			ctr, ok := req.(*mcp.CallToolRequest)
			if !ok || ctr.Params == nil {
				return next(ctx, method, req)
			}

			id := newID()
			ctx = context.WithValue(ctx, invocationKey{}, id)
			started := time.Now()

			res, err := next(ctx, method, req)
			if err != nil {
				// A protocol error, such as an unknown tool: not a call to
				// one of our tools, so there is nothing to audit.
				return res, err
			}
			result, _ := res.(*mcp.CallToolResult)
			if result == nil {
				result = &mcp.CallToolResult{}
			}

			args := []byte(ctr.Params.Arguments)
			s := settle(result, ctr.Params.Name, id, started, jsonString(args, "server_name"))
			d.record(ctx, req, ctr.Params.Name, id, started, s, args, result)
			return result, nil
		}
	}
}

// summary is what the middleware reads back from the finished envelope.
type summary struct {
	Status envelope.Status `json:"status"`
	Meta   struct {
		ServerName     string `json:"server_name"`
		DeploymentName string `json:"deployment_name"`
	} `json:"meta"`
	Error *struct {
		Code envelope.Code `json:"code"`
	} `json:"error"`
}

func (s summary) code() envelope.Code {
	if s.Error != nil {
		return s.Error.Code
	}
	return ""
}

// settle makes sure the result carries a standard envelope. The SDK
// validates the arguments before the handler runs and answers a rejection
// with plain text; that becomes an INVALID_ARGUMENT envelope here.
func settle(result *mcp.CallToolResult, toolName, id string, started time.Time, serverName string) summary {
	if result.StructuredContent == nil {
		now := time.Now()
		env := envelope.New(id, toolName, serverName, now)
		env.Meta.DurationMS = now.Sub(started).Milliseconds()
		env.Fail(envelope.Err(envelope.InvalidArgument,
			"arguments were rejected before %s ran", toolName).WithDetail("%s", textOf(result.Content)))
		raw, _ := json.Marshal(env)
		result.StructuredContent = json.RawMessage(raw)
		result.Content = []mcp.Content{&mcp.TextContent{Text: string(raw)}}
	}

	var s summary
	if raw, ok := result.StructuredContent.(json.RawMessage); ok {
		_ = json.Unmarshal(raw, &s)
	}
	// Clients render failures as errors; the agent still gets error.code.
	result.IsError = s.Status != envelope.StatusOK
	return s
}

// record writes the audit row, the metric and the log line of one call.
// None of them carries tool parameters beyond the audit row, which by
// design holds the input exactly as validated.
func (d *Deps) record(ctx context.Context, req mcp.Request, toolName, id string, started time.Time, s summary, args []byte, result *mcp.CallToolResult) {
	dur := time.Since(started)
	size := 0
	if raw, ok := result.StructuredContent.(json.RawMessage); ok {
		size = len(raw)
	}
	code := s.code()
	status := s.Status
	if status != envelope.StatusOK && status != envelope.StatusBlocked {
		// Anything that is not a success or a policy refusal is an error,
		// including an envelope that could not be read back.
		status = envelope.StatusError
	}

	if d.Metrics != nil {
		d.Metrics.ObserveCall(toolName, string(code), dur, size)
	}

	// The gateway-asserted identity is read only behind a trusted gateway;
	// from anyone else it would be a spoofable claim.
	var caller string
	if d.TrustProxy {
		if extra := req.GetExtra(); extra != nil {
			caller = cutRunes(extra.Header.Get(d.CallerHeader), maxCallerLen)
		}
	}

	if d.Logger != nil {
		attrs := []any{
			"invocation_id", id,
			"tool_name", toolName,
			"status", string(status),
			"error_code", string(code),
			"duration_ms", dur.Milliseconds(),
			"response_bytes", size,
			"deployment_name", s.Meta.DeploymentName,
		}
		if caller != "" {
			attrs = append(attrs, "caller", caller)
		}
		switch {
		case status == envelope.StatusOK:
			d.Logger.InfoContext(ctx, "tool call", attrs...)
		case code == envelope.InternalError:
			d.Logger.ErrorContext(ctx, "tool call failed", attrs...)
		default:
			d.Logger.WarnContext(ctx, "tool call refused or failed", attrs...)
		}
	}

	if d.Audit != nil {
		d.Audit.Enqueue(audit.Record{
			InvocationID: id,
			ExecutedAt:   started,
			AlertID:      jsonString(args, "alert_id"),
			ServerName:   s.Meta.ServerName,
			ToolName:     toolName,
			// The tool input exactly as validated.
			ParamsJSON: compactJSON(args),
			Status:     string(status),
			ErrorCode:  string(code),
			DurationMS: dur.Milliseconds(),
		})
	}
}

// jsonString returns the string value of a top-level field of a JSON
// object, or "" when the field is absent or not a string.
func jsonString(data []byte, key string) string {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil {
		return ""
	}
	var s string
	_ = json.Unmarshal(obj[key], &s)
	return s
}

// compactJSON returns data as compact JSON, or "{}" when it is not JSON.
func compactJSON(data []byte) string {
	var buf bytes.Buffer
	if len(data) == 0 || json.Compact(&buf, data) != nil {
		return "{}"
	}
	return buf.String()
}

// textOf joins the text blocks of a result; it is how an SDK rejection
// explains itself.
func textOf(content []mcp.Content) string {
	var out string
	for _, c := range content {
		if t, ok := c.(*mcp.TextContent); ok {
			if out != "" {
				out += "\n"
			}
			out += t.Text
		}
	}
	return out
}

// cutRunes shortens a value to n characters.
func cutRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n])
}
