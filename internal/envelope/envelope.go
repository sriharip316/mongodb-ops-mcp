// Package envelope defines the JSON envelope every tool returns, the standard
// error codes agents branch on, and the payload cap that keeps responses
// context-window safe.
package envelope

import "time"

// Status is the top-level outcome of a tool call.
type Status string

const (
	// StatusOK means the command ran and data holds the result.
	StatusOK Status = "ok"
	// StatusError means the call failed; error holds the details.
	StatusError Status = "error"
	// StatusBlocked means server policy refused the call; error says why.
	StatusBlocked Status = "blocked"
)

// Meta describes one invocation: who was asked, which node answered, how long
// it took. It is never truncated.
type Meta struct {
	InvocationID string `json:"invocation_id"`
	ToolName     string `json:"tool_name"`
	// ServerName echoes the request; the fields below it come from the CMDB
	// and are omitted when the server could not be resolved.
	ServerName     string `json:"server_name"`
	FQDN           string `json:"fqdn,omitempty"`
	Port           int    `json:"port,omitempty"`
	NodeType       string `json:"node_type,omitempty"`
	DeploymentName string `json:"deployment_name,omitempty"`
	// ResolvedRole is the live role of the node the command ran against. It is
	// MONGOS when routed through mongos_uri, the hello role for node-scoped
	// tools, and null for deployment-scoped tools on a replica set or
	// standalone, so it is always present.
	ResolvedRole *string  `json:"resolved_role"`
	EnvTier      string   `json:"env_tier,omitempty"`
	ExecutedAt   string   `json:"executed_at"`
	DurationMS   int64    `json:"duration_ms"`
	Truncated    bool     `json:"truncated"`
	Omitted      []string `json:"omitted,omitempty"`
}

// ErrorBody carries the details of a failed call.
type ErrorBody struct {
	Code      Code   `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
	// Detail is the best-effort cause, such as a driver message. It is
	// bounded in length and never holds credentials.
	Detail string `json:"detail,omitempty"`
}

// Envelope is a tool's structuredContent. On failure data is omitted and
// error carries the details.
type Envelope struct {
	Status   Status         `json:"status"`
	Meta     Meta           `json:"meta"`
	Data     map[string]any `json:"data,omitempty"`
	Error    *ErrorBody     `json:"error,omitempty"`
	Warnings []string       `json:"warnings"`
}

// New builds an envelope for a tool call that has not resolved a server yet.
func New(invocationID, toolName, serverName string, now time.Time) *Envelope {
	return &Envelope{
		Status: StatusOK,
		Meta: Meta{
			InvocationID: invocationID,
			ToolName:     toolName,
			ServerName:   serverName,
			ResolvedRole: nil,
			ExecutedAt:   now.UTC().Format(time.RFC3339),
		},
		Warnings: []string{},
	}
}

// OK marks the envelope successful and attaches data and warnings.
func (e *Envelope) OK(data map[string]any, warnings []string) {
	e.Status = StatusOK
	e.Error = nil
	e.Data = data
	if len(warnings) > 0 {
		e.Warnings = append(e.Warnings, warnings...)
	}
}

// Fail marks the envelope failed. The status is blocked for GUARDRAIL_BLOCKED
// and error for every other code.
func (e *Envelope) Fail(err *Error) {
	if err == nil {
		return
	}
	e.Status = StatusFor(err.Code)
	e.Data = nil
	e.Error = &ErrorBody{
		Code:      err.Code,
		Message:   err.Message,
		Retryable: Retryable(err.Code),
		Detail:    err.Detail,
	}
}
