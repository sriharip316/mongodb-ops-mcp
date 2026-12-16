package envelope

import (
	"errors"
	"fmt"
	"unicode/utf8"
)

// Code is one of the standard error codes from SPEC.md §6.2.
type Code string

const (
	InvalidArgument    Code = "INVALID_ARGUMENT"
	ServerNotFound     Code = "SERVER_NOT_FOUND"
	ToolNotApplicable  Code = "TOOL_NOT_APPLICABLE"
	CmdbUnavailable    Code = "CMDB_UNAVAILABLE"
	CmdbDataError      Code = "CMDB_DATA_ERROR"
	ConnectionTimeout  Code = "CONNECTION_TIMEOUT"
	AuthFailed         Code = "AUTH_FAILED"
	AuthForbidden      Code = "AUTH_FORBIDDEN"
	CommandTimeout     Code = "COMMAND_TIMEOUT"
	GuardrailBlocked   Code = "GUARDRAIL_BLOCKED"
	ServerBusy         Code = "SERVER_BUSY"
	UnsupportedVersion Code = "UNSUPPORTED_VERSION"
	MongodbError       Code = "MONGODB_ERROR"
	InternalError      Code = "INTERNAL_ERROR"
)

// maxDetail bounds error.detail: driver messages can echo whole command
// documents, and the envelope must stay small.
const maxDetail = 512

// Error is a tool failure that carries a standard code. Handlers return it
// wrapped in an envelope rather than as an MCP protocol error, so the agent
// keeps the structured error.code.
type Error struct {
	Code    Code
	Message string
	// Detail is the best-effort cause, such as a driver message. It is
	// bounded in length and never holds credentials.
	Detail string
	Cause  error
}

// New returns an Error with the given code and message.
func Err(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Wrap is like New but records cause for errors.Is and errors.As, and copies a
// bounded form of its text into the detail.
func Wrap(err error, code Code, format string, args ...any) *Error {
	e := Err(code, format, args...)
	if err != nil {
		e.Cause = err
		e.Detail = bound(err.Error(), maxDetail)
	}
	return e
}

func (e *Error) Error() string {
	if e == nil {
		// A nil *Error handed over as an error; it must not crash a log line.
		return "<nil error>"
	}
	return string(e.Code) + ": " + e.Message
}

// Unwrap is nil-safe for the same reason as Error: errors.Is and errors.As
// call it on whatever they are given.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// WithDetail returns a copy of e that carries the given detail text.
func (e *Error) WithDetail(format string, args ...any) *Error {
	c := *e
	c.Detail = bound(fmt.Sprintf(format, args...), maxDetail)
	return &c
}

// As converts any error into an *Error. Errors that are not already one are
// reported as INTERNAL_ERROR, because the server only hands typed errors to
// the parts that expect them.
func As(err error) *Error {
	if err == nil {
		return nil
	}
	if e, ok := errors.AsType[*Error](err); ok {
		if e == nil {
			// A nil *Error handed over as an error: a fault in the server,
			// and never an empty success.
			return Err(InternalError, "a nil error reached the envelope where a failure was meant")
		}
		return e
	}
	return Wrap(err, InternalError, "unexpected fault inside mongodb-ops-mcp")
}

// IsCode reports whether err is an Error with the given code.
func IsCode(err error, code Code) bool {
	var e *Error
	return errors.As(err, &e) && e != nil && e.Code == code
}

// Retryable reports whether an unchanged retry can succeed for the code. It
// follows the "Agent Action" column of SPEC.md §6.2: only an unavailable CMDB,
// a busy server and an unreachable node are worth retrying as-is.
func Retryable(code Code) bool {
	switch code {
	case CmdbUnavailable, ServerBusy, ConnectionTimeout:
		return true
	default:
		return false
	}
}

// StatusFor maps a code to the envelope status: only a policy refusal is
// "blocked", every other failure is an "error".
func StatusFor(code Code) Status {
	if code == GuardrailBlocked {
		return StatusBlocked
	}
	return StatusError
}

func bound(s string, max int) string {
	if len(s) <= max {
		return s
	}
	// Cut on a rune boundary so the text stays valid UTF-8.
	cut := max - len("...")
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "..."
}
