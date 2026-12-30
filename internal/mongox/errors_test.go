package mongox

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

func TestMapErrorFollowsTheSpecTable(t *testing.T) {
	// The shapes recorded from the driver in the spec-verification lab
	// (out/goprobe-errors-7.0.jsonl).
	refused := topology.ServerSelectionError{Wrapped: context.DeadlineExceeded}
	dnsFailure := topology.ServerSelectionError{Wrapped: context.DeadlineExceeded}
	unauthorized := mongo.CommandError{Code: 13, Name: "Unauthorized", Message: "not authorized on labdb to execute command { find: \"c\" }"}
	duplicateMaxTime := mongo.CommandError{Code: 9, Name: "FailedToParse", Message: "Parsed command object contains duplicate top level key: maxTimeMS"}
	commandNotFound := mongo.CommandError{Code: 59, Name: "CommandNotFound", Message: "no such command: 'maxTimeMS'"}
	deadlineWhileRunning := mongo.CommandError{
		Labels:  []string{"NetworkError"},
		Message: "connection(127.0.0.1:37017) incomplete read of message header: context deadline exceeded",
		Wrapped: context.DeadlineExceeded,
	}
	throughMongos := mongo.CommandError{Code: 0, Message: "replSetGetStatus is not supported through mongos"}
	// Recorded from the driver against a live 7.0 node, through a proxy that
	// cut the connection: a connection that failed or dropped comes back as
	// a command error with no code, labelled NetworkError and wrapping
	// topology.ConnectionError.
	refusedAtCheckout := mongo.CommandError{Labels: []string{"NetworkError"}, Wrapped: topology.ConnectionError{
		Wrapped: errors.New("failed to connect to 127.0.0.1:37017: dial tcp 127.0.0.1:37017: connect: connection refused"),
	}}
	droppedMidCommand := mongo.CommandError{Labels: []string{"NetworkError"}, Wrapped: topology.ConnectionError{ConnectionID: "127.0.0.1:37017", Wrapped: io.EOF}}

	tests := []struct {
		name          string
		err           error
		wantCode      envelope.Code
		wantMsg       string
		wantDetail    string
		wantRetryable bool
	}{
		{"refused connection", refused, envelope.ConnectionTimeout, "unreachable within 3000 ms", "context deadline exceeded", true},
		{"DNS failure", dnsFailure, envelope.ConnectionTimeout, "unreachable within 3000 ms", "", true},
		{"wrapped selection error", errors.Join(errors.New("outer"), refused), envelope.ConnectionTimeout, "", "", true},
		{"wrong password in a handshake error", topology.ConnectionError{Wrapped: mongo.CommandError{Code: 18, Name: "AuthenticationFailed", Message: "Authentication failed."}}, envelope.AuthFailed, "credentials are wrong or were rotated", "Authentication failed", false},
		{"unregistered X.509 user in a handshake error", topology.ConnectionError{Wrapped: mongo.CommandError{Code: 11, Name: "UserNotFound", Message: `Could not find user "CN=other" for db "$external"`}}, envelope.AuthFailed, "credentials are wrong or were rotated", "UserNotFound", false},
		{"wrong password as a command error", mongo.CommandError{Code: 18, Name: "AuthenticationFailed", Message: "Authentication failed."}, envelope.AuthFailed, "", "", false},
		{"unauthorized", unauthorized, envelope.AuthForbidden, "lacks the privilege", "not authorized on labdb", false},
		{"MaxTimeMSExpired", mongo.CommandError{Code: 50, Name: "MaxTimeMSExpired", Message: "operation exceeded time limit"}, envelope.CommandTimeout, "MaxTimeMSExpired: operation exceeded time limit", "", false},
		{"deadline while the command ran", deadlineWhileRunning, envelope.CommandTimeout, "", "context deadline exceeded", false},
		{"bare context deadline", context.DeadlineExceeded, envelope.CommandTimeout, "", "", false},
		{"selection error wrapping a deadline is unreachable, not a timeout", refused, envelope.ConnectionTimeout, "", "", true},
		{"duplicate maxTimeMS", duplicateMaxTime, envelope.InvalidArgument, "server rejected the command", "duplicate top level key", false},
		{"command name in the wrong place", commandNotFound, envelope.InvalidArgument, "server rejected the command", "no such command", false},
		{"not supported through mongos", throughMongos, envelope.ToolNotApplicable, "not supported through mongos", "", false},
		{"other command error", mongo.CommandError{Code: 26, Name: "NamespaceNotFound", Message: "ns does not exist"}, envelope.MongodbError, "(code 26, NamespaceNotFound)", "ns does not exist", false},
		{"canceled by the caller", context.Canceled, envelope.MongodbError, "request was canceled", "", false},
		{"canceled selection error", topology.ServerSelectionError{Wrapped: context.Canceled}, envelope.MongodbError, "request was canceled", "", false},
		{"client disconnected", mongo.ErrClientDisconnected, envelope.MongodbError, "disconnected because its CMDB record or credentials changed", "", false},
		{"connection refused at checkout", refusedAtCheckout, envelope.ConnectionTimeout, "failed before the server answered", "connection refused", true},
		{"connection dropped mid-command", droppedMidCommand, envelope.ConnectionTimeout, "failed before the server answered", "closed unexpectedly", true},
		{"unknown error", errors.New("boom"), envelope.InternalError, "unexpected fault", "boom", false},
	}
	for _, tc := range tests {
		got := MapError(tc.err)
		if got == nil {
			t.Errorf("%s: MapError returned nil", tc.name)
			continue
		}
		if got.Code != tc.wantCode {
			t.Errorf("%s: Code = %s, want %s", tc.name, got.Code, tc.wantCode)
		}
		if !strings.Contains(got.Message, tc.wantMsg) {
			t.Errorf("%s: Message = %q, want it to contain %q", tc.name, got.Message, tc.wantMsg)
		}
		if tc.wantDetail != "" && !strings.Contains(got.Detail, tc.wantDetail) {
			t.Errorf("%s: Detail = %q, want it to contain %q", tc.name, got.Detail, tc.wantDetail)
		}
		if envelope.Retryable(got.Code) != tc.wantRetryable {
			t.Errorf("%s: Retryable = %v, want %v", tc.name, envelope.Retryable(got.Code), tc.wantRetryable)
		}
	}
}

// The driver returns struct error values, which errors.Is cannot compare.
// They must still be reachable with errors.As through the wrapped error.
func TestMapErrorKeepsTheDriverErrorReachable(t *testing.T) {
	got := MapError(topology.ServerSelectionError{Wrapped: context.DeadlineExceeded})
	if _, ok := errors.AsType[topology.ServerSelectionError](got); !ok {
		t.Error("the topology error is no longer reachable with errors.As")
	}
	if !errors.Is(got, context.DeadlineExceeded) {
		t.Error("the wrapped deadline is no longer reachable with errors.Is")
	}

	got = MapError(mongo.CommandError{Code: 13, Message: "no"})
	var ce mongo.CommandError
	if !errors.As(got, &ce) || ce.Code != 13 {
		t.Error("the command error is no longer reachable with errors.As")
	}
}

func TestMapErrorChecksCredentialsBeforeReachability(t *testing.T) {
	// A handshake failure can surface wrapped in a selection error once the
	// selection timeout passes; it is still an authentication problem.
	err := topology.ServerSelectionError{Wrapped: topology.ConnectionError{Wrapped: mongo.CommandError{Code: 18}}}
	if got := MapError(err); got.Code != envelope.AuthFailed {
		t.Errorf("Code = %s, want AUTH_FAILED: credentials outrank reachability", got.Code)
	}
}

func TestMapErrorPassesTypedErrorsThrough(t *testing.T) {
	typed := envelope.Err(envelope.UnsupportedVersion, "too old")
	for _, err := range []error{typed, errors.Join(errors.New("wrap"), typed)} {
		if got := MapError(err); got != typed {
			t.Errorf("MapError(%v) = %p, want the original error %p", err, got, typed)
		}
	}
	if got := MapError(nil); got != nil {
		t.Errorf("MapError(nil) = %v, want nil", got)
	}
}

func TestMapErrorCoversEveryParseCode(t *testing.T) {
	for _, code := range []int32{2, 9, 14, 59, 73, 40324, 40415, 40602} {
		err := mongo.CommandError{Code: code, Message: "bad"}
		if got := MapError(err); got.Code != envelope.InvalidArgument {
			t.Errorf("code %d: mapped to %s, want INVALID_ARGUMENT", code, got.Code)
		}
	}
	for _, code := range []int32{1, 26, 59 + 1, 100, 211} {
		err := mongo.CommandError{Code: code, Message: "other"}
		if got := MapError(err); got.Code != envelope.MongodbError {
			t.Errorf("code %d: mapped to %s, want MONGODB_ERROR", code, got.Code)
		}
	}
}

func TestInChainWalksJoinedErrors(t *testing.T) {
	leaf := errors.New("leaf")
	joined := errors.Join(errors.New("a"), errors.Join(errors.New("b"), leaf))
	if !inChain(joined, func(e error) bool { return e == leaf }) {
		t.Error("inChain did not reach a leaf nested in two joined errors")
	}
	if inChain(errors.Join(errors.New("a"), errors.New("b")), func(e error) bool { return e == leaf }) {
		t.Error("inChain matched a leaf that is not in the tree")
	}
	if inChain(nil, func(error) bool { return true }) {
		t.Error("inChain(nil) must be false")
	}
}
