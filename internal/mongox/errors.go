package mongox

import (
	"context"
	"errors"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// Server error codes the mapping below branches on.
const (
	codeUserNotFound         = 11
	codeAuthenticationFailed = 18
	codeUnauthorized         = 13
)

// parseCodes are the server error codes that mean the command document was
// malformed or an argument was out of range (SPEC.md §6.2).
var parseCodes = map[int32]bool{2: true, 9: true, 14: true, 59: true, 73: true, 40324: true, 40415: true, 40602: true}

// notSupportedThroughMongos is the text the server uses when a command is
// sent to a mongos that cannot serve it. It arrives with code 0.
const notSupportedThroughMongos = "not supported through mongos"

// MapError converts a driver error into the standard code of SPEC.md §6.2.
// Errors that already carry a code pass through unchanged.
//
// The order of the checks is part of the contract:
//   - Credentials come before reachability. A wrong password fails during
//     the connection handshake, and the driver reports that wrapped in a
//     connection or selection error.
//   - An unreachable node comes before the deadline. Refused connections,
//     DNS failures and unroutable addresses all return topology.ServerSelectionError,
//     which also satisfies errors.Is(err, context.DeadlineExceeded); checked
//     the other way round, a crashed node would be reported as a timeout.
//   - A connection that failed or dropped comes after the deadline: a
//     command that ran out of time waiting on the socket carries the same
//     NetworkError label, and that is a timeout.
func MapError(err error) *envelope.Error {
	if err == nil {
		return nil
	}
	if typed, ok := errors.AsType[*envelope.Error](err); ok {
		return typed
	}

	// The caller went away (its HTTP request was canceled). The target is
	// not at fault, and there is nothing to diagnose.
	if errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return envelope.Wrap(err, envelope.MongodbError, "request was canceled before the command completed")
	}
	if hasCode(err, codeAuthenticationFailed) || (hasCode(err, codeUserNotFound) && isHandshakeError(err)) {
		return envelope.Wrap(err, envelope.AuthFailed,
			"authentication failed: the service account's credentials are wrong or were rotated")
	}
	if hasCode(err, codeUnauthorized) {
		return envelope.Wrap(err, envelope.AuthForbidden, "service account lacks the privilege for this command")
	}
	if _, ok := errors.AsType[topology.ServerSelectionError](err); ok {
		return envelope.Wrap(err, envelope.ConnectionTimeout,
			"target MongoDB unreachable within %d ms", ServerSelectionTimeout.Milliseconds())
	}

	var ce mongo.CommandError
	if errors.As(err, &ce) {
		switch {
		case ce.IsMaxTimeMSExpiredError():
			return envelope.Wrap(err, envelope.CommandTimeout, "MaxTimeMSExpired: operation exceeded time limit")
		case parseCodes[ce.Code]:
			return envelope.Wrap(err, envelope.InvalidArgument, "server rejected the command: %s", ce.Message)
		case ce.Code == 0 && strings.Contains(ce.Message, notSupportedThroughMongos):
			return envelope.Wrap(err, envelope.ToolNotApplicable, "%s", ce.Message)
		}
	}
	if errors.Is(err, context.DeadlineExceeded) || mongo.IsTimeout(err) {
		return envelope.Wrap(err, envelope.CommandTimeout, "operation exceeded its deadline before the server answered")
	}
	if errors.Is(err, mongo.ErrClientDisconnected) {
		return envelope.Wrap(err, envelope.MongodbError,
			"client was disconnected because its CMDB record or credentials changed; retry")
	}
	if mongo.IsNetworkError(err) {
		return envelope.Wrap(err, envelope.ConnectionTimeout, "connection to the target MongoDB failed before the server answered")
	}
	if errors.As(err, &ce) {
		// Any other command error: the code and message are kept in the
		// detail for the agent to read.
		return envelope.Wrap(err, envelope.MongodbError, "command failed on the server (code %d, %s)", ce.Code, ce.Name)
	}
	return envelope.Wrap(err, envelope.InternalError, "unexpected fault inside mongodb-ops-mcp")
}

// hasCode reports whether any error in the tree carries a MongoDB server
// error code. mongo.CommandError and the driver's own error type both
// implement HasErrorCode, so the auth package's error needs no import here.
func hasCode(err error, code int) bool {
	return inChain(err, func(e error) bool {
		r, ok := e.(interface{ HasErrorCode(int) bool })
		return ok && r.HasErrorCode(code)
	})
}

func isHandshakeError(err error) bool {
	var ce topology.ConnectionError
	return errors.As(err, &ce)
}

// inChain reports whether fn holds for any error in the tree, following
// both single and joined unwraps.
func inChain(err error, fn func(error) bool) bool {
	for err != nil {
		if fn(err) {
			return true
		}
		switch x := err.(type) {
		case interface{ Unwrap() []error }:
			for _, e := range x.Unwrap() {
				if inChain(e, fn) {
					return true
				}
			}
			return false
		case interface{ Unwrap() error }:
			err = x.Unwrap()
		default:
			return false
		}
	}
	return false
}
