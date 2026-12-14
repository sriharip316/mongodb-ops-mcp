package guard

import (
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// Explain verbosities. The two executing ones run the query on the server.
const (
	VerbosityQueryPlanner      = "queryPlanner"
	VerbosityExecutionStats    = "executionStats"
	VerbosityAllPlansExecution = "allPlansExecution"
)

// IsExecuting reports whether a verbosity runs the query on the server.
func IsExecuting(verbosity string) bool {
	return verbosity == VerbosityExecutionStats || verbosity == VerbosityAllPlansExecution
}

// modeStandalone is the deployment mode of a single node, as the resolver
// reports it.
const modeStandalone = "standalone"

// ExplainLimits are the explain ceilings from the configuration.
type ExplainLimits struct {
	MaxTimeMS     int // EXPLAIN_MAX_TIME_MS
	ProdMaxTimeMS int // EXPLAIN_PROD_MAX_TIME_MS
}

// ExplainRequest is what the gate decides on.
type ExplainRequest struct {
	Tier          string // env_tier of the deployment
	Mode          string // deployment mode
	Verbosity     string
	MaxTimeMS     int
	TargetPrimary bool
	// Confirmed is confirm_prod_execution: the orchestrator's explicit
	// approval to run the query.
	Confirmed bool
}

// ExplainDecision is the outcome of the gate: where the explain is sent and
// for how long it may run.
type ExplainDecision struct {
	ReadPreference *readpref.ReadPref
	MaxTimeMS      int
	Executing      bool
}

// ExplainGate applies the §4.2 explain rules before anything reaches
// MongoDB:
//
//   - max_time_ms is at least 1 and within EXPLAIN_MAX_TIME_MS.
//   - On prod it is also within EXPLAIN_PROD_MAX_TIME_MS, for every verbosity.
//   - An executing verbosity runs on a secondary. It runs on a primary only
//     when asked for (target_primary) and, on prod, only with
//     confirm_prod_execution.
//   - A standalone deployment has no secondary, so executing there always
//     needs the confirmation.
func ExplainGate(r ExplainRequest, limits ExplainLimits) (ExplainDecision, error) {
	invalid := func(format string, args ...any) (ExplainDecision, error) {
		return ExplainDecision{}, envelope.Err(envelope.InvalidArgument, format, args...)
	}
	blocked := func(format string, args ...any) (ExplainDecision, error) {
		return ExplainDecision{}, envelope.Err(envelope.GuardrailBlocked, format, args...)
	}

	switch r.Verbosity {
	case VerbosityQueryPlanner, VerbosityExecutionStats, VerbosityAllPlansExecution:
	default:
		return invalid("verbosity %q is not one of %s, %s, %s",
			r.Verbosity, VerbosityQueryPlanner, VerbosityExecutionStats, VerbosityAllPlansExecution)
	}
	if r.MaxTimeMS < 1 {
		return invalid("max_time_ms must be at least 1: the server treats 0 as no limit")
	}
	if r.MaxTimeMS > limits.MaxTimeMS {
		return invalid("max_time_ms %d is above the limit of %d", r.MaxTimeMS, limits.MaxTimeMS)
	}
	isProd := r.Tier == "prod"
	if isProd && r.MaxTimeMS > limits.ProdMaxTimeMS {
		return blocked("max_time_ms %d is above the prod limit of %d for explain", r.MaxTimeMS, limits.ProdMaxTimeMS)
	}

	d := ExplainDecision{MaxTimeMS: r.MaxTimeMS, Executing: IsExecuting(r.Verbosity)}
	switch {
	case !d.Executing:
		// Nothing runs on the server, so any member can plan.
		if r.TargetPrimary {
			d.ReadPreference = readpref.Primary()
		} else {
			d.ReadPreference = readpref.SecondaryPreferred()
		}
	case r.Mode == modeStandalone:
		if !r.Confirmed {
			return blocked("an executing explain on a standalone deployment runs on its only node and needs confirm_prod_execution: true")
		}
		d.ReadPreference = readpref.Primary()
	case r.TargetPrimary:
		if isProd && !r.Confirmed {
			return blocked("an executing explain on a prod primary needs confirm_prod_execution: true")
		}
		d.ReadPreference = readpref.Primary()
	default:
		d.ReadPreference = readpref.Secondary()
	}
	return d, nil
}
