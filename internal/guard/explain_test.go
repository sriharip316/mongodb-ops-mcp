package guard

import (
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/sriharip316/mongodb-ops-mcp/internal/bsonjson"
	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

func decode(text string) (any, error) { return bsonjson.DecodeOrdered([]byte(text)) }

var limits = ExplainLimits{MaxTimeMS: 5000, ProdMaxTimeMS: 2000}

func mode(rp *readpref.ReadPref) string {
	if rp == nil {
		return ""
	}
	return rp.Mode().String()
}

func TestExplainGateCoversTheWholeMatrix(t *testing.T) {
	// An independent statement of the §4.2 rules, checked against the gate
	// for every combination.
	tiers := []string{"prod", "staging", "dev"}
	modes := []string{"standalone", "replica_set", "sharded"}
	verbosities := []string{VerbosityQueryPlanner, VerbosityExecutionStats, VerbosityAllPlansExecution, "bogus"}
	times := []int{0, 1, 2000, 2001, 5000, 5001}

	for _, tier := range tiers {
		for _, m := range modes {
			for _, v := range verbosities {
				for _, target := range []bool{false, true} {
					for _, confirmed := range []bool{false, true} {
						for _, ms := range times {
							r := ExplainRequest{Tier: tier, Mode: m, Verbosity: v, MaxTimeMS: ms,
								TargetPrimary: target, Confirmed: confirmed}
							d, err := ExplainGate(r, limits)

							var wantErr envelope.Code
							switch {
							case v == "bogus", ms < 1, ms > limits.MaxTimeMS:
								wantErr = envelope.InvalidArgument
							case tier == "prod" && ms > limits.ProdMaxTimeMS:
								wantErr = envelope.GuardrailBlocked
							case v != VerbosityQueryPlanner && m == "standalone" && !confirmed:
								wantErr = envelope.GuardrailBlocked
							case v != VerbosityQueryPlanner && target && tier == "prod" && !confirmed:
								wantErr = envelope.GuardrailBlocked
							}
							label := strings.Join([]string{tier, m, v, yn(target), yn(confirmed), itoa(ms)}, "/")
							if wantErr != "" {
								if !envelope.IsCode(err, wantErr) {
									t.Errorf("%s: err = %v, want %s", label, err, wantErr)
								}
								continue
							}
							if err != nil {
								t.Errorf("%s: unexpected error %v", label, err)
								continue
							}

							wantRP := "secondaryPreferred"
							if v != VerbosityQueryPlanner && m != "standalone" && !target {
								wantRP = "secondary"
							}
							if target || (v != VerbosityQueryPlanner && m == "standalone") {
								wantRP = "primary"
							}
							if got := mode(d.ReadPreference); got != wantRP {
								t.Errorf("%s: read preference = %s, want %s", label, got, wantRP)
							}
							if d.MaxTimeMS != ms || d.Executing != (v != VerbosityQueryPlanner) {
								t.Errorf("%s: decision = %+v, want %d ms", label, d, ms)
							}
						}
					}
				}
			}
		}
	}
}

func yn(b bool) string {
	if b {
		return "target"
	}
	return "default"
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	digits := ""
	for n > 0 {
		digits = string(rune('0'+n%10)) + digits
		n /= 10
	}
	return digits
}

func TestExplainGateMessagesNameTheWayOut(t *testing.T) {
	tests := []struct {
		name string
		r    ExplainRequest
		in   string
	}{
		{
			"prod primary needs the confirmation",
			ExplainRequest{Tier: "prod", Mode: "replica_set", Verbosity: VerbosityExecutionStats, MaxTimeMS: 1000, TargetPrimary: true},
			"confirm_prod_execution: true",
		},
		{
			"standalone always needs it",
			ExplainRequest{Tier: "dev", Mode: "standalone", Verbosity: VerbosityAllPlansExecution, MaxTimeMS: 1000},
			"confirm_prod_execution: true",
		},
		{
			"prod time limit",
			ExplainRequest{Tier: "prod", Mode: "replica_set", Verbosity: VerbosityQueryPlanner, MaxTimeMS: 3000},
			"prod limit of 2000",
		},
		{
			"zero means no limit on the server",
			ExplainRequest{Tier: "dev", Mode: "replica_set", Verbosity: VerbosityQueryPlanner, MaxTimeMS: 0},
			"treats 0 as no limit",
		},
	}
	for _, tc := range tests {
		_, err := ExplainGate(tc.r, limits)
		if err == nil || !strings.Contains(err.Error(), tc.in) {
			t.Errorf("%s: err = %v, want it to say %q", tc.name, err, tc.in)
		}
	}
}

func TestExplainGateAppliesTheProdTimeLimitToEveryVerbosity(t *testing.T) {
	// The §4.2 table caps explain_query on prod whatever the verbosity.
	for _, v := range []string{VerbosityQueryPlanner, VerbosityExecutionStats, VerbosityAllPlansExecution} {
		_, err := ExplainGate(ExplainRequest{Tier: "prod", Mode: "sharded", Verbosity: v, MaxTimeMS: 2001}, limits)
		if !envelope.IsCode(err, envelope.GuardrailBlocked) {
			t.Errorf("%s with 2001 ms on prod: err = %v, want GUARDRAIL_BLOCKED", v, err)
		}
		if _, err := ExplainGate(ExplainRequest{Tier: "prod", Mode: "sharded", Verbosity: v, MaxTimeMS: 2000}, limits); err != nil {
			t.Errorf("%s with 2000 ms on prod: unexpected error %v", v, err)
		}
	}
	// Elsewhere the general limit applies.
	if _, err := ExplainGate(ExplainRequest{Tier: "staging", Mode: "sharded", Verbosity: VerbosityQueryPlanner, MaxTimeMS: 5000}, limits); err != nil {
		t.Errorf("5000 ms on staging: unexpected error %v", err)
	}
}

func TestIsExecuting(t *testing.T) {
	if IsExecuting(VerbosityQueryPlanner) {
		t.Error("queryPlanner does not execute the query")
	}
	for _, v := range []string{VerbosityExecutionStats, VerbosityAllPlansExecution} {
		if !IsExecuting(v) {
			t.Errorf("%s executes the query", v)
		}
	}
}
