package mongox

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// DefaultMaxTimeMS is the server-side time limit of a command that carries
// none of its own (SPEC.md §4.2: 3000 + 2000 ms by default).
const DefaultMaxTimeMS = 3000

// closeTimeout bounds the killCursors round trip when a cursor is closed
// before it is exhausted.
const closeTimeout = time.Second

// Session runs commands on one pooled client.
//
// Every command runs under its own deadline of maxTimeMS + OP_OVERHEAD_MS.
// That deadline is the authoritative limit: it covers connection setup,
// authentication, server selection and execution, and the driver derives the
// wire command's maxTimeMS from it. The command document must therefore never
// carry a maxTimeMS of its own; the server rejects the duplicate.
type Session struct {
	client   *mongo.Client
	overhead time.Duration
	ceiling  time.Duration
}

// NewSession returns a session on client. overhead is added to every command's
// maxTimeMS; ceiling is the highest maxTimeMS any command may ask for.
func NewSession(client *mongo.Client, overhead, ceiling time.Duration) *Session {
	return &Session{client: client, overhead: overhead, ceiling: ceiling}
}

// deadline validates maxTimeMS and derives the per-command context.
func (s *Session) deadline(parent context.Context, maxTimeMS int) (context.Context, context.CancelFunc, error) {
	if maxTimeMS < 1 {
		// The server accepts maxTimeMS: 0 and treats it as no limit.
		return nil, nil, envelope.Err(envelope.InvalidArgument, "max_time_ms must be at least 1: the server treats 0 as no limit")
	}
	limit := time.Duration(maxTimeMS) * time.Millisecond
	if limit > s.ceiling {
		return nil, nil, envelope.Err(envelope.InvalidArgument,
			"max_time_ms %d is above the ceiling of %d ms", maxTimeMS, s.ceiling.Milliseconds())
	}
	opCtx, cancel := context.WithTimeout(parent, limit+s.overhead)
	return opCtx, cancel, nil
}

// Run executes one database command with an explicit read preference and
// decodes the reply into out, which may be nil.
//
// Database.RunCommand ignores the client-level read preference, so every
// caller states its own; without it every command would go to the primary.
func (s *Session) Run(ctx context.Context, db string, cmd bson.D, rp *readpref.ReadPref, maxTimeMS int, out any) error {
	opCtx, cancel, err := s.deadline(ctx, maxTimeMS)
	if err != nil {
		return err
	}
	defer cancel()

	res := s.client.Database(db).RunCommand(opCtx, cmd, options.RunCmd().SetReadPreference(rp))
	var raw bson.Raw
	if err := res.Decode(&raw); err != nil {
		return MapError(err)
	}
	if out == nil {
		return nil
	}
	if err := bson.Unmarshal(raw, out); err != nil {
		return envelope.Wrap(err, envelope.InternalError, "cannot decode the server reply")
	}
	return nil
}

// Cursor runs a command that answers with a cursor (find, aggregate) and
// calls fn with every document it yields. It goes through RunCommandCursor
// rather than the typed Collection.Aggregate, which omits maxTimeMS from the
// wire command for cursor-returning operations: only the cursor form gets
// the server-side limit.
//
// A cursor that ran to its end is no error. MapError returns a *Error, and
// a nil one handed over as an error is not nil: every caller would take the
// failure path with nothing to fail on. The nil is returned as itself.
func (s *Session) Cursor(ctx context.Context, db string, cmd bson.D, rp *readpref.ReadPref, maxTimeMS int, fn func(bson.Raw) error) error {
	opCtx, cancel, err := s.deadline(ctx, maxTimeMS)
	if err != nil {
		return err
	}
	defer cancel()

	cur, err := s.client.Database(db).RunCommandCursor(opCtx, cmd, options.RunCmd().SetReadPreference(rp))
	if err != nil {
		return MapError(err)
	}
	defer func() {
		// opCtx may already be over; closing needs a context of its own.
		closeCtx, cancel := context.WithTimeout(context.Background(), closeTimeout)
		defer cancel()
		_ = cur.Close(closeCtx)
	}()
	for cur.Next(opCtx) {
		if err := fn(cur.Current); err != nil {
			return err
		}
	}
	if err := cur.Err(); err != nil {
		return MapError(err)
	}
	return nil
}

// AggregateCmd builds an aggregate command for Cursor. coll is the collection
// name, or "1" for a database-level aggregation such as $currentOp: the
// server accepts those only with the integer 1, and answers a string "1"
// with InvalidNamespace.
func AggregateCmd(coll string, pipeline bson.A) bson.D {
	var target any = coll
	if coll == "1" {
		target = int32(1)
	}
	return bson.D{
		{Key: "aggregate", Value: target},
		{Key: "pipeline", Value: pipeline},
		{Key: "cursor", Value: bson.D{}},
	}
}

// FindCmd builds a find command for Cursor. filter, sort and projection may
// be nil or empty and are then left out, and so is a zero limit.
type FindCmd struct {
	Coll       string
	Filter     any
	Sort       any
	Projection any
	Limit      int32
}

// Cmd returns the find command document.
func (f FindCmd) Cmd() bson.D {
	cmd := bson.D{{Key: "find", Value: f.Coll}}
	// A typed nil such as a nil bson.D is not == nil: compare by length.
	for _, field := range []struct {
		key   string
		value any
	}{{"filter", f.Filter}, {"sort", f.Sort}, {"projection", f.Projection}} {
		if !empty(field.value) {
			cmd = append(cmd, bson.E{Key: field.key, Value: field.value})
		}
	}
	if f.Limit > 0 {
		cmd = append(cmd, bson.E{Key: "limit", Value: f.Limit})
	}
	return cmd
}

// empty reports whether a query document is absent: a nil interface, or a
// document of any of the representations with no fields. Sending an empty
// one as null would make the server reject the command.
func empty(v any) bool {
	switch d := v.(type) {
	case nil:
		return true
	case bson.D:
		return len(d) == 0
	case bson.M:
		return len(d) == 0
	case map[string]any:
		return len(d) == 0
	}
	return false
}
