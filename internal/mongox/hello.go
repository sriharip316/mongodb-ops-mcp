package mongox

import (
	"context"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// MinWireVersion is hello.maxWireVersion of MongoDB 7.0. 8.0 reports 25 and
// 9.0 reports 29. An older server is refused with UNSUPPORTED_VERSION rather
// than exercised on code paths that were never verified against it.
const MinWireVersion = 21

// Live roles as reported in meta.resolved_role.
const (
	RoleMongos     = "MONGOS"
	RoleArbiter    = "ARBITER"
	RolePrimary    = "PRIMARY"
	RoleSecondary  = "SECONDARY"
	RoleStandalone = "STANDALONE"
	RoleOther      = "OTHER"
)

// Hello is the subset of the hello reply the server relies on. hello is
// authenticated like any other command, so wrong credentials surface here
// as AUTH_FAILED.
type Hello struct {
	MaxWireVersion    int32  `bson:"maxWireVersion"`
	Msg               string `bson:"msg"`
	IsWritablePrimary bool   `bson:"isWritablePrimary"`
	Secondary         bool   `bson:"secondary"`
	ArbiterOnly       bool   `bson:"arbiterOnly"`
	SetName           string `bson:"setName"`
	Me                string `bson:"me"`
	// LocalTime is the node's wall clock when it answered hello. Ages that
	// compare against a server date use it, so a clock difference between
	// this process and the cluster does not show up as a negative age.
	LocalTime bson.DateTime `bson:"localTime"`
	Primary   string        `bson:"primary"`
	Hosts     []string      `bson:"hosts"`
	Passives  []string      `bson:"passives"`
	Arbiters  []string      `bson:"arbiters"`
}

// Role derives the live role of the node that answered (SPEC.md §5.1).
//
// The absence of setName is checked before isWritablePrimary: a standalone
// always answers isWritablePrimary: true and never has a setName, so in the
// document's listing order STANDALONE could never be produced.
func (h Hello) Role() string {
	switch {
	case h.Msg == "isdbgrid":
		return RoleMongos
	case h.ArbiterOnly:
		return RoleArbiter
	case h.SetName == "":
		return RoleStandalone
	case h.IsWritablePrimary:
		return RolePrimary
	case h.Secondary:
		return RoleSecondary
	default:
		return RoleOther
	}
}

// InSet reports whether host is one of the members the node knows about.
func (h Hello) InSet(host string) bool {
	return host == h.Primary || contains(h.Hosts, host) || contains(h.Passives, host) || contains(h.Arbiters, host)
}

// Now returns the node's wall clock when it answered hello, or the zero
// time when the reply carried none.
func (h Hello) Now() time.Time {
	if h.LocalTime == 0 {
		return time.Time{}
	}
	return time.UnixMilli(int64(h.LocalTime)).UTC()
}

func contains(list []string, want string) bool {
	return slices.Contains(list, want)
}

// Hello runs hello on the connection and refuses servers older than 7.0. It
// is the first command of every tool: it gates the version and, on a direct
// connection, supplies the node's live role.
//
// rp is the read preference of the command that follows, so that the node
// gated is the node that will answer. A direct connection has a single
// server, so there it makes no difference.
func (s *Session) Hello(ctx context.Context, rp *readpref.ReadPref) (Hello, error) {
	var h Hello
	err := s.Run(ctx, "admin", bson.D{{Key: "hello", Value: 1}}, rp, DefaultMaxTimeMS, &h)
	if err != nil {
		return Hello{}, err
	}
	if h.MaxWireVersion < MinWireVersion {
		return Hello{}, envelope.Err(envelope.UnsupportedVersion,
			"target reports maxWireVersion %d; MongoDB 7.0 (%d) or later is required", h.MaxWireVersion, MinWireVersion)
	}
	return h, nil
}
