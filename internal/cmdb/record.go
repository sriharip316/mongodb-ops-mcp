package cmdb

import (
	"net"
	"strconv"
	"strings"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/mongox"
)

// Node types as stored in mongodb_servers.node_type.
const (
	NodeMongod       = "mongod"
	NodeMongos       = "mongos"
	NodeArbiter      = "arbiter"
	NodeConfigServer = "config_server"
)

// Deployment modes as stored in mongodb_deployments.mode.
const (
	ModeStandalone = "standalone"
	ModeReplicaSet = "replica_set"
	ModeSharded    = "sharded"
)

// Replica-set roles as stored in mongodb_replica_sets.role.
const (
	RoleDataRS       = "data_rs"
	RoleShard        = "shard"
	RoleConfigServer = "config_server"
)

// Record is one resolved server together with its replica set and its
// deployment. Only active rows can produce one.
type Record struct {
	ServerName string
	FQDN       string
	Port       int
	NodeType   string
	DirectURI  string

	// RSName, RSRole and RSURI are empty when the node is not a member of an
	// active replica set.
	RSName string
	RSRole string
	RSURI  string

	DeploymentName string
	EnvTier        string
	DeploymentMode string
	// MongosURI is set only for a sharded deployment.
	MongosURI string
	// HasConfigServer reports an active config_server replica set in a
	// sharded deployment.
	HasConfigServer bool
}

// IsMember reports whether the node belongs to an active replica set.
func (r *Record) IsMember() bool { return r.RSName != "" }

// Validate applies §2.2 step 3 before any connection is made: the rules that
// span tables. authSource is the configured MONGO_AUTH_SOURCE, which every
// stored URI must agree with. A nil error means the record can be routed.
func (r *Record) Validate(authSource string) error {
	if err := r.validateNode(authSource); err != nil {
		return err
	}
	if r.DeploymentMode != ModeSharded {
		return nil
	}
	// A sharded deployment routes through mongos and needs a config server.
	if r.MongosURI == "" {
		return r.bad("sharded deployment %s has no mongos_uri", r.DeploymentName)
	}
	if _, err := mongox.ValidateURI(r.MongosURI, mongox.ShapeMongos, "", authSource); err != nil {
		return r.bad("%s mongos_uri: %s", r.DeploymentName, err)
	}
	if !r.HasConfigServer {
		return r.bad("sharded deployment %s has no active config_server replica set", r.DeploymentName)
	}
	return nil
}

func (r *Record) validateNode(authSource string) error {
	if r.NodeType == NodeMongos {
		if r.DeploymentMode != ModeSharded {
			return r.bad("mongos %s belongs to the %s deployment %s", r.ServerName, r.DeploymentMode, r.DeploymentName)
		}
		if r.RSName != "" {
			return r.bad("mongos %s is listed as a member of replica set %s", r.ServerName, r.RSName)
		}
		return nil
	}

	// Every other node of a replica-set or sharded deployment needs an
	// active replica set to be routable.
	if r.RSName == "" {
		if r.DeploymentMode == ModeStandalone {
			return r.checkStandalone(authSource)
		}
		return r.bad("%s %s of the %s deployment %s has no active replica set",
			r.NodeType, r.ServerName, r.DeploymentMode, r.DeploymentName)
	}
	if r.RSURI == "" || r.RSRole == "" {
		return r.bad("%s belongs to replica set %s, which has no URI or role", r.ServerName, r.RSName)
	}

	// A replica-set role must fit the deployment mode.
	switch r.RSRole {
	case RoleShard, RoleConfigServer:
		if r.DeploymentMode != ModeSharded {
			return r.bad("replica set %s has role %s, which only fits a sharded deployment (%s is %s)",
				r.RSName, r.RSRole, r.DeploymentName, r.DeploymentMode)
		}
	case RoleDataRS:
		if r.DeploymentMode != ModeReplicaSet {
			return r.bad("replica set %s has role %s, which only fits a replica_set deployment (%s is %s)",
				r.RSName, r.RSRole, r.DeploymentName, r.DeploymentMode)
		}
	default:
		return r.bad("replica set %s has unknown role %q", r.RSName, r.RSRole)
	}
	// The node type must match that role: only config_server rows sit in
	// the config server replica set.
	switch r.NodeType {
	case NodeConfigServer:
		if r.RSRole != RoleConfigServer {
			return r.bad("config server %s is a member of shard replica set %s", r.ServerName, r.RSName)
		}
	case NodeMongod, NodeArbiter:
		if r.RSRole == RoleConfigServer {
			return r.bad("%s %s is a member of the config server replica set %s", r.NodeType, r.ServerName, r.RSName)
		}
	default:
		return r.bad("%s has unknown node_type %q", r.ServerName, r.NodeType)
	}

	if err := r.checkDirectURI(authSource); err != nil {
		return err
	}
	if _, err := mongox.ValidateURI(r.RSURI, mongox.ShapeReplicaSet, r.RSName, authSource); err != nil {
		return r.bad("replica set %s uri: %s", r.RSName, err)
	}
	return nil
}

func (r *Record) checkStandalone(authSource string) error {
	if r.NodeType != NodeMongod {
		return r.bad("standalone deployment %s holds a %s (%s)", r.DeploymentName, r.NodeType, r.ServerName)
	}
	return r.checkDirectURI(authSource)
}

func (r *Record) checkDirectURI(authSource string) error {
	hosts, err := mongox.ValidateURI(r.DirectURI, mongox.ShapeDirect, "", authSource)
	if err != nil {
		return r.bad("%s direct_uri: %s", r.ServerName, err)
	}
	want := net.JoinHostPort(strings.ToLower(r.FQDN), strconv.Itoa(r.Port))
	if strings.ToLower(hosts[0]) != want {
		return r.bad("%s direct_uri targets %s, want %s", r.ServerName, hosts[0], want)
	}
	return nil
}

// bad reports an inconsistency of the record. An argument that is itself a
// data error, as the URI contract's checks are, contributes its message alone:
// this error carries the code, and the message would say it twice.
func (r *Record) bad(format string, args ...any) error {
	for i, arg := range args {
		if e, ok := arg.(*envelope.Error); ok && e != nil {
			args[i] = e.Message
		}
	}
	return envelope.Err(envelope.CmdbDataError, format, args...)
}
