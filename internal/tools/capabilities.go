package tools

import (
	"github.com/sriharip316/mongodb-ops-mcp/internal/cmdb"
	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// serves reports whether the resolved node can run the tool. It is the
// capability table of SPEC.md §2.2, enforced before any connection:
//
//	resolve_server_topology                          every node (an arbiter: hello only)
//	get_server_status, get_server_logs, get_current_op  mongod, config server, mongos
//	get_replset_status, get_replset_config              replica-set members
//	get_db_stats, get_coll_stats, get_index_stats, explain_query   mongod, config server, mongos, via the deployment route
//	get_sharding_overview, get_collection_chunk_distribution        mongos only
//	list_databases, list_collections                    mongod, config server, mongos, via the deployment route
//
// Arbiters hold no user data and answer nothing but hello. Deployment-scoped
// tools never connect to a shard or config-server member directly: for such
// a node they are routed through the deployment's mongos. On 7.0 the member
// would answer for its own data, so the server does not rely on the
// "connecting to a sharded cluster improperly" error that 8.0 and 9.0 return.
func serves(tool string, rec *cmdb.Record) error {
	// Shard and config-server members behave like replica-set members.
	dataBearing := rec.NodeType == cmdb.NodeMongod || rec.NodeType == cmdb.NodeConfigServer
	mongos := rec.NodeType == cmdb.NodeMongos

	var ok bool
	switch tool {
	case ToolResolveServerTopology:
		ok = true
	case ToolGetServerStatus, ToolGetServerLogs, ToolGetCurrentOp:
		ok = dataBearing || mongos
	case ToolGetReplsetStatus, ToolGetReplsetConfig:
		ok = dataBearing && rec.IsMember()
	case ToolGetDbStats, ToolGetCollStats, ToolGetIndexStats, ToolExplainQuery,
		ToolListDatabases, ToolListCollections:
		ok = dataBearing || mongos
	case ToolGetShardingOverview, ToolGetCollectionChunkDist:
		ok = mongos
	default:
		return envelope.Err(envelope.InternalError, "tool %q is not in the catalog", tool)
	}
	if ok {
		return nil
	}
	return envelope.Err(envelope.ToolNotApplicable, "%s", notApplicable(tool, rec))
}

// notApplicable explains the refusal and names a node that would serve the
// tool, so the agent can pick one.
func notApplicable(tool string, rec *cmdb.Record) string {
	switch tool {
	case ToolGetShardingOverview, ToolGetCollectionChunkDist:
		if rec.DeploymentMode != cmdb.ModeSharded {
			// Nothing in this deployment can serve the tool.
			return rec.NodeType + " " + rec.ServerName + " cannot serve " + tool +
				": deployment " + rec.DeploymentName + " is a " + rec.DeploymentMode +
				" deployment, and only a sharded one has a mongos"
		}
		return rec.NodeType + " " + rec.ServerName + " cannot serve " + tool +
			": run it on a mongos of the sharded deployment " + rec.DeploymentName
	case ToolGetReplsetStatus, ToolGetReplsetConfig:
		if rec.NodeType == cmdb.NodeArbiter {
			return "arbiter " + rec.ServerName + " holds no replica-set state: " + tool +
				" runs on a data-bearing member of replica set " + rec.RSName
		}
		return "standalone " + rec.ServerName + " belongs to no replica set: " + tool + " needs a member"
	default:
		return rec.NodeType + " " + rec.ServerName + " holds no user data: " + tool +
			" needs a mongod or a mongos of deployment " + rec.DeploymentName
	}
}

// AvailableTools lists the tools the node can serve, in catalog order.
func AvailableTools(rec *cmdb.Record) []string {
	var out []string
	for _, name := range catalog {
		if serves(name, rec) == nil {
			out = append(out, name)
		}
	}
	return out
}
