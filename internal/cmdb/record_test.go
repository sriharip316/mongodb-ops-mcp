package cmdb

import (
	"strings"
	"testing"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

func isCode(err error, code envelope.Code) bool {
	return envelope.IsCode(err, code)
}

// The URIs every valid record is built from.
const (
	directA    = "mongodb://mongo-a.corp.local:27018/?directConnection=true&authSource=admin"
	directSh1A = "mongodb://sh1-a.corp.local:27017/?directConnection=true&authSource=admin"
	directSolo = "mongodb://solo.corp.local:27017/?directConnection=true&authSource=admin"
	rsURI      = "mongodb://mongo-a.corp.local:27017,mongo-b.corp.local:27017/?replicaSet=rs0&authSource=admin"
	shardURI   = "mongodb://sh1-a:27017,sh1-b:27017/?replicaSet=sh1&authSource=admin"
	cfgURI     = "mongodb://cfg-a:27017/?replicaSet=cfg&authSource=admin"
	mongosURI  = "mongodb://mongos-a.corp.local:27017,mongos-b.corp.local:27017/?authSource=admin"
)

func rsMember() *Record {
	return &Record{
		ServerName: "mongo-a", FQDN: "mongo-a.corp.local", Port: 27018, NodeType: NodeMongod, DirectURI: directA,
		RSName: "rs0", RSRole: RoleDataRS, RSURI: rsURI,
		DeploymentName: "prod-orders", EnvTier: "prod", DeploymentMode: ModeReplicaSet,
	}
}

func shardMember() *Record {
	return &Record{
		ServerName: "sh1-a", FQDN: "sh1-a.corp.local", Port: 27017, NodeType: NodeMongod, DirectURI: directSh1A,
		RSName: "sh1", RSRole: RoleShard, RSURI: shardURI,
		DeploymentName: "prod-sharded", EnvTier: "prod", DeploymentMode: ModeSharded,
		MongosURI: mongosURI, HasConfigServer: true,
	}
}

func standalone() *Record {
	return &Record{
		ServerName: "solo", FQDN: "solo.corp.local", Port: 27017, NodeType: NodeMongod, DirectURI: directSolo,
		DeploymentName: "dev-solo", EnvTier: "dev", DeploymentMode: ModeStandalone,
	}
}

type mutate func(*Record)

func TestValidateAcceptsEveryRoutableShape(t *testing.T) {
	tests := []struct {
		name string
		rec  *Record
	}{
		{"replica-set member", rsMember()},
		{"replica-set arbiter", with(rsMember(), func(r *Record) { r.NodeType = NodeArbiter })},
		{"shard member", shardMember()},
		{"config server member", with(shardMember(), func(r *Record) {
			r.NodeType, r.RSName, r.RSRole, r.RSURI = NodeConfigServer, "cfg", RoleConfigServer, cfgURI
		})},
		{"mongos", with(shardMember(), func(r *Record) {
			r.NodeType, r.RSName, r.RSRole, r.RSURI, r.DirectURI = NodeMongos, "", "", "", mongosURI
		})},
		{"standalone", standalone()},
		{"uppercase fqdn and URI host", with(rsMember(), func(r *Record) {
			r.FQDN = "MONGO-A.CORP.LOCAL"
			r.DirectURI = "mongodb://Mongo-A.Corp.Local:27018/?directConnection=true&authSource=admin"
		})},
		{"ipv6 direct_uri", with(rsMember(), func(r *Record) {
			r.FQDN = "::1"
			r.DirectURI = "mongodb://[::1]:27018/?directConnection=true&authSource=admin"
		})},
	}
	for _, tc := range tests {
		if err := tc.rec.Validate("admin"); err != nil {
			t.Errorf("%s: Validate = %v, want nil", tc.name, err)
		}
	}
}

func with(r *Record, f mutate) *Record {
	c := *r
	f(&c)
	return &c
}

func TestValidateRejectsInconsistentRecords(t *testing.T) {
	tests := []struct {
		name   string
		rec    *Record
		wantIn string
	}{
		{"member without a replica set", with(rsMember(), func(r *Record) { r.RSName, r.RSRole, r.RSURI = "", "", "" }), "has no active replica set"},
		{"replica set without a URI", with(rsMember(), func(r *Record) { r.RSURI = "" }), "no URI or role"},
		{"replica set without a role", with(rsMember(), func(r *Record) { r.RSRole = "" }), "no URI or role"},
		{"unknown role", with(rsMember(), func(r *Record) { r.RSRole = "other" }), `unknown role "other"`},
		{"data_rs in a sharded deployment", with(shardMember(), func(r *Record) { r.RSRole = RoleDataRS }), "only fits a replica_set deployment"},
		{"shard role in a replica-set deployment", with(rsMember(), func(r *Record) { r.RSRole = RoleShard }), "only fits a sharded deployment"},
		{"config_server role in a replica-set deployment", with(rsMember(), func(r *Record) { r.RSRole = RoleConfigServer }), "only fits a sharded deployment"},
		{"mongod in the config server set", with(shardMember(), func(r *Record) { r.RSRole = RoleConfigServer }), "member of the config server replica set"},
		{"arbiter in the config server set", with(shardMember(), func(r *Record) { r.NodeType, r.RSRole = NodeArbiter, RoleConfigServer }), "member of the config server replica set"},
		{"config server in a shard", with(shardMember(), func(r *Record) { r.NodeType = NodeConfigServer }), "member of shard replica set"},
		{"unknown node type", with(rsMember(), func(r *Record) { r.NodeType = "mongod2" }), `unknown node_type "mongod2"`},
		{"mongos in a replica-set deployment", with(rsMember(), func(r *Record) { r.NodeType = NodeMongos }), "belongs to the replica_set deployment"},
		{"mongos in a standalone deployment", with(standalone(), func(r *Record) { r.NodeType = NodeMongos }), "belongs to the standalone deployment"},
		{"mongos that is a replica-set member", with(shardMember(), func(r *Record) { r.NodeType = NodeMongos }), "member of replica set sh1"},
		{"arbiter in a standalone deployment", with(standalone(), func(r *Record) { r.NodeType = NodeArbiter }), "holds a arbiter"},
		{"sharded deployment without mongos_uri", with(shardMember(), func(r *Record) { r.MongosURI = "" }), "has no mongos_uri"},
		{"sharded deployment without a config server", with(shardMember(), func(r *Record) { r.HasConfigServer = false }), "no active config_server replica set"},
		{"mongos_uri with a replica set", with(shardMember(), func(r *Record) { r.MongosURI = rsURI }), "mongos_uri:"},
		{"direct_uri without directConnection", with(rsMember(), func(r *Record) { r.DirectURI = "mongodb://mongo-a.corp.local:27018/?authSource=admin" }), "direct_uri:"},
		{"direct_uri with another host", with(rsMember(), func(r *Record) {
			r.DirectURI = "mongodb://mongo-b.corp.local:27018/?directConnection=true&authSource=admin"
		}), "targets mongo-b.corp.local:27018, want mongo-a.corp.local:27018"},
		{"direct_uri with another port", with(rsMember(), func(r *Record) {
			r.DirectURI = "mongodb://mongo-a.corp.local:27017/?directConnection=true&authSource=admin"
		}), "targets mongo-a.corp.local:27017, want mongo-a.corp.local:27018"},
		{"standalone direct_uri with another host", with(standalone(), func(r *Record) {
			r.DirectURI = directA
		}), "targets mongo-a.corp.local:27018, want solo.corp.local:27017"},
		{"direct_uri with credentials", with(rsMember(), func(r *Record) { r.DirectURI = "mongodb://u:p@mongo-a.corp.local:27018/?directConnection=true" }), "credentials"},
		{"replica-set URI naming another set", with(rsMember(), func(r *Record) { r.RSURI = "mongodb://a:27017/?replicaSet=other&authSource=admin" }), "uri:"},
		{"URI with a foreign authSource", with(rsMember(), func(r *Record) {
			r.DirectURI = "mongodb://mongo-a.corp.local:27018/?directConnection=true&authSource=other"
		}), "authSource"},
	}
	for _, tc := range tests {
		err := tc.rec.Validate("admin")
		if err == nil {
			t.Errorf("%s: Validate accepted an inconsistent record", tc.name)
			continue
		}
		if !isCode(err, envelope.CmdbDataError) {
			t.Errorf("%s: code = %v, want CMDB_DATA_ERROR", tc.name, err)
		}
		if !strings.Contains(err.Error(), tc.wantIn) {
			t.Errorf("%s: error %q does not say %q", tc.name, err, tc.wantIn)
		}
	}
}

func TestValidateNamesTheOffendingServer(t *testing.T) {
	// The agent has to tell the CMDB owner which row is wrong.
	err := with(rsMember(), func(r *Record) { r.RSName = "" }).Validate("admin")
	if err == nil || !strings.Contains(err.Error(), "mongod mongo-a of the replica_set deployment prod-orders") {
		t.Errorf("error = %v, want it to name the node and its deployment", err)
	}
}

func TestIsMember(t *testing.T) {
	if !rsMember().IsMember() {
		t.Error("a replica-set member must report IsMember")
	}
	if standalone().IsMember() {
		t.Error("a standalone must not report IsMember")
	}
}
