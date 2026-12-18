package tools

import (
	"encoding/json"
	"regexp"
	"slices"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sriharip316/mongodb-ops-mcp/internal/bsonjson"
	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/guard"
)

// listingFilters are the inputs the two listing tools share.
type listingFilters struct {
	TargetPrimary bool   `json:"target_primary,omitempty" jsonschema:"Read the primary instead of a secondary. Default: false."`
	NamePattern   string `json:"name_pattern,omitempty" jsonschema:"Optional Go regular expression (RE2) that a name must match, such as \"^events_\". Case-sensitive, as names are in MongoDB. Default: every name."`

	// pattern is NamePattern once compilePattern ran.
	pattern *regexp.Regexp
}

// compilePattern compiles NamePattern. It runs before anything is resolved,
// so a pattern RE2 rejects, or one longer than the cap, costs no MongoDB
// call.
func (f *listingFilters) compilePattern() error {
	f.pattern = nil
	if f.NamePattern == "" {
		return nil
	}
	if err := boundPattern("name_pattern", f.NamePattern); err != nil {
		return err
	}
	re, err := regexp.Compile(f.NamePattern)
	if err != nil {
		return envelope.Err(envelope.InvalidArgument,
			"name_pattern is not a valid regular expression: %v", err)
	}
	f.pattern = re
	return nil
}

// constrainListing bounds the pattern the two listings share.
func constrainListing(s *jsonschema.Schema) {
	setMaxLen(s, "name_pattern", maxPatternLen)
}

// --- list_databases ---

type listDatabasesInput struct {
	base
	listingFilters
}

func addListDatabases(s *mcp.Server, d *Deps) error {
	return add(s, d, toolSpec{
		name:        ToolListDatabases,
		title:       "List databases",
		description: "Lists the databases of the deployment that server_name belongs to (routed through mongos for a sharded cluster, otherwise the replica set), sorted by name, each with sizeOnDisk in bytes and empty, plus totalSize; through mongos an entry also carries its size per shard under shards, and local is not listed. name_pattern keeps only the names that match. Only the databases that hold data are named: one with no collection is not listed. Read-only.",
		constrain:   constrainListing,
	}, listDatabasesChecks, listDatabases)
}

func listDatabasesChecks(in *listDatabasesInput, _ json.RawMessage) callSpec {
	return callSpec{check: in.compilePattern, prepare: readPrimary(in.TargetPrimary)}
}

func listDatabases(c *call, in *listDatabasesInput) error {
	doc, err := c.runDoc("admin", bson.D{{Key: "listDatabases", Value: 1}})
	if err != nil {
		return err
	}
	c.data = shapeDatabases(doc, in.pattern)
	return nil
}

// shapeDatabases keeps the name and the size fields of a listDatabases reply,
// sorted by name. Through mongos an entry also carries its size per shard
// under shards, which is kept as it is. totalSize sums every database the
// server listed, so it is left out when a pattern kept only some.
func shapeDatabases(doc map[string]any, pattern *regexp.Regexp) map[string]any {
	items := bsonjson.Arr(doc, "databases")
	databases := make([]any, 0, len(items))
	for _, item := range items {
		m, _ := item.(map[string]any)
		if m == nil {
			continue
		}
		if pattern != nil && !pattern.MatchString(bsonjson.Str(m, "name")) {
			continue
		}
		entry := map[string]any{"name": m["name"]}
		pick(entry, m, "sizeOnDisk", "empty", "shards")
		databases = append(databases, entry)
	}
	slices.SortFunc(databases, bySortKey)

	data := map[string]any{"databases": list(databases)}
	if pattern == nil {
		if v, ok := doc["totalSize"]; ok {
			data["totalSize"] = v
		}
	}
	return data
}

// --- list_collections ---

type listCollectionsInput struct {
	base
	listingFilters
	DBName        string `json:"db_name" jsonschema:"Database name."`
	IncludeSystem bool   `json:"include_system,omitempty" jsonschema:"Also list the internal system.* collections MongoDB shows the account, such as the buckets of a time-series collection (system.buckets.*), which the other tools cannot inspect. Default: false."`
}

func addListCollections(s *mcp.Server, d *Deps) error {
	return add(s, d, toolSpec{
		name:        ToolListCollections,
		title:       "List collections",
		description: "Lists the collections and views of one database of the deployment that server_name belongs to, sorted by name, each with its type (collection, view or timeseries). Internal system.* collections are left out unless include_system is true, and system_collections counts the ones MongoDB returned. name_pattern keeps only the names that match. The list holds what the account's role may see: clusterMonitor lists every collection of every database, except that MongoDB shows it a system.* collection only on 8.0, the buckets of a time-series collection. A database that holds no data returns exists=false, never an empty list. Read-only.",
		constrain:   constrainListing,
	}, listCollectionsChecks, listCollections)
}

func listCollectionsChecks(in *listCollectionsInput, _ json.RawMessage) callSpec {
	return callSpec{
		check: func() error {
			if err := guard.ValidateDBName(in.DBName); err != nil {
				return err
			}
			return in.compilePattern()
		},
		prepare: readPrimary(in.TargetPrimary),
	}
}

func listCollections(c *call, in *listCollectionsInput) error {
	// listCollections answers ok with nothing for a database that does not
	// exist.
	exists, err := c.databaseExists(in.DBName)
	if err != nil {
		return err
	}
	if !exists {
		return missingNamespace(c, in.DBName, "")
	}
	var docs []map[string]any
	// nameOnly asks for names and types only. authorizedCollections is what
	// lets clusterMonitor list a user database at all: the role holds
	// collStats on every collection, not listCollections. MongoDB then
	// returns what the account holds privileges on, and still refuses an
	// account that holds none on the database.
	err = c.eachDoc(in.DBName, bson.D{
		{Key: "listCollections", Value: 1},
		{Key: "nameOnly", Value: true},
		{Key: "authorizedCollections", Value: true},
	}, func(doc map[string]any) error {
		docs = append(docs, doc)
		return nil
	})
	if err != nil {
		return err
	}
	c.data = shapeCollections(docs, in.pattern, in.IncludeSystem)
	c.data["db"], c.data["exists"] = in.DBName, true
	return nil
}

// shapeCollections reduces listCollections documents to name and type, sorted
// by name. system.* collections are left out unless includeSystem is set, and
// are counted either way, so that a hidden one is not dropped without a trace.
func shapeCollections(docs []map[string]any, pattern *regexp.Regexp, includeSystem bool) map[string]any {
	collections := make([]any, 0, len(docs))
	system := 0
	for _, doc := range docs {
		name := bsonjson.Str(doc, "name")
		if guard.IsSystemCollection(name) {
			system++
			if !includeSystem {
				continue
			}
		}
		if pattern != nil && !pattern.MatchString(name) {
			continue
		}
		collections = append(collections, map[string]any{"name": name, "type": doc["type"]})
	}
	slices.SortFunc(collections, bySortKey)
	return map[string]any{"collections": list(collections), "system_collections": system}
}
