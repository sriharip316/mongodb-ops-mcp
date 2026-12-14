package tools

import (
	"cmp"
	"encoding/json"
	"math"
	"slices"
	"strings"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/sriharip316/mongodb-ops-mcp/internal/bsonjson"
	"github.com/sriharip316/mongodb-ops-mcp/internal/guard"
	"github.com/sriharip316/mongodb-ops-mcp/internal/mongox"
)

// The scale of the statistics tools: sizes are divided by it. The default
// makes them megabytes.
const (
	defaultScale = 1 << 20
	maxScale     = 1 << 50
)

// The counters the statistics tools return, under the names MongoDB reports
// them.
var (
	dbStatFields   = []string{"collections", "views", "objects", "avgObjSize", "dataSize", "storageSize", "indexes", "indexSize", "fsUsedSize", "fsTotalSize"}
	collStatFields = []string{"count", "size", "avgObjSize", "storageSize", "totalIndexSize", "nindexes", "capped"}
)

// pick copies the fields of doc that are present into out.
func pick(out, doc map[string]any, fields ...string) {
	for _, f := range fields {
		if v, ok := doc[f]; ok {
			out[f] = v
		}
	}
}

// readPrimary is the prepare step of the deployment-scoped tools that read
// the primary when asked, and otherwise leave the route's default.
func readPrimary(targetPrimary bool) func(c *call) error {
	return func(c *call) error {
		if targetPrimary {
			c.rp = readpref.Primary()
		}
		return nil
	}
}

// constrainScale bounds the scale the three statistics tools share.
func constrainScale(s *jsonschema.Schema) {
	setInt(s, "scale", 1, maxScale)
}

// scaleOf returns the scale to use: the caller's, or the default.
func scaleOf(requested int64) int64 {
	if requested == 0 {
		return defaultScale
	}
	return requested
}

// missingNamespace ends a statistics call for a namespace that does not
// exist: a successful envelope with exists=false and a warning, because a
// zero count would read as an empty collection.
func missingNamespace(c *call, db, coll string) error {
	if coll == "" {
		c.warn("database %s does not exist on this deployment", db)
		c.data = map[string]any{"db": db, "exists": false}
		return nil
	}
	c.warn("%s.%s does not exist on this deployment", db, coll)
	c.data = map[string]any{"namespace": db + "." + coll, "exists": false}
	return nil
}

// namespaceExists reports whether db.coll exists, with the command that
// fails for a missing namespace where dbStats and the cursor-style
// statistics answer with zeros: $collStats with storageStats.
func (c *call) namespaceExists(db, coll string) (bool, error) {
	// A fixed, cheap command: it runs under the default limit, not under
	// the limit the tool's own command was given.
	err := c.run.Run(c.ctx, db, mongox.AggregateCmd(coll, collStatsPipeline(1)), c.rp,
		min(mongox.DefaultMaxTimeMS, c.d.MaxTimeMSCeiling), nil)
	if err == nil {
		return true, nil
	}
	if serverCode(err) == codeNamespaceNotFound {
		return false, nil
	}
	return false, err
}

// collStatsPipeline is the aggregation behind the tools that take a
// namespace.
func collStatsPipeline(scale int64) bson.A {
	return bson.A{bson.D{{Key: "$collStats", Value: bson.D{
		{Key: "storageStats", Value: bson.D{{Key: "scale", Value: scale}}},
	}}}}
}

// number reads an integer or floating-point value.
func number(v any) float64 {
	switch n := v.(type) {
	case int64:
		return float64(n)
	case float64:
		return n
	}
	return 0
}

// whole reports a sum as an integer when it is one: MongoDB reports whole
// sizes as integers, and a total should not turn into 12.0.
func whole(sum float64) any {
	if sum == math.Trunc(sum) && math.Abs(sum) < 1<<53 {
		return int64(sum)
	}
	return sum
}

// --- get_db_stats ---

type dbStatsInput struct {
	base
	DBName        string `json:"db_name" jsonschema:"Database name."`
	Scale         int64  `json:"scale,omitempty" jsonschema:"Divisor applied to the size fields (dataSize, storageSize, indexSize). avgObjSize and the file-system sizes stay in bytes. Default: 1048576 (megabytes)."`
	TargetPrimary bool   `json:"target_primary,omitempty" jsonschema:"Read the primary instead of a secondary. Default: false."`
}

func addGetDbStats(s *mcp.Server, d *Deps) error {
	return add(s, d, toolSpec{
		name:        ToolGetDbStats,
		title:       "Get database stats",
		description: "Reads dbStats for one database of the deployment that server_name belongs to (routed through mongos for a sharded cluster, otherwise the replica set): collections, views, objects, avgObjSize, dataSize, storageSize, indexes and index sizes, and file-system sizes, plus a per-shard breakdown when routed through mongos. For a while after a chunk migration the shard that gave the chunk away still counts its copy of the documents. A database that does not exist returns exists=false. Read-only.",
		constrain:   constrainScale,
	}, dbStatsChecks, dbStats)
}

func dbStatsChecks(in *dbStatsInput, _ json.RawMessage) callSpec {
	return callSpec{
		check:   func() error { return guard.ValidateDBName(in.DBName) },
		prepare: readPrimary(in.TargetPrimary),
	}
}

func dbStats(c *call, in *dbStatsInput) error {
	// dbStats answers ok with zeros for a database that does not exist.
	exists, err := c.databaseExists(in.DBName)
	if err != nil {
		return err
	}
	if !exists {
		return missingNamespace(c, in.DBName, "")
	}
	doc, err := c.runDoc(in.DBName, bson.D{
		{Key: "dbStats", Value: 1},
		{Key: "scale", Value: scaleOf(in.Scale)},
	})
	if err != nil {
		return err
	}
	c.data = shapeDBStats(doc, scaleOf(in.Scale))
	return nil
}

// databaseExists reports whether the deployment holds a database by that
// name. listDatabases names only the databases that hold data, where dbStats
// and listCollections answer with zeros or with nothing.
func (c *call) databaseExists(db string) (bool, error) {
	listing, err := c.runDoc("admin", bson.D{
		{Key: "listDatabases", Value: 1},
		{Key: "nameOnly", Value: true},
		{Key: "filter", Value: bson.D{{Key: "name", Value: db}}},
	})
	if err != nil {
		return false, err
	}
	return listsDatabase(listing, db), nil
}

// listsDatabase reports whether a listDatabases reply names the database.
func listsDatabase(listing map[string]any, db string) bool {
	for _, item := range bsonjson.Arr(listing, "databases") {
		m, _ := item.(map[string]any)
		if bsonjson.Str(m, "name") == db {
			return true
		}
	}
	return false
}

// shapeDBStats keeps the counters of a dbStats reply. Through mongos the
// reply is merged at the top level and carries one raw document per shard,
// keyed "shard/host": those become per_shard. A replica-set or standalone
// route answers with no raw document, and with no per_shard.
func shapeDBStats(doc map[string]any, scale int64) map[string]any {
	out := map[string]any{"exists": true, "scale": scale}
	pick(out, doc, dbStatFields...)

	raw, _ := doc["raw"].(map[string]any)
	if len(raw) == 0 {
		return out
	}
	perShard := make([]any, 0, len(raw))
	for key, part := range raw {
		m, _ := part.(map[string]any)
		shard, host, _ := strings.Cut(key, "/")
		entry := map[string]any{"shard": shard, "host": host}
		pick(entry, m, dbStatFields...)
		perShard = append(perShard, entry)
	}
	slices.SortFunc(perShard, bySortKey)
	out["per_shard"] = perShard
	return out
}

// --- get_coll_stats ---

type collStatsInput struct {
	base
	DBName         string `json:"db_name" jsonschema:"Database name."`
	CollectionName string `json:"collection_name" jsonschema:"Collection name, without the database."`
	Scale          int64  `json:"scale,omitempty" jsonschema:"Divisor applied to the size fields (size, storageSize, totalIndexSize, indexSizes). avgObjSize stays in bytes. Default: 1048576 (megabytes)."`
	TargetPrimary  bool   `json:"target_primary,omitempty" jsonschema:"Read the primary instead of a secondary. Default: false."`
}

func addGetCollStats(s *mcp.Server, d *Deps) error {
	return add(s, d, toolSpec{
		name:        ToolGetCollStats,
		title:       "Get collection stats",
		description: "Reads $collStats with storageStats for one collection of the deployment that server_name belongs to: count, size, avgObjSize, storageSize, totalIndexSize, per-index indexSizes, nindexes and capped, merged into total and broken down per shard when the collection is sharded. For a while after a chunk migration the shard that gave the chunk away still counts its copy, so total can exceed the collection; countDocuments through mongos is the logical count. A collection that does not exist returns exists=false, never 0 documents. Read-only.",
		constrain:   constrainScale,
	}, collStatsChecks, collStats)
}

func collStatsChecks(in *collStatsInput, _ json.RawMessage) callSpec {
	return callSpec{
		check: func() error {
			if err := guard.ValidateDBName(in.DBName); err != nil {
				return err
			}
			return guard.ValidateCollectionName(in.CollectionName)
		},
		prepare: readPrimary(in.TargetPrimary),
	}
}

func collStats(c *call, in *collStatsInput) error {
	scale := scaleOf(in.Scale)
	var docs []map[string]any
	err := c.eachDoc(in.DBName, mongox.AggregateCmd(in.CollectionName, collStatsPipeline(scale)), func(doc map[string]any) error {
		docs = append(docs, doc)
		return nil
	})
	if err != nil {
		if serverCode(err) == codeNamespaceNotFound {
			return missingNamespace(c, in.DBName, in.CollectionName)
		}
		return err
	}
	c.data = shapeCollStats(docs, scale)
	return nil
}

// shapeCollStats merges the $collStats documents of a collection into one
// total. Through mongos the command answers with one document per shard
// (shard, host, storageStats), not with one shards map, so the per-shard
// documents are summed into total and listed under shards. A replica-set or
// standalone route answers with one document, and with no shards.
//
// avgObjSize is never scaled, so the total is the per-shard average
// weighted by document count.
func shapeCollStats(docs []map[string]any, scale int64) map[string]any {
	out := map[string]any{"exists": true, "scale": scale, "total": map[string]any{}}
	if len(docs) == 0 {
		return out
	}

	sums := map[string]float64{}
	indexSizes := map[string]float64{}
	var count, weighted float64
	shards := make([]any, 0, len(docs))
	for _, doc := range docs {
		stats := bsonjson.Sub(doc, "storageStats")
		entry := map[string]any{}
		pick(entry, stats, collStatFields...)
		if sizes := bsonjson.Sub(stats, "indexSizes"); sizes != nil {
			entry["indexSizes"] = sizes
			for name, size := range sizes {
				indexSizes[name] += number(size)
			}
		}
		if doc["shard"] != nil {
			// Only a reply from mongos says which shard answered.
			entry["shard"], entry["host"] = doc["shard"], doc["host"]
		}
		shards = append(shards, entry)

		// Summed across shards: the counts and the sizes. ns, nindexes and
		// capped are the same on every shard.
		for _, f := range []string{"count", "size", "storageSize", "totalIndexSize"} {
			if v, ok := stats[f]; ok {
				sums[f] += number(v)
			}
		}
		n := number(stats["count"])
		count += n
		weighted += n * number(stats["avgObjSize"])
	}

	total := map[string]any{"ns": docs[0]["ns"]}
	pick(total, bsonjson.Sub(docs[0], "storageStats"), "nindexes", "capped")
	for f, sum := range sums {
		total[f] = whole(sum)
	}
	if count > 0 {
		total["avgObjSize"] = math.Round(weighted/count*100) / 100
	}
	if len(indexSizes) > 0 {
		sizes := map[string]any{}
		for name, sum := range indexSizes {
			sizes[name] = whole(sum)
		}
		total["indexSizes"] = sizes
	}
	out["total"] = total
	if _, sharded := shards[0].(map[string]any)["shard"]; sharded {
		out["shards"] = shards
	}
	return out
}

// --- get_index_stats ---

type indexStatsInput struct {
	base
	DBName         string `json:"db_name" jsonschema:"Database name."`
	CollectionName string `json:"collection_name" jsonschema:"Collection name, without the database."`
	TargetPrimary  bool   `json:"target_primary,omitempty" jsonschema:"Read the primary, strictly, instead of any member that has the collection. Default: false."`
}

func addGetIndexStats(s *mcp.Server, d *Deps) error {
	return add(s, d, toolSpec{
		name:        ToolGetIndexStats,
		title:       "Get index stats",
		description: "Reads $indexStats for one collection of the deployment that server_name belongs to: every index with the operations that used it since its host last restarted, sorted by usage ascending so unused indexes come first. A collection that does not exist returns exists=false. Read-only.",
	}, indexStatsChecks, indexStats)
}

func indexStatsChecks(in *indexStatsInput, _ json.RawMessage) callSpec {
	return callSpec{
		check: func() error {
			if err := guard.ValidateDBName(in.DBName); err != nil {
				return err
			}
			return guard.ValidateCollectionName(in.CollectionName)
		},
		prepare: func(c *call) error {
			// Usage counters are per node, and a secondary only counts its
			// own reads, so the primary is preferred; target_primary makes
			// that strict.
			c.rp = readpref.PrimaryPreferred()
			return readPrimary(in.TargetPrimary)(c)
		},
	}
}

func indexStats(c *call, in *indexStatsInput) error {
	exists, err := c.namespaceExists(in.DBName, in.CollectionName)
	if err != nil {
		return err
	}
	if !exists {
		return missingNamespace(c, in.DBName, in.CollectionName)
	}
	var docs []map[string]any
	err = c.eachDoc(in.DBName, mongox.AggregateCmd(in.CollectionName, bson.A{
		bson.D{{Key: "$indexStats", Value: bson.D{}}},
	}), func(doc map[string]any) error {
		docs = append(docs, doc)
		return nil
	})
	if err != nil {
		return err
	}
	c.data = shapeIndexStats(docs)
	return nil
}

// shapeIndexStats reduces $indexStats documents to the usage of each index
// on each shard that holds it, least used first. An index that was never
// used since its host restarted reports ops 0.
func shapeIndexStats(docs []map[string]any) map[string]any {
	indexes := make([]any, 0, len(docs))
	for _, doc := range docs {
		accesses := bsonjson.Sub(doc, "accesses")
		entry := map[string]any{
			"name":      doc["name"],
			"key":       doc["key"],
			"ops_count": bsonjson.Int(accesses, "ops"),
			"since":     accesses["since"],
		}
		if doc["shard"] != nil {
			entry["shard"] = doc["shard"]
		}
		if v, ok := doc["host"]; ok {
			entry["host"] = v
		}
		indexes = append(indexes, entry)
	}
	slices.SortFunc(indexes, func(a, b any) int {
		x, y := a.(map[string]any), b.(map[string]any)
		if diff := cmp.Compare(bsonjson.Int(x, "ops_count"), bsonjson.Int(y, "ops_count")); diff != 0 {
			return diff
		}
		// Ties break on name and shard, so the order is stable between calls.
		if diff := strings.Compare(bsonjson.Str(x, "name"), bsonjson.Str(y, "name")); diff != 0 {
			return diff
		}
		return strings.Compare(bsonjson.Str(x, "shard"), bsonjson.Str(y, "shard"))
	})
	return map[string]any{"exists": true, "indexes": indexes}
}
