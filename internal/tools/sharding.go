package tools

import (
	"encoding/json"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sriharip316/mongodb-ops-mcp/internal/audit"
	"github.com/sriharip316/mongodb-ops-mcp/internal/bsonjson"
	"github.com/sriharip316/mongodb-ops-mcp/internal/guard"
	"github.com/sriharip316/mongodb-ops-mcp/internal/mongox"
)

type shardingInput struct {
	base
	TargetPrimary bool `json:"target_primary,omitempty" jsonschema:"Read the config collections from the config server primary instead of a secondary (balancerStatus always queries the primary). Default: false."`
}

func addGetShardingOverview(s *mcp.Server, d *Deps) error {
	return add(s, d, toolSpec{
		name:  ToolGetShardingOverview,
		title: "Get sharding overview",
		// deployment-scoped: the record's route is the mongos list.
		description: "Reads the sharded cluster that server_name belongs to through its mongos: the shards and their tags, the balancer state, the mongos processes with their versions and last-ping age, and each database's primary shard and number of sharded collections. Read-only. The node named must be a mongos.",
	}, shardingChecks, shardingOverview)
}

func shardingChecks(in *shardingInput, _ json.RawMessage) callSpec {
	return callSpec{prepare: readPrimary(in.TargetPrimary)}
}

func shardingOverview(c *call, _ *shardingInput) error {
	balancer, err := c.runDoc("admin", bson.D{{Key: "balancerStatus", Value: 1}})
	if err != nil {
		return err
	}

	var shards []any
	err = c.eachDoc("config", mongox.FindCmd{Coll: "shards"}.Cmd(), func(doc map[string]any) error {
		entry := map[string]any{
			"name": doc["_id"],
			"host": doc["host"],
			"tags": orEmpty(doc["tags"]),
		}
		if state, ok := doc["state"]; ok {
			// config.shards carries no state on 9.0.
			entry["state"] = state
		}
		shards = append(shards, entry)
		return nil
	})
	if err != nil {
		return err
	}

	// Sharded-collection counts come from config.collections: the
	// partitioned flag of config.databases is not maintained on 7.0 and is
	// absent on 8.0 and later. Only the namespace is fetched; the count is
	// all the overview reports.
	sharded := map[string]int{}
	total := 0
	err = c.eachDoc("config", mongox.FindCmd{
		Coll:       "collections",
		Projection: bson.D{{Key: "_id", Value: 1}, {Key: "dropped", Value: 1}},
	}.Cmd(), func(doc map[string]any) error {
		if bsonjson.Bool(doc, "dropped") {
			return nil
		}
		ns := bsonjson.Str(doc, "_id")
		db, _, _ := strings.Cut(ns, ".")
		sharded[db]++
		total++
		return nil
	})
	if err != nil {
		return err
	}

	var databases []any
	seen := map[string]bool{}
	err = c.eachDoc("config", mongox.FindCmd{
		Coll:       "databases",
		Projection: bson.D{{Key: "_id", Value: 1}, {Key: "primary", Value: 1}},
	}.Cmd(), func(doc map[string]any) error {
		name := bsonjson.Str(doc, "_id")
		seen[name] = true
		databases = append(databases, map[string]any{
			"name":                name,
			"primary":             audit.Nullable(bsonjson.Str(doc, "primary")),
			"sharded_collections": sharded[name],
		})
		return nil
	})
	if err != nil {
		return err
	}
	// A database that holds sharded collections but has no entry of its own
	// still counts.
	for db, n := range sharded {
		if !seen[db] {
			databases = append(databases, map[string]any{
				"name":                db,
				"primary":             nil,
				"sharded_collections": n,
			})
		}
	}
	slices.SortFunc(databases, bySortKey)

	// config.mongos.ping is a date on the config servers' clock, so its age
	// is measured against the clock the mongos reported in hello rather
	// than against this process's.
	now := c.hello.Now()
	if now.IsZero() {
		now = time.Now()
	}
	var mongoses []any
	err = c.eachDoc("config", mongox.FindCmd{
		Coll:       "mongos",
		Projection: bson.D{{Key: "_id", Value: 1}, {Key: "mongoVersion", Value: 1}, {Key: "ping", Value: 1}, {Key: "up", Value: 1}},
	}.Cmd(), func(doc map[string]any) error {
		entry := map[string]any{
			"host":    doc["_id"],
			"version": doc["mongoVersion"],
			"up":      doc["up"],
		}
		if ping, ok := bsonjson.ParseTime(bsonjson.Str(doc, "ping")); ok {
			entry["last_ping_seconds"] = math.Round(now.Sub(ping).Seconds()*10) / 10
		}
		mongoses = append(mongoses, entry)
		return nil
	})
	if err != nil {
		return err
	}

	c.data = map[string]any{
		"balancer": map[string]any{
			"mode":                balancer["mode"],
			"in_balancer_round":   balancer["inBalancerRound"],
			"num_balancer_rounds": balancer["numBalancerRounds"],
		},
		"shards":              list(shards),
		"databases":           list(databases),
		"sharded_collections": total,
		"mongos":              list(mongoses),
	}
	return nil
}

type chunkDistInput struct {
	base
	Namespace          string `json:"namespace" jsonschema:"Sharded collection, written as db.collection."`
	TargetPrimary      bool   `json:"target_primary,omitempty" jsonschema:"Read the config server primary instead of a secondary. Default: false."`
	IncludeChunkRanges bool   `json:"include_chunk_ranges,omitempty" jsonschema:"Also return the min and max of each chunk, up to max_ranges. Default: false."`
	OnlyJumboChunks    bool   `json:"only_jumbo_chunks,omitempty" jsonschema:"Count only jumbo chunks, and list only jumbo ranges. Default: false."`
	MaxRanges          int    `json:"max_ranges,omitempty" jsonschema:"Most chunk ranges to return when include_chunk_ranges is true. Default: 50."`
}

func addGetCollectionChunkDistribution(s *mcp.Server, d *Deps) error {
	return add(s, d, toolSpec{
		name:        ToolGetCollectionChunkDist,
		title:       "Get collection chunk distribution",
		dropOrder:   []string{"chunk_ranges"},
		description: "Reads how the chunks of one sharded collection are spread over the shards of the cluster that server_name belongs to, through its mongos: the shard key, per-shard chunk and jumbo counts with percentages, the zone tag ranges, and optionally the chunk ranges. A collection that is not sharded returns sharded=false. Read-only. The node named must be a mongos.",
		constrain: func(s *jsonschema.Schema) {
			setMaxLen(s, "namespace", 320)
			setInt(s, "max_ranges", 1, int64(d.MaxChunkRanges))
		},
	}, chunkChecks, chunkDistribution)
}

func chunkChecks(in *chunkDistInput, _ json.RawMessage) callSpec {
	return callSpec{
		check: func() error {
			_, _, err := guard.SplitNamespace(in.Namespace)
			return err
		},
		prepare: readPrimary(in.TargetPrimary),
	}
}

// shardedCollection is a config.collections entry. Only the namespace and
// the UUID are looked up: on 7.0 and later config.chunks carries uuid and
// no ns, so the chunks are found through it.
type shardedCollection struct {
	ID     string      `bson:"_id"`
	UUID   bson.Binary `bson:"uuid"`
	Key    bson.D      `bson:"key"`
	Unique bool        `bson:"unique"`
}

func chunkDistribution(c *call, in *chunkDistInput) error {
	var coll shardedCollection
	err := c.eachRaw("config", mongox.FindCmd{
		Coll:   "collections",
		Filter: bson.D{{Key: "_id", Value: in.Namespace}},
	}.Cmd(), func(raw bson.Raw) error {
		if coll.ID == "" {
			return bson.Unmarshal(raw, &coll)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if coll.ID == "" {
		c.warn("%s is not a sharded collection: config.collections has no entry for it", in.Namespace)
		c.data = map[string]any{"namespace": in.Namespace, "sharded": false}
		return nil
	}

	// One round trip per shard and jumbo state, rather than one document
	// per chunk: the counts come from a $group on the chunks.
	match := bson.D{{Key: "uuid", Value: coll.UUID}}
	if in.OnlyJumboChunks {
		match = append(match, bson.E{Key: "jumbo", Value: true})
	}
	counts := mongox.AggregateCmd("chunks", bson.A{
		bson.D{{Key: "$match", Value: match}},
		bson.D{{Key: "$group", Value: bson.D{
			// A chunk carries jumbo only when it is jumbo.
			{Key: "_id", Value: bson.D{
				{Key: "shard", Value: "$shard"},
				{Key: "jumbo", Value: bson.D{{Key: "$ifNull", Value: bson.A{"$jumbo", false}}}},
			}},
			{Key: "n", Value: bson.D{{Key: "$sum", Value: 1}}},
		}}},
	})
	var groups []chunkGroup
	err = c.eachDoc("config", counts, func(doc map[string]any) error {
		id := bsonjson.Sub(doc, "_id")
		groups = append(groups, chunkGroup{
			shard: bsonjson.Str(id, "shard"),
			jumbo: bsonjson.Bool(id, "jumbo"),
			n:     int(bsonjson.Int(doc, "n")),
		})
		return nil
	})
	if err != nil {
		return err
	}

	var zones []any
	err = c.eachDoc("config", mongox.FindCmd{
		Coll:       "tags",
		Filter:     bson.D{{Key: "ns", Value: in.Namespace}},
		Projection: bson.D{{Key: "_id", Value: 0}, {Key: "tag", Value: 1}, {Key: "min", Value: 1}, {Key: "max", Value: 1}},
	}.Cmd(), func(doc map[string]any) error {
		zones = append(zones, map[string]any{
			"zone": doc["tag"],
			"min":  doc["min"],
			"max":  doc["max"],
		})
		return nil
	})
	if err != nil {
		return err
	}

	c.data = shapeChunkDistribution(in.Namespace, coll, groups)
	c.data["zones"] = list(zones)
	if in.IncludeChunkRanges {
		ranges, err := c.chunkRanges(match, in)
		if err != nil {
			return err
		}
		c.data["chunk_ranges"] = list(ranges)
	}
	return nil
}

// chunkGroup is one row of the count aggregation: the chunks one shard
// holds in one jumbo state.
type chunkGroup struct {
	shard string
	jumbo bool
	n     int
}

// defaultMaxRanges is the default of max_ranges (SPEC.md §5.3).
const defaultMaxRanges = 50

// shapeChunkDistribution summarizes a sharded collection's chunks per
// shard. Every shard that holds a chunk gets an entry, with its share of
// the collection in percent.
func shapeChunkDistribution(ns string, coll shardedCollection, groups []chunkGroup) map[string]any {
	type tally struct{ chunks, jumbo int }
	byShard := map[string]*tally{}
	total, jumbo := 0, 0
	for _, g := range groups {
		t := byShard[g.shard]
		if t == nil {
			t = &tally{}
			byShard[g.shard] = t
		}
		t.chunks += g.n
		total += g.n
		if g.jumbo {
			t.jumbo += g.n
			jumbo += g.n
		}
	}

	shards := make([]any, 0, len(byShard))
	for name, t := range byShard {
		shards = append(shards, map[string]any{
			"shard":        name,
			"chunks":       t.chunks,
			"jumbo_chunks": t.jumbo,
			"percent":      percent(t.chunks, total),
		})
	}
	slices.SortFunc(shards, bySortKey)

	return map[string]any{
		"namespace":    ns,
		"sharded":      true,
		"uuid":         bsonjson.Value(coll.UUID),
		"key":          bsonjson.Value(coll.Key),
		"unique":       coll.Unique,
		"total_chunks": total,
		"jumbo_chunks": jumbo,
		"shards":       shards,
	}
}

// chunkRanges lists the min and max of the collection's chunks in key
// order. The limit is the find's, so the server stops there and no more
// than max_ranges documents travel.
func (c *call) chunkRanges(match bson.D, in *chunkDistInput) ([]any, error) {
	limit := in.MaxRanges
	if limit == 0 {
		limit = defaultMaxRanges
	}
	var ranges []any
	err := c.eachDoc("config", mongox.FindCmd{
		Coll:   "chunks",
		Filter: match,
		Sort:   bson.D{{Key: "min", Value: 1}},
		Projection: bson.D{
			{Key: "_id", Value: 0},
			{Key: "min", Value: 1},
			{Key: "max", Value: 1},
			{Key: "shard", Value: 1},
			{Key: "jumbo", Value: 1},
		},
		Limit: int32(min(limit, c.d.MaxChunkRanges)),
	}.Cmd(), func(doc map[string]any) error {
		ranges = append(ranges, map[string]any{
			"min":   doc["min"],
			"max":   doc["max"],
			"shard": doc["shard"],
			"jumbo": bsonjson.Bool(doc, "jumbo"),
		})
		return nil
	})
	return ranges, err
}

// percent is part's share of total, rounded to one decimal.
func percent(part, total int) float64 {
	if total == 0 {
		return 0
	}
	return math.Round(float64(part)/float64(total)*1000) / 10
}

// bySortKey orders two list entries by their name, or by their shard when
// the entry has no name.
func bySortKey(a, b any) int {
	return strings.Compare(sortKey(a), sortKey(b))
}

func sortKey(entry any) string {
	m, _ := entry.(map[string]any)
	if name := bsonjson.Str(m, "name"); name != "" {
		return name
	}
	return bsonjson.Str(m, "shard")
}

// orEmpty keeps a missing list out of the envelope as [] rather than null.
func orEmpty(v any) any {
	if v == nil {
		return []any{}
	}
	return v
}
