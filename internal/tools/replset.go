package tools

import (
	"math"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/sriharip316/mongodb-ops-mcp/internal/audit"
	"github.com/sriharip316/mongodb-ops-mcp/internal/bsonjson"
)

type replsetInput struct{ base }

func addGetReplsetStatus(s *mcp.Server, d *Deps) error {
	return add(s, d, toolSpec{
		name:        ToolGetReplsetStatus,
		title:       "Get replica-set status",
		description: "Reads replSetGetStatus from the exact data-bearing member named by server_name: the primary, every member's state and health, and each member's replication lag behind the primary in seconds (lag_seconds). A secondary answers with its own view. Read-only.",
		nodeScoped:  true,
	}, noChecks[replsetInput], replsetStatus)
}

func addGetReplsetConfig(s *mcp.Server, d *Deps) error {
	return add(s, d, toolSpec{
		name:        ToolGetReplsetConfig,
		title:       "Get replica-set config",
		description: "Reads replSetGetConfig from the exact data-bearing member named by server_name: the config version and term, the set's settings (chaining, heartbeat and election timeouts, default write concern) and each member's priority, votes, hidden, secondaryDelaySecs and tags. Read-only.",
		nodeScoped:  true,
	}, noChecks[replsetInput], replsetConfig)
}

func replsetStatus(c *call, _ *replsetInput) error {
	doc, err := c.runDoc("admin", bson.D{{Key: "replSetGetStatus", Value: 1}})
	if err != nil {
		return err
	}
	c.data = shapeReplsetStatus(doc)
	return nil
}

// shapeReplsetStatus reduces a replSetGetStatus reply to what diagnoses a
// replica set: who is primary, and how far each member lags behind it.
//
// The lag is the primary's optimeDate minus the member's. The responding
// node's view of the others is up to one heartbeat interval old, so the
// figure is accurate to about that interval. A delayed member lags by
// design: get_replset_config reports its secondaryDelaySecs.
func shapeReplsetStatus(doc map[string]any) map[string]any {
	members := bsonjson.Arr(doc, "members")

	var primary string
	var primaryOptime time.Time
	havePrimary := false
	for _, item := range members {
		m, _ := item.(map[string]any)
		if m == nil || bsonjson.Str(m, "stateStr") != "PRIMARY" {
			continue
		}
		primary = bsonjson.Str(m, "name")
		if t, ok := bsonjson.ParseTime(bsonjson.Str(m, "optimeDate")); ok {
			primaryOptime, havePrimary = t, true
		}
	}

	out := make([]any, 0, len(members))
	for _, item := range members {
		m, _ := item.(map[string]any)
		if m == nil {
			continue
		}
		entry := map[string]any{
			"id":          m["_id"],
			"name":        m["name"],
			"state":       m["state"],
			"stateStr":    m["stateStr"],
			"health":      m["health"],
			"uptime":      m["uptime"],
			"lag_seconds": memberLag(m, primaryOptime, havePrimary),
		}
		for _, key := range []string{"optimeDate", "syncSourceHost", "lastHeartbeat", "lastHeartbeatMessage"} {
			if v, ok := m[key]; ok {
				entry[key] = v
			}
		}
		out = append(out, entry)
	}

	data := map[string]any{
		"set":     doc["set"],
		"date":    doc["date"],
		"myState": doc["myState"],
		"primary": audit.Nullable(primary),
		"members": out,
	}
	if v, ok := doc["term"]; ok {
		data["term"] = v
	}
	return data
}

// memberLag is the primary's optimeDate minus the member's, in seconds. It
// is null for the primary itself, for arbiters and for members whose health
// is not 1, because for those the difference says nothing about delay.
func memberLag(m map[string]any, primaryOptime time.Time, havePrimary bool) any {
	if !havePrimary || bsonjson.Str(m, "stateStr") == "PRIMARY" || bsonjson.Int(m, "health") != 1 {
		return nil
	}
	optime, ok := bsonjson.ParseTime(bsonjson.Str(m, "optimeDate"))
	if !ok {
		// An arbiter carries no optime.
		return nil
	}
	return math.Round(primaryOptime.Sub(optime).Seconds()*100) / 100
}

func replsetConfig(c *call, _ *replsetInput) error {
	doc, err := c.runDoc("admin", bson.D{{Key: "replSetGetConfig", Value: 1}})
	if err != nil {
		return err
	}
	c.data = shapeReplsetConfig(doc)
	return nil
}

// shapeReplsetConfig reduces a replSetGetConfig reply to the config's
// version and term, its settings and the per-member settings that decide
// elections and lag.
func shapeReplsetConfig(doc map[string]any) map[string]any {
	cfg := bsonjson.Sub(doc, "config")
	members := bsonjson.Arr(cfg, "members")

	out := make([]any, 0, len(members))
	for _, item := range members {
		m, _ := item.(map[string]any)
		if m == nil {
			continue
		}
		tags := m["tags"]
		if tags == nil {
			tags = map[string]any{}
		}
		out = append(out, map[string]any{
			"id":                   m["_id"],
			"host":                 m["host"],
			"arbiter_only":         bsonjson.Bool(m, "arbiterOnly"),
			"priority":             m["priority"],
			"votes":                m["votes"],
			"hidden":               bsonjson.Bool(m, "hidden"),
			"secondary_delay_secs": bsonjson.Int(m, "secondaryDelaySecs"),
			"tags":                 tags,
		})
	}

	data := map[string]any{
		"set":      bsonjson.Str(cfg, "_id"),
		"version":  cfg["version"],
		"settings": rsSettings(bsonjson.Sub(cfg, "settings")),
		"members":  out,
	}
	if v, ok := cfg["term"]; ok {
		data["term"] = v
	}
	return data
}

// rsSettingKeys renames the settings document's fields for the envelope.
var rsSettingKeys = map[string]string{
	"chainingAllowed":            "chaining_allowed",
	"heartbeatIntervalMillis":    "heartbeat_interval_ms",
	"heartbeatTimeoutSecs":       "heartbeat_timeout_secs",
	"electionTimeoutMillis":      "election_timeout_ms",
	"catchUpTimeoutMillis":       "catchup_timeout_ms",
	"catchUpTakeoverDelayMillis": "catchup_takeover_delay_ms",
}

func rsSettings(settings map[string]any) map[string]any {
	out := map[string]any{}
	for from, to := range rsSettingKeys {
		if v, ok := settings[from]; ok {
			out[to] = v
		}
	}
	if v, ok := settings["getLastErrorDefaults"]; ok {
		out["default_write_concern"] = v
	}
	return out
}
