package tools

import "github.com/modelcontextprotocol/go-sdk/mcp"

type topologyInput struct{ base }

func addResolveServerTopology(s *mcp.Server, d *Deps) error {
	return add(s, d, toolSpec{
		name:        ToolResolveServerTopology,
		title:       "Resolve server topology",
		description: "Resolves a server_name through the CMDB and asks the node itself (hello) for its live role, its replica-set peers and the diagnostic tools it can serve. Works on every node type, arbiters included. Call it first when the node's type or role is unknown.",
		nodeScoped:  true,
	}, noChecks[topologyInput], resolveTopology)
}

// resolveTopology reports what the CMDB knows about the node and what the
// node says about itself. hello has already run: it is the pipeline's version
// gate and, here, the whole point of the tool.
func resolveTopology(c *call, _ *topologyInput) error {
	rec, h := c.rec, c.hello
	server := map[string]any{
		"name":             rec.ServerName,
		"fqdn":             rec.FQDN,
		"port":             rec.Port,
		"node_type":        rec.NodeType,
		"role":             c.role,
		"max_wire_version": h.MaxWireVersion,
	}
	if rec.RSName != "" {
		server["rs_name"] = rec.RSName
		server["rs_role"] = rec.RSRole
	}
	if h.Me != "" {
		server["me"] = h.Me
	}

	// A node that answers for another set than the CMDB lists is a CMDB
	// fault every later tool would route on, so it is called out.
	if rec.RSName != "" {
		switch {
		case h.SetName == "":
			c.warn("the CMDB lists %s as a member of replica set %s, but the node reports no replica set", rec.FQDN, rec.RSName)
		case h.SetName != rec.RSName:
			c.warn("the CMDB lists %s in replica set %s, but the node reports set %s", rec.FQDN, rec.RSName, h.SetName)
		}
	}

	c.data = map[string]any{
		"server": server,
		"deployment": map[string]any{
			"name": rec.DeploymentName,
			"mode": rec.DeploymentMode,
			// The tier decides which credential is used and which guardrails
			// apply to an explain.
			"env_tier": rec.EnvTier,
		},
		"available_tools": list(toAny(AvailableTools(rec))),
	}
	if h.SetName != "" {
		c.data["peers"] = map[string]any{
			"set":      h.SetName,
			"primary":  nullable(h.Primary),
			"hosts":    list(toAny(h.Hosts)),
			"passives": list(toAny(h.Passives)),
			"arbiters": list(toAny(h.Arbiters)),
		}
	}
	return nil
}

// toAny converts a string slice for an envelope.
func toAny(ss []string) []any {
	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}

// nullable keeps an empty string out of the envelope: a set without a
// primary reports null, not "".
func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}
