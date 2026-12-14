// Package cmdb resolves a server_name through the MariaDB CMDB (SPEC.md §2)
// and keeps the answers in a short-lived cache so an alert storm cannot
// hammer MariaDB.
package cmdb

import (
	"net"
	"regexp"
	"strconv"
	"strings"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// DefaultPort is the port assumed when server_name carries none.
const DefaultPort = 27017

// hostPattern is the set of hosts a server_name may name. An IPv6 literal
// does not match, so addresses resolve only when they are stored as a
// short name or an FQDN.
var hostPattern = regexp.MustCompile(`^[a-z0-9._-]{1,253}$`)

// NormalizeServerName applies §2.2 step 1: trim whitespace and a trailing
// dot, lower-case, and split an optional :port. The result is what both
// placeholders of the lookup query are bound to.
func NormalizeServerName(name string) (host string, port int, err error) {
	s := strings.ToLower(strings.TrimSpace(name))
	host, portText := s, ""
	if hadPort := strings.Contains(s, ":"); hadPort {
		host, portText, err = net.SplitHostPort(s)
		if err != nil {
			return "", 0, envelope.Err(envelope.InvalidArgument,
				"server_name %q is neither a host nor a host:port", name)
		}
		if portText == "" {
			// A colon promises a port; an absent one is not the default.
			return "", 0, envelope.Err(envelope.InvalidArgument,
				"server_name %q carries a port outside 1-65535", name)
		}
	}
	host = strings.TrimSuffix(host, ".")
	if host == "" {
		return "", 0, envelope.Err(envelope.InvalidArgument, "server_name is required")
	}
	if !hostPattern.MatchString(host) {
		return "", 0, envelope.Err(envelope.InvalidArgument,
			"server_name %q is not a valid host: letters, digits, dots, underscores and hyphens only", name)
	}

	port = DefaultPort
	if portText != "" {
		port, err = strconv.Atoi(portText)
		if err != nil || port < 1 || port > 65535 {
			return "", 0, envelope.Err(envelope.InvalidArgument,
				"server_name %q carries a port outside 1-65535", name)
		}
	}
	return host, port, nil
}
