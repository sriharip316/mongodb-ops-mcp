package mongox

import (
	"os"
	"strings"
	"sync"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// Credentials supplies the shared MongoDB service account, per env_tier
// (SPEC.md §4.1, §7.2): MONGO_USERNAME and MONGO_AUTH_SOURCE everywhere,
// MONGO_PASSWORD or MONGO_PASSWORD_FILE by default, and an optional
// MONGO_PASSWORD_<ENV_TIER> override.
//
// A password file is re-read on every use, so a secret manager can rotate
// the password without a restart. Every change bumps one process-wide
// generation; pooled clients are keyed by it, so a rotated password never
// leaves a client that still authenticates with the old one.
type Credentials struct {
	authMechanism        string
	username, authSource string
	password             string
	passwordFile         string
	tierPasswords        map[string]string

	mu         sync.Mutex
	generation uint64
	known      map[string]material // tier → the credential last handed out
}

type material struct {
	cred Credential
	gen  uint64
}

// NewCredentials returns the credential source.
func NewCredentials(authMechanism, username, password, passwordFile, authSource string, tierPasswords map[string]string) *Credentials {
	return &Credentials{
		authMechanism: authMechanism,
		username:      username,
		authSource:    authSource,
		password:      password,
		passwordFile:  passwordFile,
		tierPasswords: tierPasswords,
	}
}

// For returns the credential for a deployment's env_tier and the generation
// it belongs to.
func (c *Credentials) For(tier string) (Credential, uint64, error) {
	var cred Credential
	if c.authMechanism == "MONGODB-X509" {
		cred = Credential{
			AuthMechanism: c.authMechanism,
			Username:      c.username,
			AuthSource:    c.authSource,
		}
	} else if override, ok := c.tierPasswords[tier]; ok {
		// A per-tier override wins over the shared password, so it does not
		// depend on the password file being readable.
		cred = Credential{Username: c.username, Password: override, AuthSource: c.authSource}
	} else {
		password, err := c.readPassword()
		if err != nil {
			return Credential{}, 0, err
		}
		cred = Credential{Username: c.username, Password: password, AuthSource: c.authSource}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	last, known := c.known[tier]
	if known && last.cred == cred {
		return cred, last.gen, nil
	}
	if known {
		// Something changed. One counter serves every tier, and every other
		// tier is forgotten so it is re-checked against the new generation
		// the next time it is used.
		c.generation++
		c.known = nil
	}
	// A tier seen for the first time, or forgotten by a change, joins the
	// current generation with the credential just read. Only a change moves
	// the generation: a tier's first use must not drop the other tiers'
	// clients.
	c.remember(tier, cred)
	return cred, c.generation, nil
}

// remember records the credential of a tier under the current generation.
func (c *Credentials) remember(tier string, cred Credential) {
	if c.known == nil {
		c.known = map[string]material{}
	}
	c.known[tier] = material{cred: cred, gen: c.generation}
}

// Generation returns the current credential generation.
func (c *Credentials) Generation() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.generation
}

// readPassword returns the shared password. With MONGO_PASSWORD_FILE it is
// read from disk every time, so a rotation is picked up without a restart.
// The error never carries file contents.
func (c *Credentials) readPassword() (string, error) {
	if c.passwordFile == "" {
		return c.password, nil
	}
	raw, err := os.ReadFile(c.passwordFile)
	if err != nil {
		return "", envelope.Wrap(err, envelope.InternalError, "cannot read MONGO_PASSWORD_FILE")
	}
	// Secret files conventionally end with a newline; it is not part of the
	// password. Interior whitespace is kept.
	return strings.TrimRight(string(raw), "\r\n"), nil
}
