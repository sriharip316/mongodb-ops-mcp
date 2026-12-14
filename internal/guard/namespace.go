package guard

import (
	"regexp"
	"strings"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// The namespace rules of SPEC.md §4.2.
var (
	dbNamePattern          = regexp.MustCompile(`^[A-Za-z0-9_-]{1,63}$`)
	collectionPattern      = regexp.MustCompile(`^[^$\x00 ]{1,235}$`)
	systemCollectionPrefix = "system."
)

// ValidateDBName checks a database name.
func ValidateDBName(db string) error {
	if !dbNamePattern.MatchString(db) {
		return envelope.Err(envelope.InvalidArgument,
			"db_name %q is not valid: 1-63 characters from letters, digits, _ and -", db)
	}
	return nil
}

// IsSystemCollection reports whether the name is that of an internal
// system.* collection. The check is case-sensitive: System.users is a user
// collection.
func IsSystemCollection(coll string) bool {
	return strings.HasPrefix(coll, systemCollectionPrefix)
}

// ValidateCollectionName checks a collection name. system.* collections are
// rejected: they hold internal state, not user data.
func ValidateCollectionName(coll string) error {
	if IsSystemCollection(coll) {
		return envelope.Err(envelope.InvalidArgument, "system collections such as %q are not inspectable", coll)
	}
	if !collectionPattern.MatchString(coll) {
		return envelope.Err(envelope.InvalidArgument,
			"collection_name %q is not valid: 1-235 characters without $, NUL or spaces", coll)
	}
	return nil
}

// SplitNamespace splits "db.collection" at the first dot, because collection
// names may contain dots, and validates both halves.
func SplitNamespace(ns string) (db, coll string, err error) {
	before, after, ok := strings.Cut(ns, ".")
	if !ok {
		return "", "", envelope.Err(envelope.InvalidArgument,
			"namespace %q must be written as db.collection", ns)
	}
	db, coll = before, after
	if err := ValidateDBName(db); err != nil {
		return "", "", err
	}
	if err := ValidateCollectionName(coll); err != nil {
		return "", "", err
	}
	return db, coll, nil
}
