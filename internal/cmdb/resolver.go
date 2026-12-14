package cmdb

import (
	"context"
	"sync"
	"time"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/metrics"
)

// lookuper is the part of Store the resolver needs; tests substitute it.
type lookuper interface {
	Lookup(ctx context.Context, host string, port int) (*Record, error)
}

// Resolver turns a server_name into a validated Record.
//
// A five-minute TTL cache stands in front of MariaDB so an alert storm
// cannot hammer it (SPEC.md §3). An expired entry is still served at once
// while a single background refresh per server runs (stale-while-revalidate),
// so diagnostics keep working while MariaDB is briefly slow or unavailable.
// Misses are never cached: a server that was just added, or switched back
// on, must be visible on the next call.
type Resolver struct {
	store    lookuper
	validate func(*Record) error
	cache    *cache
	metrics  *metrics.Registry

	// OnChange is called, with no lock held, when a cached record is
	// replaced by a different one or removed. old is the previous form and
	// fresh the new one, or nil when the record was dropped. The owner
	// disconnects the MongoDB clients the old form implied.
	OnChange func(old, fresh *Record)
}

// NewResolver returns a resolver backed by store. validate checks a record
// before it is cached or served.
func NewResolver(store lookuper, validate func(*Record) error, ttl time.Duration, m *metrics.Registry) *Resolver {
	return &Resolver{
		store:    store,
		validate: validate,
		cache:    newCache(ttl),
		metrics:  m,
	}
}

// Resolve normalizes server_name, validates it, and returns its record.
//
// INVALID_ARGUMENT, SERVER_NOT_FOUND and CMDB_DATA_ERROR are never retried
// with the same input; CMDB_UNAVAILABLE means MariaDB could not be read and
// nothing was cached.
func (r *Resolver) Resolve(ctx context.Context, serverName string) (*Record, error) {
	host, port, err := NormalizeServerName(serverName)
	if err != nil {
		return nil, err
	}
	key := cacheKey{host: host, port: port}

	if rec, hit, stale, refreshing := r.cache.get(key); rec != nil {
		if stale && !refreshing && r.cache.startRefresh(key) {
			go r.refresh(key)
		}
		r.metrics.ObserveCMDBLookup(hit, stale)
		return rec, nil
	}

	rec, err := r.fetch(ctx, key)
	r.metrics.ObserveCMDBLookup(false, false)
	return rec, err
}

// fetch loads a record on a cache miss, validates it and caches it.
func (r *Resolver) fetch(ctx context.Context, key cacheKey) (*Record, error) {
	rec, err := r.store.Lookup(ctx, key.host, key.port)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, envelope.Err(envelope.ServerNotFound,
			"server %s:%d is not an active server in the CMDB", key.host, key.port)
	}
	if err := r.validate(rec); err != nil {
		return nil, err
	}
	r.notify(r.cache.put(key, rec), rec)
	return rec, nil
}

// refresh replaces an expired entry in the background. It runs on its own
// context: the caller that triggered it has already been answered.
func (r *Resolver) refresh(key cacheKey) {
	defer r.cache.endRefresh(key)

	// A short bound: MariaDB is the dependency of every tool call.
	ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)
	defer cancel()

	rec, err := r.store.Lookup(ctx, key.host, key.port)
	if err == nil && rec != nil {
		err = r.validate(rec)
	}
	switch {
	case err != nil && !envelope.IsCode(err, envelope.CmdbDataError):
		// MariaDB is unavailable: keep the stale record. The next call
		// triggers a new attempt. (The error is checked first because the
		// store returns a nil record alongside it.)
	case rec == nil, err != nil:
		// The server is gone, or its record no longer holds together:
		// stop serving what was cached.
		r.notify(r.cache.remove(key), nil)
	default:
		r.notify(r.cache.put(key, rec), rec)
	}
}

func (r *Resolver) notify(old, fresh *Record) {
	if old != nil && r.OnChange != nil {
		r.OnChange(old, fresh)
	}
}

// Len returns the number of cached records.
func (r *Resolver) Len() int { return r.cache.len() }

type cacheKey struct {
	host string
	port int
}

type cacheEntry struct {
	rec        *Record
	fetchedAt  time.Time
	refreshing bool
}

// cache is the TTL cache. now is a function so tests can move time.
type cache struct {
	mu      sync.Mutex
	ttl     time.Duration
	now     func() time.Time
	entries map[cacheKey]*cacheEntry
}

func newCache(ttl time.Duration) *cache {
	return &cache{ttl: ttl, now: time.Now, entries: map[cacheKey]*cacheEntry{}}
}

// get returns the cached record, whether it is within the TTL (hit), and
// whether a refresh is already running for it.
func (c *cache) get(key cacheKey) (rec *Record, hit, stale, refreshing bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return nil, false, false, false
	}
	if c.now().Sub(e.fetchedAt) < c.ttl {
		return e.rec, true, false, e.refreshing
	}
	return e.rec, false, true, e.refreshing
}

// startRefresh claims the right to refresh an entry. At most one refresh
// runs per server.
func (c *cache) startRefresh(key cacheKey) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok || e.refreshing {
		return false
	}
	e.refreshing = true
	return true
}

func (c *cache) endRefresh(key cacheKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[key]; ok {
		e.refreshing = false
	}
}

// put stores a freshly fetched record and returns the previous one when it
// differed. An in-flight refresh flag survives, because put may be that
// very refresh.
func (c *cache) put(key cacheKey, rec *Record) (old *Record) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	c.entries[key] = &cacheEntry{rec: rec, fetchedAt: c.now(), refreshing: ok && e.refreshing}
	if ok && *e.rec != *rec {
		return e.rec
	}
	return nil
}

// remove drops an entry and returns its record.
func (c *cache) remove(key cacheKey) *Record {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return nil
	}
	delete(c.entries, key)
	return e.rec
}

func (c *cache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}
