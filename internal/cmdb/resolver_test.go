package cmdb

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/metrics"
)

// fakeLookup stands in for the Store.
type fakeLookup struct {
	mu    sync.Mutex
	rec   *Record
	err   error
	calls int
	// gate, when set, holds the next call open until it is closed. It lets
	// a test observe a background refresh in progress.
	gate chan struct{}
}

func (f *fakeLookup) Lookup(ctx context.Context, _ string, _ int) (*Record, error) {
	f.mu.Lock()
	f.calls++
	gate := f.gate
	f.gate = nil
	f.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
		}
	}
	// Read the answer only once the gate is open, so a test can change it
	// while the call is held.
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rec, f.err
}

func (f *fakeLookup) set(rec *Record, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rec, f.err = rec, err
}

func (f *fakeLookup) setGate() chan struct{} {
	gate := make(chan struct{})
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gate = gate
	return gate
}

func (f *fakeLookup) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// fakeClock is read by the refresh goroutine, so it is locked.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

const ttl = time.Minute

func newResolver(f *fakeLookup, clk *fakeClock) *Resolver {
	r := NewResolver(f, func(rec *Record) error { return rec.Validate("admin") }, ttl, metrics.New("test", time.Now()))
	r.cache.now = clk.now
	return r
}

func newFake(rec *Record, err error) (*fakeLookup, *fakeClock) {
	return &fakeLookup{rec: rec, err: err}, &fakeClock{t: time.Unix(1_700_000_000, 0)}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestResolverCachesWithinTheTTL(t *testing.T) {
	f, clk := newFake(rsMember(), nil)
	r := newResolver(f, clk)

	for range 5 {
		rec, err := r.Resolve(t.Context(), "Mongo-A:27018")
		if err != nil || rec != f.rec {
			t.Fatalf("Resolve = %v, %v; want the store's record", rec, err)
		}
	}
	if got := f.callCount(); got != 1 {
		t.Errorf("store calls = %d, want 1: an alert storm must not reach MariaDB", got)
	}
	if r.cache.len() != 1 {
		t.Errorf("Len = %d, want 1", r.cache.len())
	}
}

func TestResolverServesStaleWhileOneRefreshRuns(t *testing.T) {
	f, clk := newFake(rsMember(), nil)
	r := newResolver(f, clk)
	if _, err := r.Resolve(t.Context(), "mongo-a:27018"); err != nil {
		t.Fatal(err)
	}

	// Past the TTL every caller is answered at once with the stale record,
	// while exactly one refresh runs in the background.
	clk.advance(ttl + time.Second)
	gate := f.setGate()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			started := time.Now()
			rec, err := r.Resolve(t.Context(), "mongo-a:27018")
			if err != nil || rec != f.rec {
				t.Errorf("Resolve = %v, %v; want the stale record", rec, err)
			}
			// The caller must not wait for the refresh.
			if time.Since(started) > 500*time.Millisecond {
				t.Error("Resolve blocked on the background refresh")
			}
		})
	}
	wg.Wait()
	waitFor(t, "the background refresh to start", func() bool { return f.callCount() == 2 })

	// The refresh is held open; further calls must not start another.
	for range 5 {
		if _, err := r.Resolve(t.Context(), "mongo-a:27018"); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.callCount(); got != 2 {
		t.Errorf("store calls = %d, want 2: only one refresh may run per server", got)
	}

	fresh := with(rsMember(), func(rec *Record) { rec.EnvTier = "staging" })
	f.set(fresh, nil)
	close(gate)
	waitFor(t, "the refreshed record to be cached", func() bool {
		rec, err := r.Resolve(t.Context(), "mongo-a:27018")
		return err == nil && rec == fresh
	})
}

func TestResolverDropsAServerThatDisappeared(t *testing.T) {
	f, clk := newFake(rsMember(), nil)
	r := newResolver(f, clk)
	if _, err := r.Resolve(t.Context(), "mongo-a:27018"); err != nil {
		t.Fatal(err)
	}

	clk.advance(ttl + time.Second)
	f.set(nil, nil)
	if _, err := r.Resolve(t.Context(), "mongo-a:27018"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the record to be dropped", func() bool { return r.cache.len() == 0 })

	_, err := r.Resolve(t.Context(), "mongo-a:27018")
	if !isCode(err, envelope.ServerNotFound) {
		t.Errorf("after the server went away: err = %v, want SERVER_NOT_FOUND", err)
	}
}

func TestResolverDropsARecordThatBecameInconsistent(t *testing.T) {
	f, clk := newFake(rsMember(), nil)
	r := newResolver(f, clk)
	if _, err := r.Resolve(t.Context(), "mongo-a:27018"); err != nil {
		t.Fatal(err)
	}

	clk.advance(ttl + time.Second)
	f.set(with(rsMember(), func(rec *Record) { rec.RSURI = "" }), nil)
	if _, err := r.Resolve(t.Context(), "mongo-a:27018"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the record to be dropped", func() bool { return r.cache.len() == 0 })

	f.set(with(rsMember(), func(rec *Record) { rec.RSURI = "" }), nil)
	if _, err := r.Resolve(t.Context(), "mongo-a:27018"); !isCode(err, envelope.CmdbDataError) {
		t.Errorf("err = %v, want CMDB_DATA_ERROR for a record that no longer holds together", err)
	}
}

func TestResolverKeepsTheStaleRecordWhileTheCMDBIsUnavailable(t *testing.T) {
	f, clk := newFake(rsMember(), nil)
	r := newResolver(f, clk)
	if _, err := r.Resolve(t.Context(), "mongo-a:27018"); err != nil {
		t.Fatal(err)
	}

	clk.advance(ttl + time.Second)
	f.set(nil, envelope.Err(envelope.CmdbUnavailable, "down"))
	if _, err := r.Resolve(t.Context(), "mongo-a:27018"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the failed refresh to finish", func() bool { return f.callCount() == 2 })
	// Wait until the refresh flag is released, then a further call must
	// still be served from the cache and try another refresh.
	waitFor(t, "a third store call", func() bool {
		rec, err := r.Resolve(t.Context(), "mongo-a:27018")
		return err == nil && rec != nil && f.callCount() >= 3
	})
	if r.cache.len() != 1 {
		t.Errorf("Len = %d, want 1: an unavailable CMDB must not empty the cache", r.cache.len())
	}
}

func TestResolverNotifiesWhenARecordChanges(t *testing.T) {
	f, clk := newFake(rsMember(), nil)
	r := newResolver(f, clk)
	changed := make(chan *Record, 4)
	r.OnChange = func(old, _ *Record) { changed <- old }

	if _, err := r.Resolve(t.Context(), "mongo-a:27018"); err != nil {
		t.Fatal(err)
	}

	// An identical refresh changes nothing.
	clk.advance(ttl + time.Second)
	if _, err := r.Resolve(t.Context(), "mongo-a:27018"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the identical refresh to finish", func() bool { return f.callCount() == 2 })
	select {
	case old := <-changed:
		t.Fatalf("OnChange called for an unchanged record: %+v", old)
	case <-time.After(50 * time.Millisecond):
	}

	// A different record reports the previous form.
	clk.advance(ttl + time.Second)
	f.set(with(rsMember(), func(rec *Record) {
		rec.Port = 27019
		rec.DirectURI = "mongodb://mongo-a.corp.local:27019/?directConnection=true&authSource=admin"
	}), nil)
	if _, err := r.Resolve(t.Context(), "mongo-a:27018"); err != nil {
		t.Fatal(err)
	}
	select {
	case old := <-changed:
		if old == nil || old.Port != 27018 || strings.Contains(old.DirectURI, "27019") {
			t.Errorf("OnChange got %+v, want the previous form of the record", old)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnChange was not called for a changed record")
	}
}

func TestResolverRejectsInvalidNamesWithoutALookup(t *testing.T) {
	f, clk := newFake(rsMember(), nil)
	r := newResolver(f, clk)

	_, err := r.Resolve(t.Context(), "mongo/a")
	if !isCode(err, envelope.InvalidArgument) {
		t.Errorf("err = %v, want INVALID_ARGUMENT", err)
	}
	if f.callCount() != 0 {
		t.Error("an invalid name reached the CMDB")
	}
}

func TestResolverDoesNotCacheFailures(t *testing.T) {
	f, clk := newFake(nil, envelope.Err(envelope.CmdbUnavailable, "down"))
	r := newResolver(f, clk)

	for range 3 {
		_, err := r.Resolve(t.Context(), "mongo-a:27018")
		if !isCode(err, envelope.CmdbUnavailable) {
			t.Fatalf("err = %v, want CMDB_UNAVAILABLE", err)
		}
	}
	if r.cache.len() != 0 || f.callCount() != 3 {
		t.Errorf("Len = %d, calls = %d; an unavailable CMDB must be retried, not cached", r.cache.len(), f.callCount())
	}

	f.set(with(rsMember(), func(rec *Record) { rec.NodeType = "mongod2" }), nil)
	if _, err := r.Resolve(t.Context(), "mongo-a:27018"); !isCode(err, envelope.CmdbDataError) {
		t.Errorf("err = %v, want CMDB_DATA_ERROR", err)
	}
	if r.cache.len() != 0 {
		t.Error("an inconsistent record was cached")
	}

	f.set(nil, nil)
	if _, err := r.Resolve(t.Context(), "mongo-a:27018"); !isCode(err, envelope.ServerNotFound) {
		t.Errorf("err = %v, want SERVER_NOT_FOUND", err)
	}
	if r.cache.len() != 0 {
		t.Error("a miss was cached")
	}
}

func TestResolverPassesTheStoreErrorThrough(t *testing.T) {
	// The Store maps driver errors to standard codes; the resolver adds
	// nothing, so whatever the store returns reaches the caller unchanged.
	cause := errors.New("raw driver failure")
	f, clk := newFake(nil, cause)
	r := newResolver(f, clk)

	_, err := r.Resolve(t.Context(), "mongo-a:27018")
	if !errors.Is(err, cause) {
		t.Errorf("err = %v, want the store's error passed through", err)
	}
}
