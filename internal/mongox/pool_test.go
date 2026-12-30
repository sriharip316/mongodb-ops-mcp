package mongox

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/metrics"
)

// fakeDriver records the clients the pool connects and disconnects. The
// clients are empty tokens: nothing in these tests runs a command.
type fakeDriver struct {
	connectErr   error
	mu           sync.Mutex
	connected    []*mongo.Client
	disconnected []*mongo.Client
	connectCalls atomic.Int64
}

func (f *fakeDriver) disconnectCount(c *mongo.Client) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, d := range f.disconnected {
		if d == c {
			n++
		}
	}
	return n
}

// live returns the connected clients that were never disconnected.
func (f *fakeDriver) live() []*mongo.Client {
	f.mu.Lock()
	defer f.mu.Unlock()
	gone := map[*mongo.Client]bool{}
	for _, d := range f.disconnected {
		gone[d] = true
	}
	var out []*mongo.Client
	for _, c := range f.connected {
		if !gone[c] {
			out = append(out, c)
		}
	}
	return out
}

func newFakePool(t *testing.T, capacity int) (*Pool, *fakeDriver) {
	t.Helper()
	fd := &fakeDriver{}
	oldConnect, oldDisconnect := connectClient, disconnectClient
	t.Cleanup(func() { connectClient, disconnectClient = oldConnect, oldDisconnect })
	connectClient = func(*options.ClientOptions) (*mongo.Client, error) {
		fd.connectCalls.Add(1)
		if fd.connectErr != nil {
			return nil, fd.connectErr
		}
		c := &mongo.Client{}
		fd.mu.Lock()
		fd.connected = append(fd.connected, c)
		fd.mu.Unlock()
		return c, nil
	}
	disconnectClient = func(c *mongo.Client) error {
		fd.mu.Lock()
		fd.disconnected = append(fd.disconnected, c)
		fd.mu.Unlock()
		return nil
	}
	return NewPool(capacity, metrics.New("test", time.Now())), fd
}

func buildOK() (*options.ClientOptions, error) { return options.Client(), nil }

func acquire(t *testing.T, p *Pool, k Key) *Handle {
	t.Helper()
	h, err := p.Acquire(k, buildOK)
	if err != nil {
		t.Fatalf("Acquire(%s): %v", k.URI, err)
	}
	return h
}

func TestPoolReusesAClientPerKey(t *testing.T) {
	p, fd := newFakePool(t, 50)
	k := Key{URI: "mongodb://a", CredentialGen: 1, Direct: true}

	h1 := acquire(t, p, k)
	h2 := acquire(t, p, k)
	if h1.Client() != h2.Client() {
		t.Error("the same key produced two clients")
	}
	// Different credentials or a different mode are different clients.
	other := acquire(t, p, Key{URI: "mongodb://a", CredentialGen: 2, Direct: true})
	if other.Client() == h1.Client() {
		t.Error("a new credential generation reused the old client")
	}
	mode := acquire(t, p, Key{URI: "mongodb://a", CredentialGen: 1, Direct: false})
	if mode.Client() == h1.Client() {
		t.Error("a direct and a deployment route shared one client")
	}
	tier := acquire(t, p, Key{URI: "mongodb://a", EnvTier: "staging", CredentialGen: 1, Direct: true})
	if tier.Client() == h1.Client() {
		t.Error("two env tiers shared one client")
	}
	if n := fd.connectCalls.Load(); n != 4 {
		t.Errorf("connect calls = %d, want 4", n)
	}
	if p.Len() != 4 {
		t.Errorf("Len = %d, want 4", p.Len())
	}
}

func TestPoolEvictsTheLeastRecentlyUsedOverCapacity(t *testing.T) {
	p, fd := newFakePool(t, 2)
	a := acquire(t, p, Key{URI: "mongodb://a"})
	b := acquire(t, p, Key{URI: "mongodb://b"})
	b.Release()
	a.Release()

	// Touching a makes b the least recently used.
	acquire(t, p, Key{URI: "mongodb://a"}).Release()
	c := acquire(t, p, Key{URI: "mongodb://c"})

	if p.Len() != 2 {
		t.Fatalf("Len = %d, want the capacity of 2", p.Len())
	}
	if fd.disconnectCount(b.Client()) != 1 {
		t.Error("the least recently used client was not disconnected on eviction")
	}
	if fd.disconnectCount(a.Client()) != 0 || fd.disconnectCount(c.Client()) != 0 {
		t.Error("a client that is still pooled was disconnected")
	}
}

func TestPoolKeepsAnEvictedClientAliveUntilReleased(t *testing.T) {
	p, fd := newFakePool(t, 1)
	held := acquire(t, p, Key{URI: "mongodb://a"})

	// Filling the pool evicts a, but a handle still holds it.
	next := acquire(t, p, Key{URI: "mongodb://b"})
	if fd.disconnectCount(held.Client()) != 0 {
		t.Fatal("a client in use was disconnected: an in-flight command would be cut short")
	}

	held.Release()
	if fd.disconnectCount(held.Client()) != 1 {
		t.Error("the evicted client was not disconnected once its last handle was released")
	}
	held.Release() // a second release must be harmless
	if fd.disconnectCount(held.Client()) != 1 {
		t.Error("the client was disconnected twice")
	}
	next.Release()
}

func TestPoolEvictDisconnectsOnlyTheNamedKeys(t *testing.T) {
	p, fd := newFakePool(t, 10)
	a := acquire(t, p, Key{URI: "mongodb://a"})
	b := acquire(t, p, Key{URI: "mongodb://b"})
	a.Release()
	b.Release()

	p.Evict(Key{URI: "mongodb://a"}, Key{URI: "missing"})

	if fd.disconnectCount(a.Client()) != 1 || fd.disconnectCount(b.Client()) != 0 {
		t.Error("Evict did not disconnect exactly the named client")
	}
	if p.Len() != 1 {
		t.Errorf("Len = %d, want 1", p.Len())
	}
}

func TestPoolKeepGenerationDropsOlderCredentials(t *testing.T) {
	p, fd := newFakePool(t, 10)
	old1 := acquire(t, p, Key{URI: "mongodb://a", CredentialGen: 3})
	old2 := acquire(t, p, Key{URI: "mongodb://b", CredentialGen: 3})
	cur := acquire(t, p, Key{URI: "mongodb://c", CredentialGen: 4})
	old1.Release()
	old2.Release()

	p.KeepGeneration(4)

	if fd.disconnectCount(old1.Client()) != 1 || fd.disconnectCount(old2.Client()) != 1 {
		t.Error("clients built with rotated credentials were kept")
	}
	if fd.disconnectCount(cur.Client()) != 0 {
		t.Error("a client with current credentials was dropped")
	}
	cur.Release()
}

func TestPoolKeepGenerationSparesANewerClient(t *testing.T) {
	p, fd := newFakePool(t, 10)
	// A call that took its generation before a rotation can sweep the pool
	// after a call that already swept for the new one.
	late := acquire(t, p, Key{URI: "mongodb://a", CredentialGen: 3})
	fresh := acquire(t, p, Key{URI: "mongodb://b", CredentialGen: 4})
	late.Release()
	fresh.Release()

	p.KeepGeneration(3)

	if fd.disconnectCount(fresh.Client()) != 0 {
		t.Error("a client of newer credentials was dropped by a call holding an older generation")
	}
}

func TestPoolDoesNotLendALateClientOfSupersededCredentials(t *testing.T) {
	p, fd := newFakePool(t, 10)
	// The sweep for the new generation ran before a call holding the old one
	// pooled its client.
	p.KeepGeneration(4)
	late := acquire(t, p, Key{URI: "mongodb://a", CredentialGen: 3})
	late.Release()

	// A call on the new generation gets a client of its own, and its sweep
	// drops the late one.
	cur := acquire(t, p, Key{URI: "mongodb://a", CredentialGen: 4})
	cur.Release()
	p.KeepGeneration(4)

	if cur.Client() == late.Client() {
		t.Error("a call was lent a client built with superseded credentials")
	}
	if fd.disconnectCount(late.Client()) != 1 {
		t.Error("a client of superseded credentials outlived the next sweep")
	}
	if fd.disconnectCount(cur.Client()) != 0 {
		t.Error("the current client was dropped")
	}
}

func TestPoolReturnsBuildAndConnectErrors(t *testing.T) {
	p, _ := newFakePool(t, 10)
	dataErr := envelope.Err(envelope.CmdbDataError, "bad uri")
	if _, err := p.Acquire(Key{URI: "mongodb://a"}, func() (*options.ClientOptions, error) { return nil, dataErr }); !errors.Is(err, dataErr) {
		t.Errorf("build error: got %v, want it passed through", err)
	}
	if p.Len() != 0 {
		t.Errorf("a failed build left an entry behind (Len = %d)", p.Len())
	}

	p, fd := newFakePool(t, 10)
	cause := errors.New("conflicting options")
	fd.connectErr = cause
	_, err := p.Acquire(Key{URI: "mongodb://a"}, buildOK)
	if !envelope.IsCode(err, envelope.InternalError) || !errors.Is(err, cause) {
		t.Errorf("connect error: got %v, want INTERNAL_ERROR carrying the cause", err)
	}
	if p.Len() != 0 {
		t.Errorf("a failed connect left an entry behind (Len = %d)", p.Len())
	}
}

func TestPoolCloseEvictsEverythingAndRefusesNewWork(t *testing.T) {
	p, fd := newFakePool(t, 10)
	free := acquire(t, p, Key{URI: "mongodb://a"})
	free.Release()
	held := acquire(t, p, Key{URI: "mongodb://b"})

	p.Close()

	if fd.disconnectCount(free.Client()) != 1 {
		t.Error("a pooled client survived Close")
	}
	if fd.disconnectCount(held.Client()) != 0 {
		t.Error("Close cut off a client still in use")
	}
	if p.Len() != 0 {
		t.Errorf("Len = %d, want 0 after Close", p.Len())
	}
	if _, err := p.Acquire(Key{URI: "mongodb://a"}, buildOK); !envelope.IsCode(err, envelope.InternalError) {
		t.Errorf("Acquire after Close = %v, want INTERNAL_ERROR", err)
	}
	held.Release()
	if live := fd.live(); len(live) != 0 {
		t.Errorf("%d clients were never disconnected after Close and the last release", len(live))
	}
}

func TestPoolConcurrentAcquireOfOneKeyLeavesOneClient(t *testing.T) {
	p, fd := newFakePool(t, 50)
	k := Key{URI: "mongodb://a", CredentialGen: 1, Direct: true}

	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			h, err := p.Acquire(k, buildOK)
			if err != nil {
				t.Error(err)
				return
			}
			h.Release()
		})
	}
	wg.Wait()

	if p.Len() != 1 {
		t.Errorf("Len = %d, want 1", p.Len())
	}
	pooled := acquire(t, p, k).Client()
	// Racing acquires may each build a client before the first one is
	// pooled; every loser must be disconnected right away, so the pooled
	// client is the only one still alive.
	if live := fd.live(); len(live) != 1 || live[0] != pooled {
		t.Errorf("%d clients are still alive after %d connect calls; want only the pooled one",
			len(live), fd.connectCalls.Load())
	}
	if fd.disconnectCount(pooled) != 0 {
		t.Error("the pooled client was disconnected")
	}
}
