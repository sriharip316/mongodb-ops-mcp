package mongox

import (
	"container/list"
	"context"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/metrics"
)

// disconnectTimeout bounds Client.Disconnect, which waits for the topology
// monitors to stop.
const disconnectTimeout = 5 * time.Second

// Key identifies one pooled client (SPEC.md §3): the resolved URI, the
// env_tier whose credential it was built with, the credential generation,
// and whether it is a direct connection.
type Key struct {
	URI           string
	EnvTier       string
	CredentialGen uint64
	Direct        bool
}

type entry struct {
	key     Key
	client  *mongo.Client
	uses    int  // handles currently held
	evicted bool // removed from the pool; dies with its last handle
}

// Pool is a bounded LRU cache of MongoDB clients. Connect is lazy in the
// driver, so a cached client is a configured topology, not an open socket.
type Pool struct {
	capacity int
	connect  func(*options.ClientOptions) (*mongo.Client, error)
	metrics  *metrics.Registry

	mu      sync.Mutex
	entries map[Key]*list.Element
	lru     *list.List // most recently used at the front
	closed  bool
}

// NewPool returns a pool that holds at most capacity clients.
func NewPool(capacity int, m *metrics.Registry) *Pool {
	return &Pool{
		capacity: capacity,
		connect:  connectClient,
		metrics:  m,
		entries:  map[Key]*list.Element{},
		lru:      list.New(),
	}
}

// connectClient and disconnectClient are the driver calls the pool makes.
// They are variables so tests can observe connects and disconnects without a
// server.
var (
	connectClient = func(opts *options.ClientOptions) (*mongo.Client, error) {
		return mongo.Connect(opts)
	}
	disconnectClient = func(c *mongo.Client) error {
		ctx, cancel := context.WithTimeout(context.Background(), disconnectTimeout)
		defer cancel()
		return c.Disconnect(ctx)
	}
)

// Handle is a client checked out of the pool. Release it exactly once. A
// client that is evicted while a handle is held stays alive until that
// handle is released, so an in-flight command is never cut short.
type Handle struct {
	pool *Pool
	e    *entry
	once sync.Once
}

// Client returns the pooled client.
func (h *Handle) Client() *mongo.Client { return h.e.client }

// Release returns the handle. Safe to call more than once; later calls do
// nothing.
func (h *Handle) Release() {
	h.once.Do(func() { h.pool.release(h.e) })
}

// Acquire returns the client for key, building it with build on a miss.
func (p *Pool) Acquire(key Key, build func() (*options.ClientOptions, error)) (*Handle, error) {
	if h := p.lookup(key); h != nil {
		return h, nil
	}

	// Build and connect outside the lock. Two concurrent calls for the same
	// key may both get here; the second client is discarded below.
	opts, err := build()
	if err != nil {
		return nil, err
	}
	client, err := p.connect(opts)
	if err != nil {
		return nil, envelope.Wrap(err, envelope.InternalError, "cannot create a MongoDB client")
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		p.disconnect(client)
		return nil, envelope.Err(envelope.InternalError, "client pool is closed")
	}
	if el, ok := p.entries[key]; ok {
		p.lru.MoveToFront(el)
		e := el.Value.(*entry)
		e.uses++
		p.mu.Unlock()
		p.disconnect(client)
		return &Handle{pool: p, e: e}, nil
	}
	e := &entry{key: key, client: client, uses: 1}
	p.entries[key] = p.lru.PushFront(e)
	var stale []*mongo.Client
	for p.lru.Len() > p.capacity {
		stale = append(stale, p.dropLocked(p.lru.Back()))
	}
	p.metrics.SetPoolSize(len(p.entries))
	p.mu.Unlock()
	p.disconnect(stale...)
	return &Handle{pool: p, e: e}, nil
}

// lookup returns a handle for a cached client, or nil on a miss.
func (p *Pool) lookup(key Key) *Handle {
	p.mu.Lock()
	defer p.mu.Unlock()
	el, ok := p.entries[key]
	if !ok {
		return nil
	}
	p.lru.MoveToFront(el)
	e := el.Value.(*entry)
	e.uses++
	return &Handle{pool: p, e: e}
}

// Evict disconnects and forgets the clients with the given keys.
func (p *Pool) Evict(keys ...Key) {
	p.mu.Lock()
	var stale []*mongo.Client
	for _, k := range keys {
		if el, ok := p.entries[k]; ok {
			stale = append(stale, p.dropLocked(el))
		}
	}
	p.mu.Unlock()
	p.disconnect(stale...)
}

// EvictMatching disconnects and forgets every client whose key satisfies
// match. It is how a changed CMDB record drops the clients its previous form
// implied, whatever credential generation they were built with.
func (p *Pool) EvictMatching(match func(Key) bool) {
	p.mu.Lock()
	var stale []*mongo.Client
	for _, el := range p.allLocked() {
		if match(el.Value.(*entry).key) {
			stale = append(stale, p.dropLocked(el))
		}
	}
	p.mu.Unlock()
	p.disconnect(stale...)
}

// KeepGeneration evicts every client whose credentials are older than the
// current generation, so rotated passwords cannot leave a stale client behind.
// A client of a newer generation is kept: a call that took its generation
// before a rotation may sweep the pool after a call that already swept for
// the new one.
func (p *Pool) KeepGeneration(current uint64) {
	p.mu.Lock()
	var stale []*mongo.Client
	for _, el := range p.allLocked() {
		if e := el.Value.(*entry); e.key.CredentialGen < current {
			stale = append(stale, p.dropLocked(el))
		}
	}
	p.mu.Unlock()
	p.disconnect(stale...)
}

// Len returns the number of pooled clients.
func (p *Pool) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.entries)
}

// Close evicts every client. Clients still held by a handle are disconnected
// when the handle is released.
func (p *Pool) Close() {
	p.mu.Lock()
	p.closed = true
	var stale []*mongo.Client
	for _, el := range p.allLocked() {
		stale = append(stale, p.dropLocked(el))
	}
	p.mu.Unlock()
	p.disconnect(stale...)
}

func (p *Pool) allLocked() []*list.Element {
	out := make([]*list.Element, 0, p.lru.Len())
	for el := p.lru.Front(); el != nil; el = el.Next() {
		out = append(out, el)
	}
	return out
}

// dropLocked removes an entry from the pool and returns its client when no
// handle holds it. A held client is returned by the last release instead.
func (p *Pool) dropLocked(el *list.Element) *mongo.Client {
	e := el.Value.(*entry)
	p.lru.Remove(el)
	delete(p.entries, e.key)
	e.evicted = true
	p.metrics.SetPoolSize(len(p.entries))
	if e.uses == 0 {
		return e.client
	}
	return nil
}

func (p *Pool) release(e *entry) {
	p.mu.Lock()
	e.uses--
	var stale []*mongo.Client
	if e.evicted && e.uses == 0 {
		stale = append(stale, e.client)
	}
	p.mu.Unlock()
	p.disconnect(stale...)
}

// disconnect forgets the driver's topology monitors. A failure here leaks
// a monitor goroutine at worst; the client is already out of the pool.
func (p *Pool) disconnect(clients ...*mongo.Client) {
	for _, c := range clients {
		_ = disconnectClient(c)
	}
}
