// Package guard enforces the input and concurrency rules of SPEC.md §4.2
// that need no MongoDB connection: the in-flight limits, namespace and
// pipeline validation, the ban on server-side JavaScript, and the explain
// gate.
package guard

import (
	"sync"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/metrics"
)

// Limiter caps the MongoDB commands in flight, per process and per
// deployment. A call above the limit fails at once with SERVER_BUSY rather
// than queueing behind a sick node. One tool call holds one slot for its
// whole duration and issues its commands one after another.
type Limiter struct {
	global        int
	perDeployment int
	metrics       *metrics.Registry

	mu           sync.Mutex
	inflight     int
	byDeployment map[string]int
}

// NewLimiter returns a limiter with the given ceilings.
func NewLimiter(global, perDeployment int, m *metrics.Registry) *Limiter {
	return &Limiter{
		global:        global,
		perDeployment: perDeployment,
		metrics:       m,
		byDeployment:  map[string]int{},
	}
}

// Acquire reserves a slot for a deployment and returns the function that
// releases it. It fails immediately when either limit is reached.
func (l *Limiter) Acquire(deployment string) (release func(), err error) {
	l.mu.Lock()
	switch {
	case l.inflight >= l.global:
		l.mu.Unlock()
		return nil, envelope.Err(envelope.ServerBusy,
			"%d MongoDB commands are already in flight: the process limit", l.global)
	case l.byDeployment[deployment] >= l.perDeployment:
		l.mu.Unlock()
		return nil, envelope.Err(envelope.ServerBusy,
			"%d MongoDB commands are already in flight on deployment %s", l.perDeployment, deployment)
	}
	l.inflight++
	l.byDeployment[deployment]++
	l.mu.Unlock()
	l.metrics.AddInflight(deployment, 1)

	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			l.inflight--
			if l.byDeployment[deployment]--; l.byDeployment[deployment] <= 0 {
				delete(l.byDeployment, deployment)
			}
			l.mu.Unlock()
			l.metrics.AddInflight(deployment, -1)
		})
	}, nil
}

// Inflight reports the number of slots held.
func (l *Limiter) Inflight() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inflight
}
