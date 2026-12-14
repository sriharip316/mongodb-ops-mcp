package guard

import (
	"strings"
	"sync"
	"testing"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
	"github.com/sriharip316/mongodb-ops-mcp/internal/metrics"
)

func TestLimiterEnforcesTheGlobalLimit(t *testing.T) {
	l := NewLimiter(2, 8, metrics.New("test", testStart))
	release := make([]func(), 0, 2)
	for range 2 {
		r, err := l.Acquire("dep")
		if err != nil {
			t.Fatalf("Acquire below the limit: %v", err)
		}
		release = append(release, r)
	}
	if _, err := l.Acquire("other"); !envelope.IsCode(err, envelope.ServerBusy) || !strings.Contains(err.Error(), "process limit") {
		t.Fatalf("third Acquire = %v, want SERVER_BUSY naming the process limit", err)
	}
	if l.Inflight() != 2 {
		t.Errorf("Inflight = %d, want 2: a refused call must not hold a slot", l.Inflight())
	}

	release[0]()
	if r, err := l.Acquire("other"); err != nil {
		t.Fatalf("Acquire after a release: %v", err)
	} else {
		r()
	}
	// Releasing twice must not free a slot someone else holds.
	release[0]()
	if l.Inflight() != 1 {
		t.Errorf("Inflight = %d, want 1", l.Inflight())
	}
	release[1]()
	if l.Inflight() != 0 {
		t.Errorf("Inflight = %d, want 0", l.Inflight())
	}
}

func TestLimiterEnforcesThePerDeploymentLimit(t *testing.T) {
	l := NewLimiter(8, 2, metrics.New("test", testStart))
	var release []func()
	for range 2 {
		r, err := l.Acquire("prod-orders")
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		release = append(release, r)
	}
	if _, err := l.Acquire("prod-orders"); !envelope.IsCode(err, envelope.ServerBusy) || !strings.Contains(err.Error(), "prod-orders") {
		t.Errorf("third Acquire on one deployment = %v, want SERVER_BUSY naming the deployment", err)
	}
	// Another deployment is not affected by a sick one.
	r, err := l.Acquire("prod-payments")
	if err != nil {
		t.Fatalf("Acquire on another deployment: %v", err)
	}
	r()
	for _, f := range release {
		f()
	}
}

func TestLimiterNeverExceedsItsLimitsUnderLoad(t *testing.T) {
	const global, per = 4, 2
	l := NewLimiter(global, per, metrics.New("test", testStart))

	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			dep := "a"
			if g%2 == 1 {
				dep = "b"
			}
			for range 300 {
				release, err := l.Acquire(dep)
				if err != nil {
					if !envelope.IsCode(err, envelope.ServerBusy) {
						t.Errorf("Acquire: %v", err)
					}
					continue
				}
				if n := l.Inflight(); n > global {
					t.Errorf("Inflight = %d, above the global limit %d", n, global)
				}
				release()
			}
		})
	}
	wg.Wait()
	if l.Inflight() != 0 {
		t.Errorf("Inflight = %d after every release, want 0", l.Inflight())
	}
}
