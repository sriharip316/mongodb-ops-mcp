package mongox

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/sriharip316/mongodb-ops-mcp/internal/envelope"
)

// fileCredentials returns a credential source that reads the shared password
// from a file, as a secret manager supplies it, and the file's path.
func fileCredentials(t *testing.T, tierPasswords map[string]string) (*Credentials, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mongo")
	if err := os.WriteFile(path, []byte("old\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return NewCredentials("", "svc", "", path, "admin", tierPasswords), path
}

// rotate replaces the password file's content.
func rotate(t *testing.T, path, password string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(password+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// call is the sequence a tool call makes for a tier: take the credential and
// its generation, sweep the pool of superseded clients, acquire the client
// for the URI, and release it. It returns the client, which stays pooled
// until a sweep or an eviction drops it.
func call(t *testing.T, creds *Credentials, p *Pool, tier, uri string) (*mongo.Client, uint64) {
	t.Helper()
	c, gen, err := callErr(creds, p, tier, uri)
	if err != nil {
		t.Fatalf("call for %q: %v", tier, err)
	}
	return c, gen
}

func callErr(creds *Credentials, p *Pool, tier, uri string) (*mongo.Client, uint64, error) {
	_, gen, err := creds.For(tier)
	if err != nil {
		return nil, 0, err
	}
	p.KeepGeneration(gen)
	h, err := p.Acquire(Key{URI: uri, CredentialGen: gen}, buildOK)
	if err != nil {
		return nil, 0, err
	}
	c := h.Client()
	h.Release()
	return c, gen, nil
}

func TestAlternatingTiersKeepTheirClients(t *testing.T) {
	creds, _ := fileCredentials(t, map[string]string{"staging": "staging-only"})
	p, fd := newFakePool(t, 50)
	uris := map[string]string{"prod": "mongodb://prod", "staging": "mongodb://staging", "dev": "mongodb://dev"}

	var pooled []*mongo.Client
	for _, tier := range []string{"prod", "staging", "dev", "staging", "prod", "dev", "prod"} {
		c, gen := call(t, creds, p, tier, uris[tier])
		pooled = append(pooled, c)
		if gen != 0 {
			t.Errorf("%s: generation = %d, want 0: nothing was rotated", tier, gen)
		}
	}

	// Every tier keeps the client it was first given.
	for i, c := range pooled[1:] {
		if fd.disconnectCount(c) != 0 {
			t.Errorf("call %d: a client built for an unchanged credential was disconnected", i+2)
		}
	}
	if n := fd.connectCalls.Load(); n != 3 {
		t.Errorf("connect calls = %d, want one per tier (3)", n)
	}
}

func TestRotationMovesTheGenerationOnce(t *testing.T) {
	creds, path := fileCredentials(t, nil)
	p, fd := newFakePool(t, 50)

	prodBefore, _ := call(t, creds, p, "prod", "mongodb://prod")
	stagingBefore, _ := call(t, creds, p, "staging", "mongodb://staging")

	rotate(t, path, "new")

	// The tier that first sees the new password moves the generation; the
	// others follow it without moving it again.
	prodAfter, gen := call(t, creds, p, "prod", "mongodb://prod")
	if gen != 1 {
		t.Errorf("generation after a rotation = %d, want 1", gen)
	}
	stagingAfter, gen := call(t, creds, p, "staging", "mongodb://staging")
	if gen != 1 {
		t.Errorf("generation for the next tier = %d, want 1", gen)
	}
	devAfter, gen := call(t, creds, p, "dev", "mongodb://dev")
	if gen != 1 {
		t.Errorf("generation for a tier first used after the rotation = %d, want 1", gen)
	}
	if fd.disconnectCount(prodBefore) != 1 || fd.disconnectCount(stagingBefore) != 1 {
		t.Error("a client built before the rotation outlived it")
	}
	for _, c := range []*mongo.Client{prodAfter, stagingAfter, devAfter} {
		if fd.disconnectCount(c) != 0 {
			t.Error("a client built after the rotation was disconnected")
		}
	}

	// A second rotation, noticed first by another tier, moves it once more.
	rotate(t, path, "newer")
	if _, gen = call(t, creds, p, "dev", "mongodb://dev"); gen != 2 {
		t.Errorf("generation after a second rotation = %d, want 2", gen)
	}
	if _, gen = call(t, creds, p, "prod", "mongodb://prod"); gen != 2 {
		t.Errorf("generation for the next tier = %d, want 2", gen)
	}
	if fd.disconnectCount(prodAfter) != 1 {
		t.Error("a client built before the second rotation outlived it")
	}
}

func TestTierOverrideDoesNotReadThePasswordFile(t *testing.T) {
	creds, path := fileCredentials(t, map[string]string{"prod": "prod-only"})
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}

	cred, gen, err := creds.For("prod")
	if err != nil || cred.Password != "prod-only" {
		t.Errorf("For(prod) = %+v, %d, %v; want the tier's own password", cred, gen, err)
	}
	// A tier on the shared password still reports the unreadable file.
	if _, _, err = creds.For("staging"); !envelope.IsCode(err, envelope.InternalError) {
		t.Errorf("For(staging) = %v, want INTERNAL_ERROR", err)
	}
}

// TestConcurrentTiersSettleAfterRotations runs calls for every tier while the
// password is being rotated, and checks that once it settles the pool holds
// exactly one client per tier, all of the current generation.
func TestConcurrentTiersSettleAfterRotations(t *testing.T) {
	creds, path := fileCredentials(t, nil)
	p, fd := newFakePool(t, 50)
	tiers := []string{"prod", "staging", "dev"}

	var wg sync.WaitGroup
	failures := make(chan error, len(tiers))
	for _, tier := range tiers {
		wg.Go(func() {
			for range 200 {
				if _, _, err := callErr(creds, p, tier, "mongodb://"+tier); err != nil {
					failures <- err
					return
				}
			}
		})
	}
	wg.Go(func() {
		for i := range 20 {
			if err := os.WriteFile(path, []byte(string(rune('a'+i))+"\n"), 0o600); err != nil {
				failures <- err
				return
			}
		}
	})
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}

	var gens []uint64
	for _, tier := range tiers {
		_, gen := call(t, creds, p, tier, "mongodb://"+tier)
		gens = append(gens, gen)
	}
	for _, gen := range gens[1:] {
		if gen != gens[0] {
			t.Errorf("generations after the password settled = %v, want one value", gens)
		}
	}
	if live := fd.live(); len(live) != len(tiers) {
		t.Errorf("%d clients are pooled after the password settled, want %d: a superseded client outlived the last sweep",
			len(live), len(tiers))
	}
}
