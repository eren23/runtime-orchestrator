package runner

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net/http/httptest"
	"testing"
)

func TestAuthenticatedDiscoveryDoesNotLaunch(t *testing.T) {
	b := runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: "attempt", UID: "sandbox", PhysicalUID: "pod"}
	key := []byte("01234567890123456789012345678901")
	l := &launcher{}
	s, e := New(t.TempDir(), b, key, l, 4<<20)
	if e != nil {
		t.Fatal(e)
	}
	s.BindDiscovery("digest")
	h := httptest.NewTLSServer(s)
	defer h.Close()
	c := runtimewire.Client{URL: h.URL, HTTP: h.Client(), Key: key}
	got, e := c.Discover(context.Background(), b, "digest")
	if e != nil || got != s.Identity() {
		t.Fatal(got, e)
	}
	bad := b
	bad.PhysicalUID = "replacement"
	if _, e = c.Discover(context.Background(), bad, "digest"); e == nil {
		t.Fatal("replacement discovered")
	}
	if _, e = c.Discover(context.Background(), b, "changed"); e == nil {
		t.Fatal("changed digest discovered")
	}
	c.Key = []byte("wrong")
	if _, e = c.Discover(context.Background(), b, "digest"); e == nil {
		t.Fatal("unauthorized discovery")
	}
	if l.calls != 0 {
		t.Fatal("discovery launched", l.calls)
	}
}

func TestProcessRestartKeepsStoreButChangesAuthenticatedBoot(t *testing.T) {
	b := runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: "attempt", UID: "sandbox", PhysicalUID: "pod"}
	key := []byte("01234567890123456789012345678901")
	dir := t.TempDir()
	l := &launcher{}
	first, e := New(dir, b, key, l, 4<<20)
	if e != nil {
		t.Fatal(e)
	}
	first.BindDiscovery("digest")
	second, e := New(dir, b, key, l, 4<<20)
	if e != nil {
		t.Fatal(e)
	}
	second.BindDiscovery("digest")
	if first.Identity().Incarnation != second.Identity().Incarnation || first.Identity().BootID == second.Identity().BootID {
		t.Fatal("store and process identity conflated")
	}
}
