package runnerprocess

import (
	"github.com/eren23/runtime-orchestrator/internal/core"
	"testing"
)

func TestLauncherRejectsCredentialOrWritableControlBoundary(t *testing.T) {
	for _, c := range []Config{{Argv: []string{"/app/step"}, UID: 0, GID: 65532, WorkDir: "/work"}, {Argv: []string{"sh", "-c", "echo unsafe"}, UID: 65532, GID: 65532, WorkDir: "/work"}, {Argv: []string{"/app/step"}, UID: 65532, GID: 65532, WorkDir: "/control"}} {
		if _, e := New(c); e != core.ErrInvalid {
			t.Fatal(c, e)
		}
	}
	if _, e := New(Config{Argv: []string{"/app/step"}, UID: 65532, GID: 65532, WorkDir: "/work"}); e != nil {
		t.Fatal(e)
	}
}
