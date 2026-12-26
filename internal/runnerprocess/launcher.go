// Package runnerprocess is linked only by the sandbox runner, never orchestrator.
package runnerprocess

import (
	"bytes"
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"io"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"
)

type Config struct {
	StepVersion int
	Argv        []string
	UID, GID    uint32
	WorkDir     string
}
type Launcher struct{ config Config }

func New(c Config) (*Launcher, error) {
	// Entrypoint is immutable operator configuration. Child gets no control-plane environment.
	if (c.StepVersion != 0 && c.StepVersion != 2) || len(c.Argv) == 0 || len(c.Argv) > 32 || !filepath.IsAbs(c.Argv[0]) || c.UID == 0 || c.GID == 0 || c.WorkDir != "/work" {
		return nil, core.ErrInvalid
	}
	for _, arg := range c.Argv {
		if len(arg) > 4096 {
			return nil, core.ErrInvalid
		}
	}
	c.Argv = append([]string(nil), c.Argv...)
	return &Launcher{config: c}, nil
}

type bounded struct {
	buf       bytes.Buffer
	remaining int
	cancel    context.CancelFunc
}

func (b *bounded) Write(p []byte) (int, error) {
	if len(p) > b.remaining {
		b.cancel()
		return 0, errors.New("output bound exceeded")
	}
	b.remaining -= len(p)
	return b.buf.Write(p)
}
func (l *Launcher) Run(ctx context.Context, input []byte, limit int) ([]byte, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	c := l.config
	if c.StepVersion == 2 {
		in, bundle, err := inputbundle.DecodeStepV2(input)
		if err != nil {
			return nil, err
		}
		if err = materializeWorkspace(c.WorkDir, bundle, c.GID); err != nil {
			return nil, err
		}
		input = runtimewire.InputBytes(in)
	}
	cmd := exec.CommandContext(ctx, c.Argv[0], c.Argv[1:]...)
	cmd.Dir = c.WorkDir
	if c.StepVersion == 2 {
		cmd.Dir = filepath.Join(c.WorkDir, "output")
	}
	cmd.Env = []string{"LANG=C.UTF-8", "PATH=/usr/local/bin:/usr/bin:/bin", "HOME=/work"}
	if c.StepVersion == 2 {
		cmd.Env = []string{"LANG=C.UTF-8", "PATH=/usr/local/bin:/usr/bin:/bin", "HOME=/work/output", "TMPDIR=/work/output"}
	}
	cmd.Stdin = bytes.NewReader(input)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Credential: &syscall.Credential{Uid: c.UID, Gid: c.GID, NoSetGroups: false}}
	// Kill the child process group on deadline/output overflow. Provider cleanup remains authoritative.
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	cmd.WaitDelay = time.Second
	output := &bounded{remaining: limit, cancel: cancel}
	cmd.Stdout = output
	cmd.Stderr = io.Discard
	if e := cmd.Run(); e != nil {
		return nil, e
	}
	return output.buf.Bytes(), nil
}
